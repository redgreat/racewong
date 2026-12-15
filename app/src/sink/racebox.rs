//! RaceBox 云上传通道。
//!
//! 它是一条**附加**通道：和 PostgreSQL / MQTT 并列，不参与“二选一”。
//! 之所以做成 `DataSink`，是为了直接复用现有的一整套逻辑——按设备会话边界
//! 分段、段内进度回调、失败转本地缓存、取消时提前返回，全都不用重写。

use crate::config::CloudConfig;
use crate::racebox::api::{rfc1123, CloudSessionIndex};
use crate::racebox::CloudClient;
use crate::sink::{DataSink, Session, SinkError, SinkResult};
use crate::t;
use async_trait::async_trait;
use chrono::{NaiveDate, TimeDelta, Utc};

fn recording_day(utc: chrono::DateTime<Utc>, offset_minutes: i16) -> Option<NaiveDate> {
    utc.naive_utc()
        .checked_add_signed(TimeDelta::minutes(i64::from(offset_minutes)))
        .map(|local| local.date())
}

/// 云端已有会话的轻量索引：用来判重和按录制时间分配当天序号。
#[derive(Clone, Copy)]
struct SessionStamp {
    serial: u64,
    started_ms: i64,
    day: NaiveDate,
    index: u8,
    /// 0 跑的碎片空段云端照样存、照样占号，但网页列表不展示：
    /// 判断「下一号」时不能把它们算进去。
    runs: u32,
}

fn to_stamp(item: &CloudSessionIndex, default_offset: i16) -> Option<SessionStamp> {
    if item.deleted {
        return None;
    }
    let started_ms = item.started_at()?;
    let utc = chrono::DateTime::from_timestamp_millis(started_ms)?;
    let offset = item.tz_offset_minutes.unwrap_or(default_offset);
    Some(SessionStamp {
        serial: item.device_serial_number.unwrap_or(0),
        started_ms,
        day: recording_day(utc, offset)?,
        index: item.index_in_the_day?,
        runs: item.runs_count.unwrap_or(1),
    })
}

/// 同一设备、同一录制日里，起始时间**早于本段**的会话中最大的当天序号。
///
/// 官方 App 录完立刻上传，编号天然按录制时间递增；我们是「隔一段时间统一同步」
/// 加「失败转本地缓存后再补传」，不能简单取当天最大号 +1。否则补传一段 19:25
/// 的旧记录会拿到 #29，网页按录制时间排序时它排在 19:28 的 #21 之后，看起来
/// 编号乱跳。只看更早的会话，编号在时间序上就不会倒挂（允许与紧邻会话重号，
/// 服务端按会话 id 存储，indexInTheDay 只是展示用的当天序号）。
///
/// 另外要排除 `runs == 0` 的碎片空段：它们传上去后网页列表根本不显示，
/// 却会占掉 #1..#12 这类号，用户看到的第一条就变成 #13，像是编号错了。
fn index_before(stamps: &[SessionStamp], serial: u64, day: NaiveDate, started_ms: i64) -> u8 {
    stamps.iter()
        .filter(|s| s.day == day && (serial == 0 || s.serial == serial))
        .filter(|s| s.started_ms < started_ms)
        .filter(|s| s.runs > 0)
        .map(|s| s.index)
        .max()
        .unwrap_or(0)
}

/// 云端是否已存在同一段记录（同设备 + 同一秒起始时间）。
///
/// 设备擦除只在全部上传成功后才做，而本地缓存重传与设备内存里的同一批记录
/// 可以并存：先补传缓存、再完整同步，就会把同一段数据上传两遍，编号一路
/// 往上涨。命中时直接跳过上传，缓存文件由调用方按成功清理。
fn already_uploaded(stamps: &[SessionStamp], serial: u64, started_ms: i64) -> bool {
    stamps.iter().any(|s| s.serial == serial && s.started_ms == started_ms)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stamps(value: serde_json::Value) -> Vec<SessionStamp> {
        serde_json::from_value::<Vec<CloudSessionIndex>>(value)
            .unwrap()
            .iter()
            .filter_map(|s| to_stamp(s, 480))
            .collect()
    }

    #[test]
    fn sequence_restarts_at_recording_timezone_midnight() {
        let s = stamps(serde_json::json!([
            {"deviceSerialNumber": 1, "indexInTheDay": 19, "dateTimeStartedUTC": "2026-11-22T15:59:59Z"},
            {"deviceSerialNumber": 1, "indexInTheDay": 3, "dateTimeStartedUTC": "2026-11-22T16:00:00Z"},
            {"deviceSerialNumber": 1, "indexInTheDay": 2, "dateTimeStartedUTC": "2026-11-22T17:00:00Z"},
            {"deviceSerialNumber": 2, "indexInTheDay": 99, "dateTimeStartedUTC": "2026-11-22T16:00:00Z"}
        ]));
        let day = |d| NaiveDate::from_ymd_opt(2026, 11, d).unwrap();
        let ms = |text: &str| chrono::DateTime::parse_from_rfc3339(text).unwrap().timestamp_millis();
        assert_eq!(index_before(&s, 1, day(22), ms("2026-11-22T17:00:00Z")) + 1, 20);
        assert_eq!(index_before(&s, 1, day(23), ms("2026-11-22T17:00:00Z")) + 1, 4);
        assert_eq!(index_before(&s, 1, day(24), ms("2026-11-24T00:00:00Z")) + 1, 1);
    }

    #[test]
    fn backfilled_earlier_session_does_not_get_later_number() {
        // 12-14 已有 19:28..20:08 的 #21..#28，补传 19:25 的旧段不能再拿 #29。
        let s = stamps(serde_json::json!([
            {"deviceSerialNumber": 2254300997u64, "indexInTheDay": 20, "dateTimeStartedUTC": "2026-12-14T00:18:00Z"},
            {"deviceSerialNumber": 2254300997u64, "indexInTheDay": 21, "dateTimeStartedUTC": "2026-12-14T11:28:57Z"},
            {"deviceSerialNumber": 2254300997u64, "indexInTheDay": 28, "dateTimeStartedUTC": "2026-12-14T12:18:43Z"}
        ]));
        let day = NaiveDate::from_ymd_opt(2026, 12, 14).unwrap();
        let at = |h, m, sec| chrono::NaiveDate::from_ymd_opt(2026, 12, 14).unwrap()
            .and_hms_opt(h, m, sec).unwrap().and_utc().timestamp_millis();
        assert_eq!(index_before(&s, 2254300997, day, at(11, 25, 23)) + 1, 21);
        // 20:00 的段按旧实现（当天最大号 +1）会拿到 29，插在 19:28 的 #21
        // 之后就成了倒挂；按录制时间只取更早的会话，给 22。
        assert_eq!(index_before(&s, 2254300997, day, at(12, 0, 0)) + 1, 22);
        assert_eq!(s.iter().map(|x| x.index).max().unwrap() + 1, 29, "旧逻辑会给 29");
    }

    #[test]
    fn cache_replay_then_full_sync_does_not_duplicate() {
        // 22:03 先重传本地缓存（#21..#29），22:10 同一批记录还在设备内存里，
        // 完整同步会再下载一遍。这 9 个起始时间必须全部命中判重。
        let s = stamps(serde_json::json!([
            {"deviceSerialNumber": 2254300997u64, "indexInTheDay": 29, "dateTimeStartedUTC": "2026-12-14T11:25:23Z"},
            {"deviceSerialNumber": 2254300997u64, "indexInTheDay": 21, "dateTimeStartedUTC": "2026-12-14T11:28:57Z"},
            {"deviceSerialNumber": 2254300997u64, "indexInTheDay": 22, "dateTimeStartedUTC": "2026-12-14T11:39:21Z"},
            {"deviceSerialNumber": 2254300997u64, "indexInTheDay": 28, "dateTimeStartedUTC": "2026-12-14T12:18:43Z"}
        ]));
        for text in ["2026-12-14T11:25:23Z", "2026-12-14T11:28:57Z",
                     "2026-12-14T11:39:21Z", "2026-12-14T12:18:43Z"] {
            let ms = chrono::DateTime::parse_from_rfc3339(text).unwrap().timestamp_millis();
            assert!(already_uploaded(&s, 2254300997, ms), "{text} 应命中判重");
        }
    }

    #[test]
    fn runless_cloud_sessions_do_not_consume_sequence_numbers() {
        // 12-15 白天传的 12 个碎片空段（8 目标点、runsCount=0）占了 #1..#12，
        // 但网页 Drag 列表只展示有跑次的会话，用户看到的第一条就变成 #13。
        // 这类空段仍要参与判重，只是不能参与编号。
        let s = stamps(serde_json::json!([
            {"deviceSerialNumber": 2254300997u64, "indexInTheDay": 1, "runsCount": 0, "dateTimeStartedUTC": "2026-12-14T23:15:52Z"},
            {"deviceSerialNumber": 2254300997u64, "indexInTheDay": 5, "runsCount": 0, "dateTimeStartedUTC": "2026-12-14T23:17:20Z"},
            {"deviceSerialNumber": 2254300997u64, "indexInTheDay": 10, "runsCount": 0, "dateTimeStartedUTC": "2026-12-14T23:54:47Z"},
            {"deviceSerialNumber": 2254300997u64, "indexInTheDay": 12, "runsCount": 0, "dateTimeStartedUTC": "2026-12-15T00:11:02Z"},
            {"deviceSerialNumber": 2254300997u64, "indexInTheDay": 13, "runsCount": 4, "dateTimeStartedUTC": "2026-12-15T11:31:27Z"}
        ]));
        let day = NaiveDate::from_ymd_opt(2026, 12, 15).unwrap();
        let ms = |text: &str| chrono::DateTime::parse_from_rfc3339(text).unwrap().timestamp_millis();
        // 早于第一条真实会话：不会被 12 个空段推到 #13，从 #1 开始。
        assert_eq!(index_before(&s, 2254300997, day, ms("2026-12-15T11:00:00Z")) + 1, 1);
        // 晚于 #13：真实会话照常参与编号。
        assert_eq!(index_before(&s, 2254300997, day, ms("2026-12-15T12:00:00Z")) + 1, 14);
        // 空段本身仍要能判重，否则补传缓存时会再传一遍。
        assert!(already_uploaded(&s, 2254300997, ms("2026-12-14T23:15:52Z")));
        assert_eq!(s.len(), 5);
    }

    #[test]
    fn duplicate_upload_is_detected_and_deleted_sessions_are_ignored() {
        let s = stamps(serde_json::json!([
            {"deviceSerialNumber": 1, "indexInTheDay": 21, "dateTimeStartedUTC": "2026-12-14T11:25:23Z"},
            {"deviceSerialNumber": 1, "indexInTheDay": 22, "dateTimeStartedUTC": "2026-12-14T11:28:57Z", "deleted": true}
        ]));
        assert_eq!(s.len(), 1, "已删除会话不参与判重与编号");
        let ms = chrono::DateTime::parse_from_rfc3339("2026-12-14T11:25:23Z").unwrap().timestamp_millis();
        assert!(already_uploaded(&s, 1, ms));
        assert!(!already_uploaded(&s, 1, ms + 1000));
        assert!(!already_uploaded(&s, 2, ms));
    }
}

pub struct RaceBoxSink {
    client: CloudClient,
    device_serial: u64,
    /// 配置没填时的第二兜底：上次连接过的蓝牙设备名里截出来的序列号。
    /// 本地文件导入时 `Session.device` 是文件名，解析不出序列号就靠它。
    fallback_serial: u64,
    tz_offset_min: i16,
    /// 云端已有会话（首次用时拉一次 syncmeta）+ 本次成功上传的段。
    /// 判重和按录制时间分配序号都基于它，避免每段都去请求云端。
    stamps: tokio::sync::Mutex<Option<Vec<SessionStamp>>>,
}

impl RaceBoxSink {
    pub fn new(auth: String, cfg: &CloudConfig, last_device_name: Option<&str>) -> Self {
        Self {
            client: CloudClient::new(Some(auth)),
            device_serial: cfg.device_serial,
            fallback_serial: last_device_name
                .and_then(crate::racebox::serial_from_device_name)
                .unwrap_or(0),
            tz_offset_min: cfg.tz_offset_min,
            stamps: Default::default(),
        }
    }

    /// 设备序列号取值顺序：配置 > 本次蓝牙设备名 > 上次记住的设备名 > 0。
    ///
    /// 配置里填了就以配置为准（用户可能用另一台旧设备归类）；没填才自动
    /// 从设备名截取。返回值连来源一起打进上传日志，方便排查「详情页没天气」。
    fn serial_for(&self, session: &Session) -> (u64, &'static str) {
        if self.device_serial != 0 {
            return (self.device_serial, "配置");
        }
        if let Some(v) = crate::racebox::serial_from_device_name(&session.device) {
            return (v, "蓝牙设备名");
        }
        if self.fallback_serial != 0 {
            return (self.fallback_serial, "上次连接的设备名");
        }
        (0, "未知")
    }
}

#[async_trait]
impl DataSink for RaceBoxSink {
    fn name(&self) -> &'static str {
        t!("RaceBox 云", "RaceBox Cloud")
    }

    async fn upload_session(
        &self,
        session: &Session,
        progress: &(dyn Fn(usize) + Send + Sync),
    ) -> SinkResult {
        let (device_serial, serial_source) = self.serial_for(session);
        let first = session.records.first().ok_or_else(|| SinkError::cloud(
            t!("这一段没有有效记录", "segment has no valid record"), false,
        ))?;
        let started_ms = NaiveDate::from_ymd_opt(i32::from(first.year), first.month.into(), first.day.into())
            .and_then(|date| date.and_hms_opt(first.hour.into(), first.minute.into(), first.second.into()))
            .map(|utc| utc.and_utc().timestamp_millis())
            .ok_or_else(|| SinkError::cloud("会话起始时间无效，无法按日编号", false))?;
        let day = chrono::DateTime::from_timestamp_millis(started_ms)
            .and_then(|utc| recording_day(utc, self.tz_offset_min))
            .ok_or_else(|| SinkError::cloud("会话起始时间无效，无法按日编号", false))?;
        // 序列化云上传，避免两个并行的数据段拿到同一个序号。
        let mut guard = self.stamps.lock().await;
        if guard.is_none() {
            let sessions = self.client.session_indices().await
                .map_err(|e| SinkError::cloud(e.msg, e.retry))?;
            *guard = Some(sessions.iter()
                .filter_map(|s| to_stamp(s, self.tz_offset_min))
                .collect());
        }
        let stamps = guard.as_mut().expect("上面已初始化");
        // 本地缓存补传和设备内存里的同一批记录可能并存；云端已存在同一起始
        // 时间的段就别再传一遍，否则同一秒出现两条会话、编号一路往上涨。
        if already_uploaded(stamps, device_serial, started_ms) {
            log::info!(
                "RaceBox 云: 云端已有同设备同起始时间的会话（{} 条记录，起始 {} ms），跳过上传避免重复",
                session.records.len(), started_ms
            );
            progress(session.records.len());
            return Ok(());
        }
        let next_index = index_before(stamps, device_serial, day, started_ms)
            .checked_add(1)
            .ok_or_else(|| SinkError::cloud("当天会话序号已达 255，无法分配新号", false))?;
        let (bytes, runs) =
            crate::racebox::session_bytes(
                &session.records,
                device_serial,
                self.tz_offset_min,
                u32::from(next_index),
            )
                .ok_or_else(|| {
                    SinkError::cloud(
                        t!("这一段没有有效记录", "segment has no valid record"),
                        false,
                    )
                })?;

        // 服务端用这个头做增量判断；用当前时间即可（我们没有本地会话文件的 mtime）。
        let stamp = rfc1123(std::time::SystemTime::now());
        let uploaded = self
            .client
            .upload_session(bytes, &stamp)
            .await
            .map_err(|e| SinkError::cloud(e.msg, e.retry))?;
        stamps.push(SessionStamp {
            serial: device_serial,
            started_ms,
            day,
            index: next_index,
            runs: runs as u32,
        });

        progress(session.records.len());
        // 明确写出类型和跑次：云端按类型分列表，Drag 列表只展示「有跑次」的会话，
        // 日志里带上这两个数才好排查「传了但看不到」这类问题。
        log::info!(
            "RaceBox 云: Drag 会话 {} 已上传，{} 条记录，{} 秒，{} 跑，设备序列号 {}（{}）",
            uploaded.id,
            uploaded.records,
            uploaded.duration,
            runs,
            device_serial,
            serial_source
        );
        if device_serial == 0 {
            log::warn!(
                "RaceBox 云: 设备序列号为空，官网可能不补全天气/车辆信息，网页版详情页会缺数据"
            );
        }
        Ok(())
    }
}

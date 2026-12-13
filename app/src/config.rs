use crate::i18n::Lang;
use crate::t;
use serde::{Deserialize, Serialize};
use std::path::PathBuf;

pub const DEFAULT_MQTT_TOPIC: &str = "deskwong/racebox/data";
pub const DEFAULT_MQTT_CLIENT_ID: &str = "racewong-app";
/// 端口没填时用的默认值。
///
/// 默认配置里端口是 0（= 没填），不是 5432 / 1883：装完打开设置页不该看到
/// 任何别人的地址信息，端口也一并不预填，真要用的时候再填。
pub const DEFAULT_PG_PORT: u16 = 5432;
pub const DEFAULT_MQTT_PORT: u16 = 1883;

#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub struct PgConfig {
    pub host: String,
    pub port: u16,
    pub database: String,
    pub user: String,
    pub password: String,
}

impl Default for PgConfig {
    fn default() -> Self {
        // 首次安装不带任何地址信息：装的是别人的机器，别把开发者的库地址塞给用户
        Self {
            host: String::new(),
            port: 0,
            database: String::new(),
            user: String::new(),
            password: String::new(),
        }
    }
}

impl PgConfig {
    pub fn ready(&self) -> bool {
        !self.host.trim().is_empty()
            && !self.database.trim().is_empty()
            && !self.user.trim().is_empty()
    }

    /// 端口没填（0）时用 PostgreSQL 的默认端口。
    pub fn port_or_default(&self) -> u16 {
        if self.port == 0 {
            DEFAULT_PG_PORT
        } else {
            self.port
        }
    }
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub struct MqttConfig {
    pub broker: String,
    pub port: u16,
    pub user: String,
    pub password: String,
    pub topic: String,
    pub client_id: String,
    /// 保活间隔（秒）。
    #[serde(default = "default_keepalive")]
    pub keepalive_secs: u32,
}

fn default_keepalive() -> u32 {
    30
}

impl Default for MqttConfig {
    fn default() -> Self {
        // 同 PgConfig：Broker / 端口 / 主题都不预填，弹窗里只用灰色提示给出建议值
        Self {
            broker: String::new(),
            port: 0,
            user: String::new(),
            password: String::new(),
            topic: String::new(),
            client_id: String::new(),
            keepalive_secs: default_keepalive(),
        }
    }
}

impl MqttConfig {
    pub fn ready(&self) -> bool {
        !self.broker.trim().is_empty()
    }

    /// 端口没填（0）时用 MQTT 的默认端口。
    pub fn port_or_default(&self) -> u16 {
        if self.port == 0 {
            DEFAULT_MQTT_PORT
        } else {
            self.port
        }
    }

    /// 主题 / Client ID 允许留空：留空就用内置的默认值，弹窗里那两个灰色
    /// 提示文字写的就是它们。
    pub fn topic_or_default(&self) -> &str {
        match self.topic.trim() {
            "" => DEFAULT_MQTT_TOPIC,
            t => t,
        }
    }

    pub fn client_id_or_default(&self) -> &str {
        match self.client_id.trim() {
            "" => DEFAULT_MQTT_CLIENT_ID,
            id => id,
        }
    }
}

/// RaceBox 云上传（官网 racebox.pro）。
///
/// 和 `sink_mode` 里的 PostgreSQL / MQTT 不是互斥关系：那两条是「把数据送到
/// 自己的库里」，这条是「同时往官网传一份」，所以单独一个开关。
#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub struct CloudConfig {
    /// 同步时是否顺带往官网传一份。
    #[serde(default)]
    pub enabled: bool,
    /// 上传时写进会话文件的设备序列号。0 表示不指定（官网会显示成未知设备）。
    #[serde(default)]
    pub device_serial: u64,
    /// 会话头里的时区偏移（分钟）。+480 = UTC+8。
    #[serde(default = "default_tz_offset")]
    pub tz_offset_min: i16,
    /// 上次导入本地文件的目录，下次打开直接用。
    #[serde(default)]
    pub import_dir: String,
}

fn default_tz_offset() -> i16 {
    480
}

impl Default for CloudConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            device_serial: 0,
            tz_offset_min: default_tz_offset(),
            import_dir: String::new(),
        }
    }
}

/// 界面主题。
#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Debug)]
#[serde(rename_all = "lowercase")]
pub enum Theme {
    Dark,
    Light,
}

impl Default for Theme {
    fn default() -> Self {
        Theme::Dark
    }
}

/// 上传通道：二选一，不做“同时上传”。
///
/// 老配置里可能存着 `"Both"`（早期版本有“两者都传”），所以这里手工反序列化：
/// 认不出来的值一律按直连处理，避免整个 config.json 解析失败被重置成默认配置。
#[derive(Clone, Copy, PartialEq, Eq, Serialize, Debug)]
pub enum SinkMode {
    Database,
    Mqtt,
}

impl<'de> Deserialize<'de> for SinkMode {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let raw = String::deserialize(deserializer)?;
        Ok(match raw.as_str() {
            "Mqtt" => SinkMode::Mqtt,
            _ => SinkMode::Database,
        })
    }
}

impl SinkMode {
    pub fn label(self) -> &'static str {
        match self {
            SinkMode::Database => t!("PostgreSQL 直连", "PostgreSQL direct"),
            SinkMode::Mqtt => "MQTT (RBX2)",
        }
    }
}

impl Default for SinkMode {
    fn default() -> Self {
        SinkMode::Database
    }
}

/// 点窗口关闭按钮（右上角 ×）时的行为，二选一。
#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Debug, Default)]
pub enum CloseAction {
    /// 直接退出应用。
    #[default]
    Quit,
    /// 隐藏到系统托盘（Windows 通知区域 / macOS 菜单栏），后台继续运行。
    Tray,
}

impl CloseAction {
    pub fn label(self) -> &'static str {
        match self {
            CloseAction::Quit => t!("直接退出应用", "Quit the app"),
            // macOS 上常驻的位置是菜单栏，不叫“托盘”
            CloseAction::Tray => {
                if cfg!(target_os = "macos") {
                    t!(
                        "隐藏到菜单栏，后台继续运行",
                        "Hide to menu bar and keep running"
                    )
                } else {
                    t!("隐藏到托盘，后台继续运行", "Hide to tray and keep running")
                }
            }
        }
    }
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub struct Config {
    pub pg: PgConfig,
    pub mqtt: MqttConfig,
    pub sink_mode: SinkMode,
    /// RaceBox 云上传。老配置里没有这一项，默认关闭。
    #[serde(default)]
    pub cloud: CloudConfig,
    /// 点关闭按钮时的行为（老配置里没有这一项，默认直接退出）。
    #[serde(default)]
    pub close_action: CloseAction,
    /// 登录系统后自动启动，并只显示托盘图标。
    #[serde(default)]
    pub auto_start: bool,
    /// 开机启动前等待，避免刚登录时和系统蓝牙、网络初始化争抢。
    #[serde(default = "default_startup_delay")]
    pub startup_delay_secs: u32,
    /// 后台空闲时自动尝试连接记住的设备并同步。
    #[serde(default)]
    pub auto_sync: bool,
    #[serde(default = "default_auto_sync_minutes")]
    pub auto_sync_minutes: u32,
    /// 启动后自动重传落盘缓存。
    #[serde(default = "default_true")]
    pub auto_replay: bool,
    /// 任务完成或失败时发系统通知。
    #[serde(default = "default_true")]
    pub notifications: bool,
    /// 记住主窗口位置和大小。
    #[serde(default = "default_true")]
    pub remember_window: bool,
    #[serde(default)]
    pub window_x: Option<f32>,
    #[serde(default)]
    pub window_y: Option<f32>,
    #[serde(default)]
    pub window_width: Option<f32>,
    #[serde(default)]
    pub window_height: Option<f32>,
    #[serde(default)]
    pub theme: Theme,
    /// 界面语言（老配置里没有这一项，默认中文）。
    #[serde(default)]
    pub lang: Lang,
    pub auto_erase: bool,
    /// 完整同步前若设备仍在录制，先发停止命令并确认停止后再下载。
    /// 老配置里没有这一项，默认开启以避免「设备拒绝下载」。
    #[serde(default = "default_true")]
    pub auto_stop_recording: bool,
    /// 设备内存安全锁的安全码（None = 未配置）。启用安全锁时每次连接都要解锁。
    #[serde(default)]
    pub memory_security_code: Option<u32>,
    pub spool_on_failure: bool,
    pub device_name_filter: String,
    /// 蓝牙扫描超时（秒）。
    #[serde(default = "default_scan_timeout")]
    pub scan_timeout_secs: u32,
    pub last_device_address: Option<String>,
    pub last_device_name: Option<String>,
}

fn default_scan_timeout() -> u32 {
    45
}

fn default_true() -> bool {
    true
}

fn default_startup_delay() -> u32 {
    15
}

fn default_auto_sync_minutes() -> u32 {
    5
}

impl Default for Config {
    fn default() -> Self {
        Self {
            pg: PgConfig::default(),
            mqtt: MqttConfig::default(),
            sink_mode: SinkMode::default(),
            cloud: CloudConfig::default(),
            close_action: CloseAction::default(),
            auto_start: false,
            startup_delay_secs: default_startup_delay(),
            auto_sync: false,
            auto_sync_minutes: default_auto_sync_minutes(),
            auto_replay: true,
            notifications: true,
            remember_window: true,
            window_x: None,
            window_y: None,
            window_width: None,
            window_height: None,
            theme: Theme::default(),
            lang: Lang::default(),
            auto_erase: true,
            auto_stop_recording: true,
            memory_security_code: None,
            spool_on_failure: true,
            device_name_filter: "RaceBox".to_string(),
            scan_timeout_secs: default_scan_timeout(),
            last_device_address: None,
            last_device_name: None,
        }
    }
}

impl Config {
    pub fn uses_database(&self) -> bool {
        matches!(self.sink_mode, SinkMode::Database)
    }

    pub fn uses_mqtt(&self) -> bool {
        matches!(self.sink_mode, SinkMode::Mqtt)
    }
}

/// 应用数据目录名。和安装目录（Windows 上是 `%LOCALAPPDATA%\RaceBox Sync`）同名，
/// 用户在两处看到的是同一个名字，好找。
/// 卸载程序 `uninstall.exe` 里有一份同名常量，改这里要同步改那边。
pub const APP_DIR_NAME: &str = "RaceBox Sync";

/// 用户数据目录：`config.json`、`cloud.json`、日志、待上传队列都放这里。
///
/// 按各平台的通用约定，不另起炉灶：
///   Windows  `%APPDATA%\RaceBox Sync\`（Roaming，和安装目录分开）
///   macOS    `~/Library/Application Support/RaceBox Sync/`
///   Linux    `~/.config/RaceBox Sync/`
///
/// 以前用的是 `ProjectDirs::from("cn", "wongcw", "racewong")`，Windows 上会落到
/// `%APPDATA%\wongcw\racewong\config\` —— 多套一层厂商目录、名字还跟安装目录对不上，
/// 用户翻不着。第一次运行会把老目录里的东西搬过来，见 [`migrate_legacy_dir`]。
pub fn base_dir() -> PathBuf {
    static MIGRATE: std::sync::Once = std::sync::Once::new();
    let dir = data_dir();
    let _ = std::fs::create_dir_all(&dir);
    MIGRATE.call_once(|| migrate_legacy_dir(&dir));
    dir
}

fn data_dir() -> PathBuf {
    if let Some(base) = directories::BaseDirs::new() {
        return base.config_dir().join(APP_DIR_NAME);
    }
    std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."))
}

/// 把老版本（`ProjectDirs` 那套路径）的数据搬到新目录，搬完把老目录删掉。
///
/// 只在**新目录还没有 config.json** 时搬：新目录一旦有配置，说明用户已经在新位置
/// 用过了，这时再覆盖会把他的改动冲掉。
fn migrate_legacy_dir(new_dir: &std::path::Path) {
    let Some(legacy) = directories::ProjectDirs::from("cn", "wongcw", "racewong")
        .map(|pd| pd.config_dir().to_path_buf())
    else {
        return;
    };
    if legacy == new_dir || !legacy.is_dir() || new_dir.join("config.json").exists() {
        return;
    }
    let mut ok = true;
    for name in ["config.json", "cloud.json"] {
        let from = legacy.join(name);
        if from.is_file() && std::fs::copy(&from, new_dir.join(name)).is_err() {
            ok = false;
        }
    }
    // 日志不搬：新目录从零开始记，省得两份日志对不上时间线。
    let from_spool = legacy.join("spool");
    if from_spool.is_dir() {
        if let Ok(entries) = std::fs::read_dir(&from_spool) {
            let to_spool = new_dir.join("spool");
            let _ = std::fs::create_dir_all(&to_spool);
            for entry in entries.flatten() {
                let target = to_spool.join(entry.file_name());
                if std::fs::copy(entry.path(), target).is_err() {
                    ok = false;
                }
            }
        }
    }
    // 全搬成功才删老目录；有一项没搬动就留着，免得数据凭空消失。
    if ok {
        let _ = std::fs::remove_dir_all(&legacy);
        // `%APPDATA%\wongcw\` 是我们专用的，空了就一起收拾掉
        if let Some(parent) = legacy.parent() {
            let _ = std::fs::remove_dir(parent);
        }
    }
}

pub fn config_path() -> PathBuf {
    base_dir().join("config.json")
}

pub fn spool_dir() -> PathBuf {
    let dir = base_dir().join("spool");
    let _ = std::fs::create_dir_all(&dir);
    dir
}

pub fn log_path() -> PathBuf {
    base_dir().join("racewong.log")
}

pub fn load() -> Config {
    let path = config_path();
    let mut cfg = match std::fs::read_to_string(&path) {
        // UTF-8 BOM 会让 serde_json 直接报 "expected value at line 1 column 1"，
        // 然后整份配置被丢掉换成默认值。Windows 上的编辑器/PowerShell 很容易写出
        // 带 BOM 的 JSON，所以读进来先剥掉。
        Ok(text) => match serde_json::from_str::<Config>(text.trim_start_matches('\u{feff}')) {
            Ok(cfg) => cfg,
            Err(e) => {
                eprintln!("配置文件解析失败 {}, 使用默认配置: {e}", path.display());
                Config::default()
            }
        },
        Err(_) => Config::default(),
    };
    // 老版本把 PG/MQTT 密码写在 JSON；先迁进系统凭据库，再重写一份脱敏配置。
    if crate::credentials::migrate_plaintext(&cfg) {
        let _ = save(&cfg);
    }
    crate::credentials::load_config(&mut cfg);
    // 语言是全局状态，读配置的地方就是唯一入口，在这里同步最省事
    // （否则每个调用点都得记着自己 set 一次）
    crate::i18n::set(cfg.lang);
    cfg
}

pub fn save(cfg: &Config) -> std::io::Result<()> {
    let path = config_path();
    let disk = crate::credentials::config_for_disk(cfg).map_err(std::io::Error::other)?;
    let text = serde_json::to_string_pretty(&disk).unwrap_or_else(|_| "{}".to_string());
    atomic_write(&path, text.as_bytes())
}

/// 只把云上传那一段写回 `config.json`。
///
/// 云页面是「改动立即生效」，直接 [`save`] 整份配置会把设置页里用户还没点
/// 「保存设置」的改动一起落盘——那样设置页的「放弃修改」就失效了。
/// 这里读回磁盘上的原文，只替换 `cloud` 这个键，其余原样保留。
pub fn save_cloud(cloud: &CloudConfig) -> std::io::Result<()> {
    let path = config_path();
    // 原文读不回来就别写了：宁可这次云配置存不下，也不能把磁盘上那份配置清掉。
    let text = std::fs::read_to_string(&path)?;
    let mut value: serde_json::Value =
        serde_json::from_str(text.trim_start_matches('\u{feff}')).map_err(std::io::Error::other)?;
    if !value.is_object() {
        return Err(std::io::Error::other(format!(
            "配置文件格式异常: {}",
            path.display()
        )));
    }
    if let Some(obj) = value.as_object_mut() {
        obj.insert(
            "cloud".to_string(),
            serde_json::to_value(cloud).unwrap_or(serde_json::Value::Null),
        );
    }
    let text = serde_json::to_string_pretty(&value).unwrap_or_else(|_| "{}".to_string());
    atomic_write(&path, text.as_bytes())
}

/// 同目录临时文件写完再替换，避免断电或进程崩溃留下半截 JSON。
fn atomic_write(path: &std::path::Path, data: &[u8]) -> std::io::Result<()> {
    let tmp = path.with_extension("json.tmp");
    std::fs::write(&tmp, data)?;
    #[cfg(target_os = "windows")]
    {
        use std::os::windows::ffi::OsStrExt;
        #[link(name = "kernel32")]
        extern "system" {
            fn MoveFileExW(existing: *const u16, new: *const u16, flags: u32) -> i32;
        }
        const MOVEFILE_REPLACE_EXISTING: u32 = 0x1;
        const MOVEFILE_WRITE_THROUGH: u32 = 0x8;
        let from: Vec<u16> = tmp.as_os_str().encode_wide().chain(Some(0)).collect();
        let to: Vec<u16> = path.as_os_str().encode_wide().chain(Some(0)).collect();
        let ok = unsafe {
            MoveFileExW(
                from.as_ptr(),
                to.as_ptr(),
                MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH,
            )
        };
        if ok == 0 {
            return Err(std::io::Error::last_os_error());
        }
    }
    #[cfg(not(target_os = "windows"))]
    std::fs::rename(&tmp, path)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sink_mode_roundtrip() {
        for mode in [SinkMode::Database, SinkMode::Mqtt] {
            let text = serde_json::to_string(&mode).unwrap();
            assert_eq!(serde_json::from_str::<SinkMode>(&text).unwrap(), mode);
        }
    }

    #[test]
    fn bom_prefixed_json_still_parses() {
        // PowerShell 的 Set-Content -Encoding utf8 会在开头写 EF BB BF，
        // 不剥掉的话整份配置会被当成解析失败、静默退回默认值。
        let body = serde_json::to_string(&Config::default()).unwrap();
        let with_bom = format!("\u{feff}{body}");
        let parsed =
            serde_json::from_str::<Config>(with_bom.trim_start_matches('\u{feff}')).unwrap();
        assert_eq!(parsed.lang, Config::default().lang);
        // 反过来确认：不剥 BOM 确实会失败，这个测试才有意义
        assert!(serde_json::from_str::<Config>(&with_bom).is_err());
    }

    #[test]
    fn legacy_both_falls_back_to_database() {
        // 老配置里可能还是 "Both"：不能让它把整个 config.json 解析失败（那样会重置成默认配置）
        assert_eq!(
            serde_json::from_str::<SinkMode>("\"Both\"").unwrap(),
            SinkMode::Database
        );
        assert_eq!(
            serde_json::from_str::<SinkMode>("\"Mqtt\"").unwrap(),
            SinkMode::Mqtt
        );
    }

    #[test]
    fn old_config_without_auto_start_still_loads() {
        let mut value = serde_json::to_value(Config::default()).unwrap();
        value.as_object_mut().unwrap().remove("auto_start");
        let parsed: Config = serde_json::from_value(value).unwrap();
        assert!(!parsed.auto_start);
    }
}

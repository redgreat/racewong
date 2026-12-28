use btleplug::api::{Central, Characteristic, Manager as _, Peripheral as _, ScanFilter, WriteType};
use btleplug::platform::{Adapter, Manager, Peripheral};
use futures_util::Stream;
use futures_util::StreamExt;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use crate::{t, tr};

pub type NotificationStream = Pin<Box<dyn Stream<Item = btleplug::api::ValueNotification> + Send>>;

pub async fn first_adapter() -> Result<Adapter, String> {
    let manager = Manager::new().await.map_err(|e| tr!("蓝牙管理器初始化失败: {e}", "failed to initialise the Bluetooth manager: {e}"))?;
    let mut adapters = manager.adapters().await.map_err(|e| tr!("蓝牙适配器枚举失败: {e}", "failed to enumerate Bluetooth adapters: {e}"))?;
    if adapters.is_empty() {
        return Err(t!("未找到蓝牙适配器，请确认蓝牙已开启", "no Bluetooth adapter found, make sure Bluetooth is on").to_string());
    }
    Ok(adapters.remove(0))
}

/// 设备身份。`key` 用来记住设备，`address` 只用于展示。
///
/// macOS 上 CoreBluetooth 不暴露 MAC，btleplug 的 `address()` 恒为全 0，
/// 拿它当设备标识会把附近所有设备都当成同一台，见 [`find_device`]。
pub struct DeviceInfo {
    pub name: String,
    /// 记住设备用的稳定标识：macOS 是 CoreBluetooth UUID，其它平台是 MAC。
    pub key: String,
    /// 展示用的 MAC，macOS 上拿不到，为空。
    pub address: String,
}

/// 全 0 的地址不代表任何设备：macOS 上所有外设都是这个值。
fn blank_address(address: &str) -> bool {
    address.chars().all(|c| c == '0' || c == ':')
}

/// 展示用的 MAC；macOS 上拿不到，返回空串。
fn display_address(props: &btleplug::api::PeripheralProperties) -> String {
    let address = props.address.to_string();
    if blank_address(&address) {
        String::new()
    } else {
        address
    }
}

/// 扫描到的一台设备该怎么处理。
#[derive(Debug, PartialEq)]
enum Pick {
    /// 就是上次记住的那台，优先用它
    Preferred,
    /// 名字命中过滤条件
    Named,
    Skip,
}

/// 判断一台设备该不该选中：先比上次的设备标识，再比名字过滤。
///
/// 比的是设备标识而不是 MAC：macOS 上 CoreBluetooth 不给 MAC，所有外设的
/// `address()` 都是全 0，拿它比会把附近任意一台蓝牙设备都当成上次的设备。
fn classify(name: &str, key: &str, name_filter: &str, last_key: Option<&str>) -> Pick {
    // 老版本在 macOS 上把全 0 地址写进了配置，那种值匹配不到任何设备
    let last_key = last_key.filter(|key| !blank_address(key));
    match last_key {
        Some(last) if key.eq_ignore_ascii_case(last) => Pick::Preferred,
        _ if !name_filter.is_empty() && name.contains(name_filter) => Pick::Named,
        _ => Pick::Skip,
    }
}

/// 扫描设备；`last_key` 是上次记住的设备标识（见 [`DeviceInfo::key`]），命中就优先用它。
/// `cancel` 被置位时立即停止扫描并返回错误（由调用方翻译成“已取消”）。
pub async fn find_device(
    adapter: &Adapter,
    name_filter: &str,
    last_key: Option<&str>,
    timeout: Duration,
    cancel: &AtomicBool,
    mut on_device: impl FnMut(&str, &str),
) -> Result<Peripheral, String> {
    adapter
        .start_scan(ScanFilter::default())
        .await
        .map_err(|e| tr!("启动扫描失败: {e}", "failed to start scanning: {e}"))?;
    let deadline = std::time::Instant::now() + timeout;
    let result = loop {
        if cancel.load(Ordering::SeqCst) {
            break None;
        }
        let peripherals = adapter.peripherals().await.map_err(|e| tr!("扫描失败: {e}", "scan failed: {e}"))?;
        let mut preferred: Option<Peripheral> = None;
        let mut named: Option<Peripheral> = None;
        for p in peripherals {
            if let Ok(Some(props)) = p.properties().await {
                let name = props.local_name.clone().unwrap_or_default();
                if !name.is_empty() {
                    on_device(&name, &display_address(&props));
                }
                match classify(&name, &p.id().to_string(), name_filter, last_key) {
                    Pick::Preferred => preferred = Some(p.clone()),
                    Pick::Named => {
                        if preferred.is_none() {
                            named = Some(p.clone());
                        }
                    }
                    Pick::Skip => {}
                }
            }
        }
        if preferred.is_some() {
            break preferred;
        }
        if named.is_some() {
            break named;
        }
        if std::time::Instant::now() >= deadline {
            break None;
        }
        tokio::time::sleep(Duration::from_millis(400)).await;
    };
    let _ = adapter.stop_scan().await;
    match result {
        Some(p) => Ok(p),
        None => Err(tr!(
            "扫描超时（{} 秒），未找到 {} 设备",
            "scan timed out after {}s, no {} device found",
            timeout.as_secs(),
            if name_filter.is_empty() { t!("蓝牙", "Bluetooth") } else { name_filter }
        )),
    }
}

pub async fn device_info(peripheral: &Peripheral) -> DeviceInfo {
    let key = peripheral.id().to_string();
    match peripheral.properties().await {
        Ok(Some(props)) => DeviceInfo {
            address: display_address(&props),
            name: props.local_name.unwrap_or_default(),
            key,
        },
        _ => DeviceInfo {
            name: String::new(),
            key,
            address: String::new(),
        },
    }
}

pub async fn connect(peripheral: &Peripheral) -> Result<(Characteristic, Characteristic), String> {
    peripheral.connect().await.map_err(|e| tr!("连接设备失败: {e}", "failed to connect to the device: {e}"))?;
    peripheral
        .discover_services()
        .await
        .map_err(|e| tr!("服务发现失败: {e}", "service discovery failed: {e}"))?;
    let uart_service: btleplug::api::Service = peripheral
        .services()
        .into_iter()
        .find(|s| s.uuid.to_string() == crate::protocol::UART_SERVICE_UUID)
        .ok_or_else(|| t!("设备无 RaceBox UART 服务", "device has no RaceBox UART service").to_string())?;
    let mut rx_char = None;
    let mut tx_char = None;
    for c in peripheral.characteristics() {
        if c.service_uuid != uart_service.uuid {
            continue;
        }
        match c.uuid.to_string().as_str() {
            crate::protocol::RX_CHAR_UUID => rx_char = Some(c),
            crate::protocol::TX_CHAR_UUID => tx_char = Some(c),
            _ => {}
        }
    }
    match (rx_char, tx_char) {
        (Some(rx), Some(tx)) => Ok((rx, tx)),
        _ => Err(t!("设备缺少 RaceBox UART 收发特征", "device is missing the RaceBox UART characteristics").to_string()),
    }
}

pub async fn disconnect(peripheral: &Peripheral) {
    let _ = peripheral.disconnect().await;
}

pub async fn write_command(peripheral: &Peripheral, characteristic: &Characteristic, command: &[u8]) -> Result<(), String> {
    match peripheral
        .write(characteristic, command, WriteType::WithResponse)
        .await
    {
        Ok(()) => Ok(()),
        Err(e) => match peripheral
            .write(characteristic, command, WriteType::WithoutResponse)
            .await
        {
            Ok(()) => Ok(()),
            Err(_) => Err(tr!("写命令失败: {e}", "failed to write command: {e}")),
        },
    }
}

pub async fn subscribe(peripheral: &Peripheral, characteristic: &Characteristic) -> Result<(), String> {
    peripheral
        .subscribe(characteristic)
        .await
        .map_err(|e| tr!("订阅通知失败: {e}", "failed to subscribe to notifications: {e}"))
}

pub async fn unsubscribe(peripheral: &Peripheral, characteristic: &Characteristic) {
    let _ = peripheral.unsubscribe(characteristic).await;
}

/// 读取连接后发出的实时帧，历史轨迹中的电量不能代表当前电量。
pub async fn read_battery(peripheral: &Peripheral, tx: &Characteristic) -> Option<u8> {
    let mut stream = notification_stream(peripheral).await.ok()?;
    subscribe(peripheral, tx).await.ok()?;
    let result = tokio::time::timeout(Duration::from_secs(2), async {
        let mut frames = crate::protocol::FrameReader::new();
        while let Some(data) = stream.next().await {
            if data.uuid != tx.uuid {
                continue;
            }
            frames.push(&data.value);
            while let Some(frame) = frames.next_packet() {
                if frame.class == 0xff && frame.id == crate::protocol::MSG_RECORD_LIVE {
                    if let Some(percent) = crate::protocol::live_battery(&frame.payload) {
                        return Some(percent);
                    }
                }
            }
        }
        None
    }).await.ok().flatten();
    unsubscribe(peripheral, tx).await;
    result
}

pub async fn notification_stream(peripheral: &Peripheral) -> Result<NotificationStream, String> {
    peripheral
        .notifications()
        .await
        .map_err(|e| tr!("获取通知流失败: {e}", "failed to get the notification stream: {e}"))
}

pub async fn next_notification(stream: &mut NotificationStream, timeout: Duration) -> Option<Vec<u8>> {
    match tokio::time::timeout(timeout, stream.next()).await {
        Ok(Some(note)) => Some(note.value),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// macOS 上 btleplug 给每个外设都返回全 0 地址，必须能识别出来当“没有地址”，
    /// 否则记住的设备会匹配到附近任意一台蓝牙设备。
    #[test]
    fn blank_address_detects_missing_mac() {
        assert!(blank_address("00:00:00:00:00"));
        assert!(blank_address(""));
        assert!(!blank_address("A4:C1:38:12:34:56"));
        assert!(!blank_address("E6D8F1A0-9B1C-4D3A-8E2F-0123456789AB"));
    }

    /// 真机扫描结果（macOS）：四台设备 address 全是 00:00:00，只有 id 能区分。
    /// 老配置里存的就是那个全 0 地址，必须当成“没记住设备”，回到名字过滤上。
    #[test]
    fn classify_falls_back_to_name_filter_on_macos() {
        let racebox = "f63aba76-5035-3138-0b9a-27fe84422dd5";
        let garmin = "ba32aeb3-e457-d48d-07d9-417b8e8fd6db";
        let etrex = "88496236-7360-5892-1139-66dc2c321c9c";
        let blank = Some("00:00:00:00:00");

        assert_eq!(classify("RaceBox Mini S 2254300997", racebox, "RaceBox", blank), Pick::Named);
        assert_eq!(classify("GarminSmart 5", garmin, "RaceBox", blank), Pick::Skip);
        assert_eq!(classify("eTrex Solar", etrex, "RaceBox", blank), Pick::Skip);
        // 记住的设备命中就优先，哪怕名字对不上过滤条件
        assert_eq!(classify("RBX2_1234", racebox, "RaceBox Mini S", Some(racebox)), Pick::Preferred);
        // 没设过滤条件时谁都不选，等超时
        assert_eq!(classify("RaceBox Mini S 2254300997", racebox, "", None), Pick::Skip);
    }
}

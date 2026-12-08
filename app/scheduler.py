from __future__ import annotations

import asyncio
import gc
import logging
import time
from collections import deque
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from typing import Any, Awaitable, Callable

from .config import Settings
from .database import Database
from .gateway import GatewayEvent, SerialGateway, SimulatorGateway
from .plc_sync import PlcSyncService
from .protocol import SensorSample, WtvbStreamDecoder, evaluate_alarm, normalize_mac

logger = logging.getLogger(__name__)


PEAK_ABS_FIELDS = (
    "velocity_x", "velocity_y", "velocity_z",
    "displacement_x", "displacement_y", "displacement_z",
    "frequency_x", "frequency_y", "frequency_z",
)
SIGNED_PEAK_FIELDS = (
    "vibration_angle_x", "vibration_angle_y", "vibration_angle_z",
    "acceleration_x", "acceleration_y", "acceleration_z",
    "angular_velocity_x", "angular_velocity_y", "angular_velocity_z",
)


def aggregate_samples(window: list[SensorSample]) -> SensorSample:
    """Aggregate a window of high-rate samples into one persisted record.

    - temperature: arithmetic mean of non-null values
    - velocity/displacement/frequency X/Y/Z: maximum absolute value (preserves stamping peaks)
    - other directional axes: largest-magnitude value
    - battery: latest non-null value
    """
    if len(window) == 1:
        sample = window[0]
        values = sample.as_dict()
        for field_name in PEAK_ABS_FIELDS:
            if values[field_name] is not None:
                values[field_name] = abs(float(values[field_name]))
        return SensorSample(**values)

    latest = window[-1]
    temps = [float(item.temperature) for item in window if item.temperature is not None]
    aggregated: dict[str, Any] = {
        "mac": latest.mac,
        "timestamp": latest.timestamp,
        "source": latest.source,
        "temperature": round(sum(temps) / len(temps), 2) if temps else None,
    }
    for field_name in PEAK_ABS_FIELDS:
        vals = [abs(float(getattr(item, field_name))) for item in window if getattr(item, field_name) is not None]
        aggregated[field_name] = max(vals) if vals else None
    for field_name in SIGNED_PEAK_FIELDS:
        vals = [float(getattr(item, field_name)) for item in window if getattr(item, field_name) is not None]
        aggregated[field_name] = max(vals, key=abs) if vals else None
    batteries = [float(item.battery) for item in window if item.battery is not None]
    aggregated["battery"] = batteries[-1] if batteries else None
    return SensorSample(**aggregated)


@dataclass(slots=True)
class DeviceRuntime:
    mac: str
    status: str = "queued"
    connected_at: float | None = None
    last_seen: float | None = None
    last_discovered: float | None = None
    last_sample_at: float | None = None
    last_cycle_at: float = 0.0
    retry_at: float = 0.0
    failures: int = 0
    handle: int | None = None
    rssi: int | None = None
    error: str | None = None
    latest: dict[str, Any] | None = None
    last_valid_sample: dict[str, Any] | None = None
    recovery_reason: str | None = None
    manual_paused: bool = False
    disconnect_requested: bool = False
    verified: bool = False
    data_stable_since: float | None = None
    early_notifications: deque = field(default_factory=lambda: deque(maxlen=32))
    mtu: int | None = None
    service_count: int | None = None
    broadcast_name: str | None = None
    alarm: dict[str, Any] = field(default_factory=lambda: {"level": "normal", "reasons": []})


def select_victim(states: list[DeviceRuntime], focus_mac: str | None, now: float, dwell: int) -> DeviceRuntime | None:
    candidates = [state for state in states if state.status == "connected" and state.mac != focus_mac]
    if not candidates:
        return None
    completed = [state for state in candidates if state.connected_at is not None and now - state.connected_at >= dwell]
    pool = completed or candidates
    return min(pool, key=lambda state: state.connected_at or 0)


class Scheduler:
    DISCOVERY_SECONDS = 3.0
    DISCOVERY_LIMIT_SECONDS = 8.0
    REDISCOVERY_SECONDS = 30.0
    FIRST_SAMPLE_SECONDS = 20.0
    STALE_SAMPLE_SECONDS = 20.0
    DATA_SETTLE_SECONDS = 5.0
    DISCOVERY_FRESH_SECONDS = 60.0
    CONNECTION_RECOVERY_SECONDS = 10.0

    def __init__(
        self,
        database: Database,
        settings: Settings,
        publish: Callable[[dict[str, Any]], Awaitable[None]],
        plc_sync: PlcSyncService | None = None,
        radio_resetter: Callable[[], Awaitable[tuple[bool, str]]] | None = None,
    ) -> None:
        self.database = database
        self.settings = settings
        self.publish = publish
        self.plc_sync = plc_sync or PlcSyncService(database, settings)
        self._radio_resetter = radio_resetter
        self.decoder = WtvbStreamDecoder(settings.sensor_frame_bytes)
        self._observed_connection_sequence = 0
        self._connection_recovery_until = 0.0
        self.states: dict[str, DeviceRuntime] = {}
        self.focus_mac: str | None = None
        self.focus_until = 0.0
        self._last_persist: dict[str, float] = {}
        self._last_publish: dict[str, float] = {}
        self._sample_windows: dict[str, list[SensorSample]] = {}
        self._device_configs: dict[str, dict[str, Any]] = {}
        self._task: asyncio.Task | None = None
        self._running = False
        self._connect_ready_at = 0.0
        self.gateway = self._make_gateway()
        self.gateway_error: str | None = None
        self._serial_batch: list[str] = []
        self._serial_candidates: set[str] = set()
        self._serial_draining = False
        self._serial_refresh_at = 0.0
        self._serial_focus_pending = False
        self._serial_safe_limit = 7
        self._serial_recovery_reason: str | None = None
        self._gateway_retry_at = 0.0
        self._gateway_retry_attempts = 0
        self._gateway_restarts = 0
        self._ble_radio_resets = 0
        self._last_ble_reset_at = float("-inf")
        self._last_ble_reset_reason: str | None = None
        self._last_ble_reset_result: str | None = None
        self._last_ble_reset_error: str | None = None
        self._ble_resetting = False

    def _eligible_devices(self) -> list[dict[str, Any]]:
        include_simulated = self.settings.gateway_driver == "simulator"
        return [device for device in self.database.list_devices(include_simulated) if device["enabled"]]

    def _make_gateway(self):
        if self.settings.gateway_driver == "ble":
            from .ble_gateway import BleGateway
            return BleGateway(self.settings.connect_timeout_seconds)
        if self.settings.gateway_driver == "serial":
            return SerialGateway(
                self.settings.serial_port,
                self.settings.baudrate,
                self.settings.connect_timeout_seconds,
                connection_profile=self.settings.serial_connection_profile,
            )
        return SimulatorGateway(lambda: [device["mac"] for device in self._eligible_devices()])

    async def _publish_snapshot(self) -> None:
        await self.publish({"type": "snapshot", "snapshot": self.snapshot()})

    async def start(self) -> None:
        if self._running:
            return
        self._running = True
        self._sync_devices()
        try:
            self.gateway.start()
        except Exception as exc:
            self.gateway_error = str(exc)
            logger.exception("Gateway startup failed")
        await self.plc_sync.start(on_change=self._publish_snapshot)
        self._task = asyncio.create_task(self._loop(), name="sensor-scheduler")

    async def stop(self) -> None:
        self._running = False
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        await self.plc_sync.stop()
        self.gateway.stop()
        if hasattr(self.gateway, "aclose"):
            await self.gateway.aclose()

    async def restart_gateway(self, *, automatic: bool = False) -> None:
        """Apply gateway driver/port changes without restarting the web application."""
        previous = self.gateway
        previous.stop()
        if hasattr(previous, "aclose"):
            await previous.aclose()
        self.decoder = WtvbStreamDecoder(self.settings.sensor_frame_bytes)
        self._observed_connection_sequence = 0
        self._connection_recovery_until = 0.0
        self._connect_ready_at = 0.0
        self._serial_batch.clear()
        self._serial_candidates.clear()
        self._serial_draining = False
        self._serial_refresh_at = 0.0
        self._serial_focus_pending = bool(self.focus_mac)
        self._sample_windows.clear()
        if not automatic:
            self._serial_safe_limit = 7
            self._serial_recovery_reason = None
            self._gateway_retry_at = 0.0
            self._gateway_retry_attempts = 0
        now = time.monotonic()
        for state in self.states.values():
            state.status = "paused" if state.manual_paused else "queued"
            state.connected_at = None
            state.handle = None
            state.retry_at = now
            state.error = None
            state.last_seen = None
            state.last_discovered = None
            state.last_sample_at = None
            state.rssi = None
            state.latest = None
            state.last_valid_sample = None
            state.recovery_reason = None
            state.data_stable_since = None
            state.early_notifications.clear()
            state.mtu = None
            state.service_count = None
            state.alarm = {"level": "normal", "reasons": []}
        self.gateway = self._make_gateway()
        if automatic and isinstance(previous, SerialGateway) and isinstance(self.gateway, SerialGateway):
            self.gateway._validated_profile = previous._validated_profile.copy()
            self.gateway._preferred_profile = previous._validated_profile.copy()
            self.gateway._profile_cursor = previous._profile_cursor.copy()
        self.gateway_error = None
        try:
            self.gateway.start()
        except Exception as exc:
            self.gateway_error = str(exc)
            logger.exception("Gateway restart failed")
        await self.publish({"type": "snapshot", "snapshot": self.snapshot()})

    async def _recover_serial_port(self) -> bool:
        """Retry USB/serial I/O failures while keeping manual pauses and queue history."""
        if self.settings.gateway_driver != "serial" or not getattr(self.gateway, "io_failed", False):
            return False
        now = time.monotonic()
        if not self._gateway_retry_at:
            self._gateway_retry_at = now + min(5 * 2 ** min(self._gateway_retry_attempts, 4), 60)
        if now < self._gateway_retry_at:
            return True
        self._gateway_retry_attempts += 1
        self._gateway_restarts += 1
        logger.warning("Reopen serial gateway attempt=%s port=%s", self._gateway_retry_attempts, self.settings.serial_port)
        await self.restart_gateway(automatic=True)
        self._gateway_retry_at = (
            time.monotonic() + min(5 * 2 ** min(self._gateway_retry_attempts, 4), 60)
            if getattr(self.gateway, "io_failed", False) else 0.0
        )
        return True

    async def reset_bluetooth_adapter(
        self, *, reason: str = "手动重置电脑蓝牙适配器", automatic: bool = False
    ) -> dict[str, Any]:
        """Release all BLE sessions, soft-cycle Windows Bluetooth radio, and restart gateway."""
        if self._ble_resetting:
            return {
                "succeeded": False,
                "detail": "蓝牙适配器正在重置中，请稍候",
                "reason": self._last_ble_reset_reason,
                "resets": self._ble_radio_resets,
            }
        self._ble_resetting = True
        self._ble_radio_resets += 1
        self._last_ble_reset_at = time.monotonic()
        self._last_ble_reset_reason = reason
        logger.warning("Starting BLE adapter recovery (automatic=%s): %s", automatic, reason)
        try:
            previous = self.gateway
            previous.stop()
            if hasattr(previous, "aclose"):
                await previous.aclose()
            gc.collect()
            if self._radio_resetter is not None:
                ok, detail = await self._radio_resetter()
            else:
                from .ble_gateway import reset_windows_bluetooth_radio
                ok, detail = await reset_windows_bluetooth_radio()
            self._last_ble_reset_result = detail
            self._last_ble_reset_error = None if ok else detail
            logger.info("BLE adapter recovery result ok=%s detail=%s", ok, detail)
            self.decoder = WtvbStreamDecoder(self.settings.sensor_frame_bytes)
            self._observed_connection_sequence = 0
            self._connection_recovery_until = 0.0
            self._connect_ready_at = 0.0
            self._sample_windows.clear()
            now = time.monotonic()
            for state in self.states.values():
                state.status = "paused" if state.manual_paused else "queued"
                state.connected_at = None
                state.handle = None
                state.retry_at = now
                state.failures = 0
                state.error = None
                state.last_seen = None
                state.last_discovered = None
                state.last_sample_at = None
                state.rssi = None
                state.latest = None
                state.last_valid_sample = None
                state.recovery_reason = None
                state.data_stable_since = None
                state.early_notifications.clear()
                state.mtu = None
                state.service_count = None
                state.alarm = {"level": "normal", "reasons": []}
            self.gateway = self._make_gateway()
            self.gateway_error = None
            try:
                self.gateway.start()
            except Exception as exc:
                self.gateway_error = str(exc)
                logger.exception("BLE gateway restart after radio reset failed")
            await self.publish({"type": "snapshot", "snapshot": self.snapshot()})
            return {
                "succeeded": ok,
                "detail": detail,
                "reason": reason,
                "resets": self._ble_radio_resets,
            }
        finally:
            self._ble_resetting = False

    async def _maybe_auto_reset_bluetooth(self) -> bool:
        """Self-heal wedged Windows BLE stack without requiring a full PC reboot."""
        if (
            self.settings.gateway_driver != "ble"
            or not self.settings.ble_auto_reset_enabled
            or self._ble_resetting
            or getattr(self.gateway, "busy", False)
        ):
            return False
        if any(state.status in {"connecting", "disconnecting"} for state in self.states.values()):
            return False
        now = time.monotonic()
        if now - self._last_ble_reset_at < self.settings.ble_reset_cooldown_seconds:
            return False
        threshold = int(self.settings.ble_reset_failure_threshold)
        unreachable = getattr(self.gateway, "consecutive_unreachable", {}) or {}
        for mac, count in unreachable.items():
            state = self.states.get(mac)
            if state is not None and not state.manual_paused and count >= threshold:
                reason = (
                    f"传感器 {mac} 在线广播但连续 {count} 次 GATT 不可达"
                    "（疑似 Windows 蓝牙协议栈卡死），已自动软重启电脑蓝牙适配器"
                )
                await self.reset_bluetooth_adapter(reason=reason, automatic=True)
                return True
        scan_errors = int(getattr(self.gateway, "consecutive_scan_errors", 0) or 0)
        if scan_errors >= 3 and not self._connected_states():
            reason = f"Windows 蓝牙扫描连续失败 {scan_errors} 次，已自动软重启电脑蓝牙适配器"
            await self.reset_bluetooth_adapter(reason=reason, automatic=True)
            return True
        return False

    async def _loop(self) -> None:
        while self._running:
            try:
                self._sync_devices()
                for event in self.gateway.poll():
                    await self._handle_event(event)
                if await self._recover_serial_port():
                    await asyncio.sleep(0.1)
                    continue
                if await self._maybe_auto_reset_bluetooth():
                    await asyncio.sleep(0.1)
                    continue
                await self._adopt_registered_links()
                self._expire_focus()
                self._check_timeouts()
                self._rotate_completed()
                self._fill_connections()
            except Exception as exc:
                self.gateway_error = self.gateway_error or str(exc)
                logger.exception("Scheduler iteration failed")
            await asyncio.sleep(0.1)

    async def _adopt_registered_links(self) -> None:
        """A device can be registered after its startup connection event."""
        if self.settings.gateway_driver != "serial" or self.gateway.busy:
            return
        for mac, handle in tuple(self.gateway.active_links.items()):
            state = self.states.get(mac)
            if (mac in self._device_configs and state is not None
                    and not state.manual_paused
                    and state.status in {"queued", "retrying"}):
                await self._handle_event(GatewayEvent("connected", mac, handle=handle))

    def _sync_devices(self) -> None:
        devices = self._eligible_devices()
        self._device_configs = {device["mac"]: device for device in devices}
        eligible = set(self._device_configs)
        for mac in eligible:
            if mac not in self.states:
                self.states[mac] = DeviceRuntime(mac)
                # A newly enabled/registered target gets one prompt discovery.
                self._serial_refresh_at = 0.0
        for mac in list(self.states):
            if mac not in eligible:
                state = self.states[mac]
                if state.status == "connected":
                    if not getattr(self.gateway, "busy", False):
                        logger.info("Disconnect disabled device mac=%s", mac)
                        self.gateway.disconnect(mac)
                        state.status = "disconnecting"
                elif state.status not in {"connecting", "disconnecting"}:
                    del self.states[mac]

    async def _handle_event(self, event: GatewayEvent) -> None:
        if event.kind not in {"scan", "notify"}:
            logger.info("Gateway event kind=%s mac=%s handle=%s message=%s", event.kind, event.mac, event.handle, event.message)
        if event.kind == "warning":
            # A damaged notification is not a failed BLE connection. Discard
            # its partial frame so a later valid packet cannot complete it.
            if event.mac:
                self.decoder.forget(event.mac)
            else:
                self.decoder = WtvbStreamDecoder(self.settings.sensor_frame_bytes)
            return
        if event.kind == "error":
            message = event.message or ""
            if self.settings.gateway_driver == "serial" and any(code in message for code in (
                    "SERIAL_COLLISION_SUSPECTED", "AT_RESPONSE_TIMEOUT")):
                self._serial_draining = True
                self._serial_batch.clear()
                self._serial_candidates.clear()
                if "SERIAL_COLLISION_SUSPECTED" in message:
                    self._serial_safe_limit = max(1, self._connection_limit() - 1)
                    self._serial_recovery_reason = f"检测到串口控制指令干扰，本次运行已降为最多 {self._connection_limit()} 台同时采集"
                logger.warning("Restart serial batch after transport failure: %s", message)
            if event.mac:
                state = self.states.get(event.mac)
                if not state:
                    return
                state.early_notifications.clear()
                self.decoder.forget(event.mac)
                if hasattr(self, "_sample_windows"):
                    self._sample_windows.pop(event.mac, None)
                # A failed peer must be observed again before another attempt.
                self._serial_candidates.discard(event.mac)
                self._serial_batch = [mac for mac in self._serial_batch if mac != event.mac]
                state.status = "paused" if state.manual_paused else "retrying"
                state.failures += 1
                state.error = event.message
                state.connected_at = None
                state.handle = None
                state.disconnect_requested = False
                state.last_cycle_at = time.monotonic()
                # Try each compatibility profile promptly before applying the
                # longer exponential backoff used for persistently absent units.
                if self.settings.gateway_driver == "ble":
                    retry_delay = min(
                        max(10, self.settings.reconnect_base_seconds) * 2 ** min(state.failures - 1, 4), 120
                    )
                elif state.failures <= 5:
                    retry_delay = min(self.settings.reconnect_base_seconds, 10)
                else:
                    retry_delay = min(
                        self.settings.reconnect_base_seconds * (2 ** min(state.failures - 6, 4)), 600
                    )
                state.retry_at = time.monotonic() + retry_delay
                self._connect_ready_at = time.monotonic() + 2.0
            else:
                self.gateway_error = self.gateway_error or event.message
            return
        if not event.mac:
            return
        state = self.states.get(event.mac)
        if not state:
            return
        now = time.monotonic()
        if event.kind == "scan":
            state.last_seen = now
            state.last_discovered = now
            state.rssi = event.rssi
            if event.message:
                state.broadcast_name = event.message
        elif event.kind == "connected":
            if state.status == "connected" and state.handle == event.handle:
                return  # A connection-list replay must not reset live samples.
            state.status = "disconnecting" if state.manual_paused else "connected"
            state.connected_at = now
            state.handle = event.handle
            state.mtu = event.mtu
            state.service_count = event.service_count
            state.error = None
            state.recovery_reason = None
            state.data_stable_since = None
            state.last_sample_at = None
            state.latest = None
            self.decoder.forget(event.mac)
            self._connect_ready_at = now + 2.0
            # Long connection procedures must not consume the collection window.
            self._serial_refresh_at = now + max(self.settings.dwell_seconds, self.REDISCOVERY_SECONDS)
            if state.manual_paused and not state.disconnect_requested:
                state.disconnect_requested = True
                self.gateway.disconnect(state.mac)
            buffered = list(state.early_notifications)
            state.early_notifications.clear()
            if not state.manual_paused:
                for handle, payload, received_at in buffered:
                    if handle == state.handle:
                        for sample in self.decoder.feed(event.mac, payload, source=self.settings.gateway_driver):
                            await self._accept_sample(sample, received_at=received_at)
        elif event.kind == "disconnected":
            silent_link = (state.status == "connected" and state.last_sample_at is None)
            if silent_link and self.settings.gateway_driver in {"serial", "ble"}:
                self._prepare_no_data_retry(state, now)
            self.decoder.forget(event.mac)
            if hasattr(self, "_sample_windows"):
                self._sample_windows.pop(event.mac, None)
            state.early_notifications.clear()
            state.last_sample_at = None
            state.error = state.recovery_reason or (None if state.manual_paused else event.message)
            state.status = (
                "paused" if state.manual_paused
                else "retrying" if state.recovery_reason else "queued"
            )
            state.recovery_reason = None
            state.disconnect_requested = False
            state.connected_at = None
            state.handle = None
            state.last_cycle_at = now
            self._connect_ready_at = now + 1.0
        elif event.kind == "notify" and event.payload:
            if state.manual_paused:
                return
            if self.settings.gateway_driver in {"serial", "ble"}:
                if state.status == "connecting":
                    state.early_notifications.append((event.handle, event.payload, now))
                    return
                if state.status != "connected" or event.handle != state.handle:
                    return
            state.last_seen = now
            for sample in self.decoder.feed(event.mac, event.payload, source=self.settings.gateway_driver):
                await self._accept_sample(sample)

    async def _accept_sample(self, sample: SensorSample, *, received_at: float | None = None) -> None:
        now = time.monotonic() if received_at is None else received_at
        state = self.states[sample.mac]
        if state.last_sample_at is None:
            logger.info("First valid sensor sample mac=%s temperature=%s", sample.mac, sample.temperature)
        if state.last_sample_at is None or now - state.last_sample_at > 2.0:
            state.data_stable_since = now
        state.last_sample_at = now
        state.verified = True
        if isinstance(self.gateway, SerialGateway):
            self.gateway.report_data(sample.mac)
            if not self.gateway.io_failed and not self.gateway._faulted:
                self._gateway_retry_attempts = 0
                self.gateway_error = None
        state.failures = 0
        state.latest = sample.as_dict()
        state.last_valid_sample = state.latest
        thresholds = self._device_configs.get(sample.mac, {}).get("thresholds", {})
        state.alarm = evaluate_alarm(sample, thresholds)
        self._sample_windows.setdefault(sample.mac, []).append(sample)
        persist_interval = self.settings.persist_interval_seconds
        if now - self._last_persist.get(sample.mac, 0) >= persist_interval:
            window = self._sample_windows.pop(sample.mac, []) or [sample]
            aggregated = aggregate_samples(window)
            self.database.save_sample(aggregated, run_id=self.plc_sync.current_run_id)
            self._last_persist[sample.mac] = now
        publish_interval = 1.0 / max(self.settings.web_refresh_hz, 1)
        if now - self._last_publish.get(sample.mac, 0) >= publish_interval:
            await self.publish({"type": "sample", "mac": sample.mac, "sample": state.latest, "status": self.status_dict(sample.mac)})
            self._last_publish[sample.mac] = now

    def _connected_states(self) -> list[DeviceRuntime]:
        return [state for state in self.states.values() if state.status in {"connected", "connecting", "disconnecting"}]

    def _expire_focus(self) -> None:
        if self.focus_mac and time.monotonic() > self.focus_until:
            self.focus_mac = None

    def _check_timeouts(self) -> None:
        now = time.monotonic()
        sequence = getattr(self.gateway, "connection_finished_sequence", 0)
        if sequence != self._observed_connection_sequence:
            self._observed_connection_sequence = sequence
            self._connection_recovery_until = (
                self.gateway.connection_finished_at + self.CONNECTION_RECOVERY_SECONDS
            )
        for state in self.states.values():
            if (self.settings.gateway_driver in {"serial", "ble"} and state.status == "connected"
                    and state.connected_at is not None and not getattr(self.gateway, "busy", False)):
                last_data = state.last_sample_at if state.last_sample_at is not None else state.connected_at
                grace = self.STALE_SAMPLE_SECONDS if state.last_sample_at is not None else self.FIRST_SAMPLE_SECONDS
                if now < self._connection_recovery_until:
                    continue
                if now - last_data >= grace:
                    self._prepare_no_data_retry(state, now)
                    state.status = "disconnecting"
                    self.gateway.disconnect(state.mac)
                    return
            if state.status == "connecting" and state.connected_at and now - state.connected_at > self.settings.connect_timeout_seconds + 20 and not getattr(self.gateway, "busy", False):
                state.status = "retrying"
                state.error = "连接超时"
                state.failures += 1
                state.retry_at = now + self.settings.reconnect_base_seconds
                state.connected_at = None
                self._connect_ready_at = now + 2.0
                state.last_cycle_at = now
                logger.error("Scheduler connection timeout mac=%s", state.mac)

    def _prepare_no_data_retry(self, state: DeviceRuntime, now: float) -> None:
        state.failures += 1
        state.recovery_reason = (
            "采集数据中断，保留已验证的连接方式并等待重新扫描"
            if state.verified else "已连接但未收到有效数据，已隔离该连接并等待重试"
        )
        state.error = state.recovery_reason
        state.retry_at = now + min(30 * 2 ** min(state.failures - 1, 3), 240)
        self.gateway.report_no_data(state.mac)
        self._serial_batch = [mac for mac in self._serial_batch if mac != state.mac]
        self._serial_candidates.discard(state.mac)
        logger.warning("No valid data mac=%s retry_in=%.0fs", state.mac, state.retry_at - now)

    def _rotate_completed(self) -> None:
        if self.settings.gateway_driver == "serial":
            return  # Serial links rotate as a batch before the next scan.
        if getattr(self.gateway, "busy", False) or any(s.status in {"connecting", "disconnecting"} for s in self.states.values()):
            return
        now = time.monotonic()
        waiting = [state for state in self.states.values() if not state.manual_paused and state.status in {"queued", "retrying"} and state.retry_at <= now]
        if not waiting:
            return
        if self.settings.gateway_driver == "ble":
            # Never recycle a good link to make room when a slot is already
            # free, or when the replacement has not advertised after release.
            if len(self._connected_states()) < self._connection_limit():
                return
            waiting = [state for state in waiting if self.gateway.discovered(state.mac)]
            if not waiting:
                self.gateway.scan()
                return
        for state in self.states.values():
            if (
                state.status == "connected"
                and state.mac != self.focus_mac
                and state.connected_at is not None
                and now - state.connected_at >= self.settings.dwell_seconds
            ):
                state.status = "disconnecting"
                self.gateway.disconnect(state.mac)
                break

    def _fill_connections(self) -> None:
        if self.settings.gateway_driver == "serial":
            self._schedule_serial()
            return
        if getattr(self.gateway, "busy", False):
            return
        now = time.monotonic()
        limit = self._connection_limit()
        active = self._connected_states()
        if len(active) > limit:
            victim = select_victim(list(self.states.values()), self.focus_mac, now, 0)
            if victim:
                victim.status = "disconnecting"
                self.gateway.disconnect(victim.mac)
            return
        # EW-DTU02 supports several established links, but only one connection
        # procedure/GATT discovery should be in flight at a time.
        if any(state.status in {"connecting", "disconnecting"} for state in self.states.values()):
            return
        if self.settings.gateway_driver == "ble" and any(
            s.last_sample_at is None or now - s.last_sample_at > 10.0
            or s.data_stable_since is None or now - s.data_stable_since < self.DATA_SETTLE_SECONDS
            for s in active
        ):
            return
        if now < getattr(self, "_connect_ready_at", 0.0):
            return
        if self.focus_mac:
            focus = self.states.get(self.focus_mac)
            if focus and focus.status not in {"connected", "connecting", "disconnecting"} and focus.retry_at <= now and self._ready_to_connect(focus, now):
                if len(active) >= limit:
                    victim = select_victim(list(self.states.values()), self.focus_mac, now, self.settings.dwell_seconds)
                    if victim:
                        victim.status = "disconnecting"
                        self.gateway.disconnect(victim.mac)
                        return
                self._connect(focus, now)
                return
        slots = limit - len(active)
        if slots <= 0:
            return
        candidates = [
            state for state in self.states.values()
            if state.status in {"queued", "retrying"}
            and not state.manual_paused
            and state.retry_at <= now
            and state.mac != self.focus_mac
            and self._ready_to_connect(state, now)
        ]
        candidates.sort(key=lambda state: (state.last_cycle_at, state.failures))
        if getattr(self.gateway, "busy", False):
            return  # A BLE readiness check may have started discovery.
        if candidates:
            self._connect(candidates[0], now)

    def _schedule_serial(self) -> None:
        """Collect for a full dwell, then discover and connect the next batch."""
        gateway = self.gateway
        if gateway.busy:
            return
        limit = self._connection_limit()
        # Reopening the serial port does not disconnect existing BLE links.
        # Release unregistered/disabled links rather than scanning over them.
        for mac in tuple(gateway.active_links):
            state = self.states.get(mac)
            if mac not in self._device_configs or (state is not None and state.manual_paused):
                gateway.disconnect(mac)
                return
        if any(s.status in {"connecting", "disconnecting"} for s in self.states.values()):
            return
        now = time.monotonic()
        if now < self._connect_ready_at:
            return
        active = [s for s in self.states.values() if s.status == "connected"]
        waiting = [s for s in self.states.values()
                   if not s.manual_paused and s.status in {"queued", "retrying"} and s.retry_at <= now]
        # Scan identities belong to a recent discovery, not an unbounded batch.
        fresh = {s.mac for s in self.states.values() if s.last_discovered is not None
                 and now - s.last_discovered <= self.DISCOVERY_FRESH_SECONDS}
        self._serial_candidates.intersection_update(fresh)
        self._serial_batch = [mac for mac in self._serial_batch if mac in fresh]
        if len(active) > limit:
            victim = select_victim(active, self.focus_mac, now, 0)
            if victim:
                victim.status = "disconnecting"
                gateway.disconnect(victim.mac)
            return
        focus = self.states.get(self.focus_mac)
        # A focus already in this batch can use a free slot without rediscovery.
        if self.focus_mac in self._serial_batch:
            self._serial_batch.remove(self.focus_mac)
            self._serial_batch.insert(0, self.focus_mac)
        focus_switch = (self._serial_focus_pending and focus in waiting
                        and (focus.mac not in self._serial_batch
                             or len(active) >= limit))
        batch_ready = any(s.mac in self._serial_candidates for s in waiting)
        dwell_complete = bool(active) and all(
            s.connected_at is not None
            and now - s.connected_at >= self.settings.dwell_seconds
            for s in active
        )
        if (not self._serial_draining and not focus_switch and waiting
                and not (focus and focus.status == "connected")
                and dwell_complete
                and (len(active) >= limit or (not batch_ready and now >= self._serial_refresh_at))):
            # Do not reconnect a just-completed device into the channel freed
            # by its own rotation. Finish this batch, then scan for the next.
            self._serial_draining = True
            self._serial_batch.clear()
            self._serial_candidates.clear()
        if not self._serial_draining and not focus_switch and any(
            s.last_sample_at is None or now - s.last_sample_at > 10.0
            or s.data_stable_since is None or now - s.data_stable_since < self.DATA_SETTLE_SECONDS
            for s in active
        ):
            # Confirm data flow before adding another radio/GATT procedure.
            # _check_timeouts isolates a silent peer instead of stalling forever.
            return
        if not self._serial_draining and not focus_switch and len(active) < limit:
            while self._serial_batch:
                candidate = self.states.get(self._serial_batch.pop(0))
                if candidate in waiting and candidate.mac in self._device_configs:
                    self._connect(candidate, now)
                    return
            retries = [s for s in waiting if s.mac in self._serial_candidates]
            if retries:
                retries.sort(key=lambda s: (s.mac != self.focus_mac, s.last_cycle_at, s.failures))
                self._connect(retries[0], now)
                return
        if active and focus_switch:
            self._serial_draining = True
            self._serial_batch.clear()
            self._serial_candidates.clear()
        if self._serial_draining:
            if active:
                victim = min(active, key=lambda s: s.connected_at or 0)
                victim.status = "disconnecting"
                gateway.disconnect(victim.mac)
                return
            if gateway.active_links:
                return
            self._serial_draining = False
        if active or gateway.active_links:
            return
        if not waiting:
            return
        if gateway.scanning is not True:
            gateway.scan()
            return
        started = gateway.scan_started_at
        if started is None or now - started < self.DISCOVERY_SECONDS:
            return
        candidates = [s for s in waiting if s.last_discovered is not None
                      and s.last_discovered >= started]
        enough = len(candidates) >= min(len(waiting), limit)
        focus_seen = focus not in waiting or focus in candidates
        # With more registered devices than channels, use the whole discovery
        # window so slower advertisements can enter the next batch.
        full_window = len(waiting) > limit and not (focus in waiting and focus in candidates)
        if (full_window or not enough or not focus_seen) and now - started < self.DISCOVERY_LIMIT_SECONDS:
            return
        if not candidates:
            return
        if focus in waiting and focus not in candidates:
            focus.error = "本轮未发现优先设备，请确认供电、距离及手机连接状态；稍后自动重试"
        candidates.sort(key=self._queue_sort_key)
        self._serial_batch = [s.mac for s in candidates]
        self._serial_candidates = set(self._serial_batch)
        self._serial_focus_pending = False
        self._serial_refresh_at = now + self.REDISCOVERY_SECONDS
        gateway.stop_scan()

    def _connect(self, state: DeviceRuntime, now: float) -> None:
        logger.info("Schedule connection mac=%s failures=%s rssi=%s", state.mac, state.failures, state.rssi)
        state.status = "connecting"
        state.connected_at = now
        state.error = None
        state.early_notifications.clear()
        self.decoder.forget(state.mac)
        if hasattr(self, "_sample_windows"):
            self._sample_windows.pop(state.mac, None)
        state.last_sample_at = None
        state.latest = None
        state.data_stable_since = None
        state.mtu = None
        state.service_count = None
        self.gateway.connect(state.mac)

    def _ready_to_connect(self, state: DeviceRuntime, now: float) -> bool:
        if self.settings.gateway_driver == "ble":
            if not self.gateway.discovered(state.mac):
                self.gateway.scan()
                return False
            return not self.gateway.busy
        if self.settings.gateway_driver != "serial":
            return True
        return state.mac in self._serial_batch and self.gateway.scanning is False

    def request_focus(self, mac: str) -> None:
        mac = normalize_mac(mac)
        if mac not in self.states:
            self.states[mac] = DeviceRuntime(mac)
        self.states[mac].retry_at = min(self.states[mac].retry_at, time.monotonic())
        self.focus_mac = mac
        self._serial_focus_pending = True
        self.focus_until = time.monotonic() + self.settings.focus_lease_seconds

    def _connection_limit(self) -> int:
        if self.settings.gateway_driver == "serial":
            return min(self.settings.max_connections, self.settings.serial_concurrency_limit, self._serial_safe_limit)
        return self.settings.max_connections

    def _queue_sort_key(self, state: DeviceRuntime) -> tuple:
        return (state.mac != self.focus_mac, state.last_cycle_at,
                not state.verified, state.failures, state.mac)

    def queue_order(self) -> list[str]:
        """Return the current best estimate of connection order for the UI."""
        now = time.monotonic()
        waiting = [s for s in self.states.values()
                   if not s.manual_paused and s.status in {"queued", "retrying"}]
        ready = [s for s in waiting if s.retry_at <= now]
        delayed = [s for s in waiting if s.retry_at > now]
        if (self.settings.gateway_driver == "serial" and not self._serial_draining
                and sum(s.status == "connected" for s in self.states.values()) < self._connection_limit()):
            batch = [self.states[mac] for mac in self._serial_batch
                     if mac in self.states and self.states[mac] in ready]
            seen = {s.mac for s in batch}
            candidates = sorted((s for s in ready if s.mac not in seen
                                 and s.mac in self._serial_candidates), key=self._queue_sort_key)
            seen.update(s.mac for s in candidates)
            ready = batch + candidates + sorted((s for s in ready if s.mac not in seen),
                                                key=self._queue_sort_key)
        else:
            ready.sort(key=self._queue_sort_key)
        delayed.sort(key=lambda s: (s.retry_at, *self._queue_sort_key(s)))
        return [s.mac for s in ready + delayed]

    async def pause_device(self, mac: str) -> None:
        mac = normalize_mac(mac)
        state = self.states.get(mac)
        if state is None:
            raise ValueError("设备未启用，无法在本次运行中暂停")
        state.manual_paused = True
        state.error = None
        state.early_notifications.clear()
        self.decoder.forget(state.mac)
        if hasattr(self, "_sample_windows"):
            self._sample_windows.pop(state.mac, None)
        state.last_sample_at = None
        state.latest = None
        state.data_stable_since = None
        if self.focus_mac == mac:
            self.clear_focus()
        if state.status == "disconnecting":
            # The scheduler already queued this exact disconnect for a batch
            # rotation; avoid sending a duplicate AT+DISCON transaction.
            state.disconnect_requested = True
            state.status = "disconnecting"
        elif state.status == "connecting" and mac not in getattr(self.gateway, "active_links", {}):
            # Keep the current connection transaction alive. Its success event
            # will honor manual_paused and enqueue one real disconnect.
            state.disconnect_requested = False
            state.error = "已请求暂停，等待当前连接事务结束"
        elif state.status == "connected" or mac in getattr(self.gateway, "active_links", {}):
            if not state.disconnect_requested:
                state.disconnect_requested = True
                self.gateway.disconnect(mac)
            state.status = "disconnecting"
        else:
            state.status = "paused"
        await self.publish({"type": "snapshot", "snapshot": self.snapshot()})

    async def resume_device(self, mac: str) -> None:
        mac = normalize_mac(mac)
        state = self.states.get(mac)
        if state is None:
            raise ValueError("设备未启用，无法重新连接")
        state.manual_paused = False
        # Resuming an intent must not create a second connection transaction
        # while the original CONN or DISCON still owns the gateway.
        if state.status not in {"connecting", "disconnecting", "connected"}:
            state.disconnect_requested = False
            state.status = "queued"
        state.retry_at = time.monotonic()
        state.error = None
        state.recovery_reason = None
        self._serial_refresh_at = 0.0
        await self.publish({"type": "snapshot", "snapshot": self.snapshot()})

    def heartbeat_focus(self) -> None:
        if self.focus_mac:
            self.focus_until = time.monotonic() + self.settings.focus_lease_seconds

    def clear_focus(self) -> None:
        self.focus_mac = None
        self.focus_until = 0
        self._serial_focus_pending = False

    async def remove_device(self, mac: str) -> None:
        """Stop scheduling a device before its database registration is removed."""
        mac = normalize_mac(mac)
        state = self.states.pop(mac, None)
        self._device_configs.pop(mac, None)
        self._last_persist.pop(mac, None)
        self._last_publish.pop(mac, None)
        self._sample_windows.pop(mac, None)
        self.decoder.forget(mac)
        if self.focus_mac == mac:
            self.clear_focus()
        if state and state.status in {"connected", "connecting", "disconnecting"} and not getattr(self.gateway, "_faulted", False):
            try:
                self.gateway.disconnect(mac)
            except Exception:
                pass
        await self.publish({"type": "snapshot", "snapshot": self.snapshot()})

    def status_dict(self, mac: str) -> dict[str, Any]:
        state = self.states.get(normalize_mac(mac))
        if not state:
            return {"status": "disabled", "is_focus": False}
        now = time.monotonic()
        return {
            "status": state.status,
            "manual_paused": state.manual_paused,
            "handle": state.handle,
            "mtu": state.mtu,
            "service_count": state.service_count,
            "broadcast_name": state.broadcast_name,
            "is_focus": state.mac == self.focus_mac,
            "connected_seconds": round(now - state.connected_at, 1) if state.connected_at else None,
            "last_seen_seconds_ago": round(now - state.last_seen, 1) if state.last_seen else None,
            "last_discovered_seconds_ago": round(now - state.last_discovered, 1) if state.last_discovered else None,
            "last_sample_seconds_ago": round(now - state.last_sample_at, 1) if state.last_sample_at else None,
            "collecting": state.status == "connected" and state.last_sample_at is not None and now - state.last_sample_at <= 10,
            "rssi": state.rssi,
            "failures": state.failures,
            "error": state.error,
            "latest": state.latest or state.last_valid_sample,
            "retry_seconds": round(max(0, state.retry_at - now), 1),
            "alarm": state.alarm,
        }

    def snapshot(self) -> dict[str, Any]:
        diagnostics = self.gateway.diagnostics()
        fault = diagnostics.get("first_fault")
        return {
            "queue_order": self.queue_order(),
            "gateway": {
                "name": self.gateway.name,
                "driver": self.settings.gateway_driver,
                "error": fault["message"] if fault else self.gateway_error,
                **diagnostics,
                "connected": sum(state.status == "connected" for state in self.states.values()),
                "maximum": self._connection_limit(),
                "requested_maximum": self.settings.max_connections,
                "adaptive_warning": self._serial_recovery_reason if self.settings.gateway_driver == "serial" else None,
                "data_recovery_seconds": round(max(0.0, self._connection_recovery_until - time.monotonic()), 1),
                "automatic_reconnect_attempts": self._gateway_restarts,
                "automatic_reconnect_seconds": (
                    round(max(0, self._gateway_retry_at - time.monotonic()), 1)
                    if getattr(self.gateway, "io_failed", False) else None
                ),
                "ble_radio_resets": self._ble_radio_resets,
                "ble_radio_reset_reason": self._last_ble_reset_reason,
                "ble_radio_reset_result": self._last_ble_reset_result,
                "ble_radio_reset_error": self._last_ble_reset_error,
                "ble_resetting": self._ble_resetting,
            },
            "production": self.plc_sync.status_dict(),
            "focus_mac": self.focus_mac,
            "devices": {mac: self.status_dict(mac) for mac in self.states},
            "time": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        }

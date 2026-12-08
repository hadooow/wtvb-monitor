"""Windows BLE path using the vendor's FFE5 service and FFE4 notifications."""
from __future__ import annotations

import asyncio
import gc
import logging
import subprocess
import sys
import time
from collections import deque
from queue import Empty, Queue

from bleak.exc import BleakError

from .gateway import GatewayEvent
from .protocol import normalize_mac

logger = logging.getLogger(__name__)
SERVICE_UUID = '0000ffe5-0000-1000-8000-00805f9a34fb'
NOTIFY_UUID = '0000ffe4-0000-1000-8000-00805f9a34fb'
TARGETED_UNCACHED = 'targeted_uncached'
FULL_UNCACHED = 'full_uncached'
TARGETED_CACHED = 'targeted_cached'

_PS_RESET_BT_SCRIPT = r"""
$ErrorActionPreference = 'Stop'
Add-Type -AssemblyName System.Runtime.WindowsRuntime
$asTaskGeneric = ([System.WindowsRuntimeSystemExtensions].GetMethods() | Where-Object {
  $_.Name -eq 'AsTask' -and $_.GetParameters().Count -eq 1 -and $_.GetParameters()[0].ParameterType.Name -eq 'IAsyncOperation`1'
})[0]
function Await($WinRtTask, $ResultType) {
  $asTask = $asTaskGeneric.MakeGenericMethod($ResultType)
  $netTask = $asTask.Invoke($null, @($WinRtTask))
  $netTask.Wait(-1) | Out-Null
  $netTask.Result
}
[Windows.Devices.Radios.Radio,Windows.System.Devices,ContentType=WindowsRuntime] | Out-Null
[Windows.Devices.Radios.RadioAccessStatus,Windows.System.Devices,ContentType=WindowsRuntime] | Out-Null
[Windows.Devices.Radios.RadioKind,Windows.System.Devices,ContentType=WindowsRuntime] | Out-Null
[Windows.Devices.Radios.RadioState,Windows.System.Devices,ContentType=WindowsRuntime] | Out-Null
$access = Await ([Windows.Devices.Radios.Radio]::RequestAccessAsync()) ([Windows.Devices.Radios.RadioAccessStatus])
if ($access -ne [Windows.Devices.Radios.RadioAccessStatus]::Allowed) {
  throw "Radio access status: $access"
}
$radios = Await ([Windows.Devices.Radios.Radio]::GetRadiosAsync()) ([System.Collections.Generic.IReadOnlyList[Windows.Devices.Radios.Radio]])
$bt = @($radios | Where-Object { $_.Kind -eq [Windows.Devices.Radios.RadioKind]::Bluetooth })
if ($bt.Count -eq 0) {
  throw 'No Bluetooth radio found'
}
foreach ($r in $bt) {
  Await ($r.SetStateAsync([Windows.Devices.Radios.RadioState]::Off)) ([Windows.Devices.Radios.RadioAccessStatus]) | Out-Null
}
Start-Sleep -Seconds __OFF_SECONDS__
foreach ($r in $bt) {
  Await ($r.SetStateAsync([Windows.Devices.Radios.RadioState]::On)) ([Windows.Devices.Radios.RadioAccessStatus]) | Out-Null
}
Start-Sleep -Seconds __SETTLE_SECONDS__
Write-Output "OK:$($bt.Count)"
"""


async def reset_windows_bluetooth_radio(
    off_seconds: float = 3.0, settle_seconds: float = 3.0
) -> tuple[bool, str]:
    """Soft-cycle Windows Bluetooth radio (OFF -> ON) via WinRT Radio API.

    Clears wedged WinRT/HCI BLE controller states without rebooting Windows.
    """
    if sys.platform != 'win32':
        return False, '当前系统非 Windows，已跳过蓝牙适配器硬件开关并完成软件会话重建'
    try:
        from winrt.windows.devices.radios import Radio, RadioAccessStatus, RadioKind, RadioState  # type: ignore

        access = await asyncio.wait_for(Radio.request_access_async(), 10)
        if access != RadioAccessStatus.ALLOWED:
            return False, f'WinRT 蓝牙控制权限受限: {access}'
        radios = await asyncio.wait_for(Radio.get_radios_async(), 10)
        bt_radios = [radio for radio in radios if radio.kind == RadioKind.BLUETOOTH]
        if not bt_radios:
            return False, '未检测到可控制的 Windows 蓝牙适配器'
        for radio in bt_radios:
            await asyncio.wait_for(radio.set_state_async(RadioState.OFF), 10)
        await asyncio.sleep(off_seconds)
        for radio in bt_radios:
            await asyncio.wait_for(radio.set_state_async(RadioState.ON), 10)
        await asyncio.sleep(settle_seconds)
        return True, f'WinRT 蓝牙适配器软重启成功（{len(bt_radios)} 个适配器）'
    except ImportError:
        pass
    except Exception as exc:
        logger.warning('Direct WinRT radio reset failed, falling back to PowerShell: %s', exc)

    script = (
        _PS_RESET_BT_SCRIPT
        .replace('__OFF_SECONDS__', str(max(1, int(round(off_seconds)))))
        .replace('__SETTLE_SECONDS__', str(max(1, int(round(settle_seconds)))))
    )
    creationflags = getattr(subprocess, 'CREATE_NO_WINDOW', 0)

    def _run_ps() -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            ['powershell.exe', '-NoProfile', '-NonInteractive', '-ExecutionPolicy', 'Bypass', '-Command', script],
            capture_output=True,
            text=True,
            timeout=max(25, int(off_seconds + settle_seconds + 20)),
            creationflags=creationflags,
        )

    try:
        result = await asyncio.wait_for(
            asyncio.to_thread(_run_ps),
            timeout=max(30.0, off_seconds + settle_seconds + 25.0),
        )
        stdout = (result.stdout or '').strip()
        stderr = (result.stderr or '').strip()
        if result.returncode == 0 and 'OK:' in stdout:
            return True, f'Windows 蓝牙适配器软重启成功（{stdout}）'
        return False, f'Windows 蓝牙软重启失败: {stderr or stdout or f"exit={result.returncode}"}'
    except Exception as exc:
        return False, f'Windows 蓝牙软重启异常: {exc}'


class BleGateway:
    """All WinRT objects stay on the application's asyncio event loop.

    An explicit scan supplies BLEDevice objects, avoiding implicit scans when
    opening a second device. No sensor configuration writes or pairing occur.
    """
    def __init__(self, timeout: int = 40, *, scanner_factory=None, client_factory=None):
        self.timeout = timeout
        self._scanner_factory = scanner_factory
        self._client_factory = client_factory
        self.events = Queue()
        self._started = False
        self._busy = False
        self._tasks = set()
        self._clients = {}
        self._devices = {}
        self._seen = {}
        self._last_ad_event = {}
        self._handles = {}
        self._sequence = 0
        self._last_scan = float('-inf')
        self._scanner = None
        self.history = deque(maxlen=50)
        self.gatt = {}
        self.notifications = {}
        self.scanning = False
        self.last_scan_error = None
        self._intentional = set()
        self._connecting = {}
        self._pending_disconnects = {}
        self._retired_clients = deque()
        self._rediscover_after = {}
        self._service_profiles = {}
        self._subscribed = set()
        self._cleanup_retry = {}
        self._consecutive_unreachable = {}
        self._consecutive_scan_errors = 0
        self._scan_interval = 10.0
        self._scan_saw_unconnected = False

    @property
    def consecutive_unreachable(self):
        return dict(self._consecutive_unreachable)

    @property
    def consecutive_scan_errors(self):
        return self._consecutive_scan_errors

    @property
    def name(self):
        return 'Windows 电脑蓝牙直连'

    @property
    def online(self):
        return self._started

    @property
    def busy(self):
        return self._busy or bool(self._pending_disconnects) or bool(self._retired_clients)

    @property
    def active_links(self):
        return dict(self._handles)

    def _record(self, kind, message):
        logger.info('BLE %s %s', kind, message)
        self.history.append({'kind': kind, 'message': message})

    def start(self):
        if self._scanner_factory is None or self._client_factory is None:
            from bleak import BleakClient, BleakScanner
            self._scanner_factory = self._scanner_factory or BleakScanner
            self._client_factory = self._client_factory or BleakClient
        self._started = True
        self.scan()

    def stop(self):
        self._started = False
        self._pending_disconnects.clear()
        for task in tuple(self._tasks):
            task.cancel()

    async def aclose(self):
        self.stop()
        await asyncio.gather(*tuple(self._tasks), return_exceptions=True)
        for mac, client in tuple(self._clients.items()):
            try:
                await self._release_client(mac, client)
            except Exception:
                logger.exception('BLE shutdown disconnect failed')
        while self._retired_clients:
            mac, client = self._retired_clients.popleft()
            try:
                await self._release_client(mac, client)
            except Exception:
                logger.exception('BLE retired client cleanup failed')
        self._clients.clear()
        self._handles.clear()
        self._connecting.clear()
        for mac, (client, _) in tuple(self._cleanup_retry.items()):
            try:
                await self._release_client(mac, client)
            except Exception:
                logger.exception('BLE deferred shutdown cleanup failed')
        self._cleanup_retry.clear()
        self._subscribed.clear()

    def _launch(self, coroutine):
        self._busy = True
        task = asyncio.create_task(self._run(coroutine))
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)
        task.add_done_callback(lambda _: coroutine.close())

    async def _run(self, coroutine):
        try:
            await coroutine
        except Exception:
            logger.exception('BLE operation failed')
        finally:
            self._busy = False
            self._drain_disconnects()

    def _drain_disconnects(self):
        if self._started and not self._busy and self._retired_clients:
            self._launch(self._cleanup_retired())
            return
        if self._started and not self._busy and self._pending_disconnects:
            mac = next(iter(self._pending_disconnects))
            handle = self._pending_disconnects.pop(mac)
            self._launch(self._disconnect(mac, expected_handle=handle))

    async def _cleanup_retired(self):
        mac, client = self._retired_clients[0]
        try:
            await self._release_client(mac, client)
        except asyncio.CancelledError:
            # aclose will retry this native release after task cancellation.
            raise
        except Exception:
            logger.exception('BLE retired client cleanup failed')
            self._defer_cleanup(mac, client)
        else:
            self._require_rediscovery(mac)
        self._retired_clients.popleft()

    def _defer_cleanup(self, mac, client):
        # Retain native ownership but let healthy peers continue collecting.
        self._cleanup_retry[mac] = (client, time.monotonic() + 30)
        self._record('cleanup_deferred', f'{mac}; retry native release in 30s')

    def _retry_cleanup(self):
        if not self._started or self.busy:
            return
        for mac, (client, due) in tuple(self._cleanup_retry.items()):
            if time.monotonic() >= due:
                del self._cleanup_retry[mac]
                self._retired_clients.append((mac, client))
                self._drain_disconnects()
                break

    def _detection(self, device, advertisement):
        if not self._started:
            return
        try:
            mac = normalize_mac(device.address)
        except ValueError:
            return
        now = time.monotonic()
        old = self._last_ad_event.get(mac)
        if mac not in self._clients:
            self._scan_saw_unconnected = True
        self._devices[mac] = device
        self._seen[mac] = now
        if len(self._devices) > 256:
            victim = min(self._seen, key=self._seen.get)
            self._devices.pop(victim, None)
            self._seen.pop(victim, None)
            self._last_ad_event.pop(victim, None)
        if old is None or now - old >= 0.5:
            self._last_ad_event[mac] = now
            self.events.put(GatewayEvent('scan', mac, rssi=advertisement.rssi,
                                         message=advertisement.local_name or device.name))

    def discovered(self, mac):
        max_age = 15 if self._consecutive_unreachable.get(mac, 0) >= 2 else 60
        return (mac not in self._cleanup_retry
                and mac in self._devices and time.monotonic() - self._seen[mac] <= max_age
                and self._seen[mac] >= self._rediscover_after.get(mac, float('-inf')))

    def _require_rediscovery(self, mac, settle=5.0):
        # A Windows session close is not proof that the radio/peripheral has
        # finished releasing it. Require a new advertisement after settling.
        self._devices.pop(mac, None)
        self._seen.pop(mac, None)
        self._last_ad_event.pop(mac, None)
        self._rediscover_after[mac] = time.monotonic() + settle
        self._scan_interval = 10.0
        if len(self._rediscover_after) > 256:
            self._rediscover_after.pop(next(iter(self._rediscover_after)))

    async def _release_client(self, mac, client):
        if client.is_connected and client in self._subscribed:
            try:
                await asyncio.wait_for(client.stop_notify(NOTIFY_UUID), 3)
            except Exception as exc:
                self._record('unsubscribe_failed', f'{mac}: {type(exc).__name__}: {exc}')
        # Bleak disconnect closes the native GATT services, even for a client
        # whose remote link is already lost. Do not only discard the Python map.
        await asyncio.wait_for(client.disconnect(), 10)
        self._subscribed.discard(client)
        # Force prompt CPython release of WinRT COM wrappers so Windows
        # drops the underlying HCI link cleanly instead of leaving zombies.
        gc.collect()

    def scan(self):
        interval = 10.0 if not self._clients else self._scan_interval
        if self._started and not self.busy and time.monotonic() - self._last_scan >= interval:
            self._last_scan = time.monotonic()
            self._launch(self._scan())

    async def _scan(self):
        scanner = None
        self._scan_saw_unconnected = False
        try:
            scanner = self._scanner_factory(detection_callback=self._detection)
            self._scanner = scanner
            await asyncio.wait_for(scanner.start(), 10)
            self.last_scan_error = None
            self._consecutive_scan_errors = 0
            self.scanning = True
            await asyncio.sleep(5)
            if self._clients and not self._scan_saw_unconnected:
                self._scan_interval = min(self._scan_interval * 1.5, 30.0)
            else:
                self._scan_interval = 10.0
        except Exception as exc:
            self.last_scan_error = str(exc)
            self._consecutive_scan_errors += 1
            self._record('scan_failed', str(exc))
            if self._started:
                self.events.put(GatewayEvent('warning', message=f'BLE_SCAN_FAILED: {exc}; 请检查电脑蓝牙是否开启'))
        finally:
            try:
                if scanner is not None:
                    await asyncio.wait_for(scanner.stop(), 10)
            except Exception as exc:
                self._record('scan_stop_failed', str(exc))
            self.scanning = False
            self._scanner = None

    def connect(self, mac):
        mac = normalize_mac(mac)
        if not self._started or self.busy:
            return
        if mac in self._clients:
            return
        if not self.discovered(mac):
            self.events.put(GatewayEvent('error', mac, message='BLE_NOT_DISCOVERED: 60 秒内未扫描到设备'))
            return
        self._sequence += 1
        self._launch(self._connect(mac, self._sequence))

    async def _connect(self, mac, handle):
        self._connecting[mac] = handle
        client = None
        ready = False
        stage = 'connect_and_services'
        started_at = time.monotonic()
        profile = self._service_profiles.get(mac, TARGETED_UNCACHED)
        def disconnected(_client):
            if ready and self._started and (mac, handle) not in self._intentional and self._clients.get(mac) is _client:
                self._clients.pop(mac, None)
                self._handles.pop(mac, None)
                self._require_rediscovery(mac)
                self._retired_clients.append((mac, _client))
                self._drain_disconnects()
                self.events.put(GatewayEvent('disconnected', mac, handle=handle,
                                             message='BLE_LINK_LOST: Windows 蓝牙连接断开'))
        def notification(_sender, data):
            if (self._started and (mac, handle) not in self._intentional
                    and self._clients.get(mac) is client and self._handles.get(mac) == handle):
                stats = self.notifications.setdefault(mac, {'count': 0, 'lengths': {}, 'last_hex': ''})
                stats['count'] += 1
                length = str(len(data))
                stats['lengths'][length] = stats['lengths'].get(length, 0) + 1
                stats['last_hex'] = bytes(data[:64]).hex()
                self.events.put(GatewayEvent('notify', mac, handle=handle, payload=bytes(data)))
        try:
            self._record('connect_attempt', f'{mac} handle={handle} profile={profile} timeout={self.timeout}s')
            client = self._client_factory(self._devices[mac], pair=False, timeout=self.timeout,
                                          services=None if profile == FULL_UNCACHED else [SERVICE_UUID],
                                          winrt={'use_cached_services': profile == TARGETED_CACHED},
                                          disconnected_callback=disconnected)
            await asyncio.wait_for(client.connect(), self.timeout)
            stage = 'service_and_characteristic_check'
            services = list(client.services)
            summary = [{'uuid': s.uuid, 'characteristics': [c.uuid for c in s.characteristics]} for s in services]
            self.gatt[mac] = summary
            if len(self.gatt) > 50:
                self.gatt.pop(next(iter(self.gatt)))
            if mac not in self.notifications and len(self.notifications) >= 50:
                self.notifications.pop(next(iter(self.notifications)))
            self._record('gatt', f'{mac} {summary}')
            service = client.services.get_service(SERVICE_UUID)
            characteristic = next((c for c in service.characteristics if c.uuid.lower() == NOTIFY_UUID), None) if service else None
            if characteristic is None or 'notify' not in characteristic.properties:
                # A UUID-filtered WinRT query can return an empty collection
                # after reconnect. Recreate the session and enumerate all
                # services on the next fresh-advertisement attempt.
                raise RuntimeError('BLE_SERVICE_MISMATCH: 未获得 FFE5/FFE4 notify 服务；释放连接并重新扫描后重试')
            self._clients[mac] = client
            self._handles[mac] = handle
            stage = 'subscribe_notify'
            await asyncio.wait_for(client.start_notify(characteristic, notification), 10)
            self._subscribed.add(client)
            if not client.is_connected or not self._started:
                raise RuntimeError('BLE_LINK_LOST during notification subscription')
            if profile == TARGETED_CACHED:
                self._service_profiles[mac] = FULL_UNCACHED
            self._consecutive_unreachable.pop(mac, None)
            ready = True
            self.events.put(GatewayEvent('connected', mac, handle=handle,
                                         mtu=client.mtu_size, service_count=len(services)))
            self._record('connected', f'{mac} profile={profile} elapsed={time.monotonic()-started_at:.2f}s')
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            detail = str(exc) or f'operation exceeded {self.timeout if stage == "connect_and_services" else 10}s'
            # Bleak 3.0.2 reports WinRT's UNREACHABLE status as BleakError text.
            # Retry on a new session and keep recovery local to this sensor.
            unreachable = (stage == 'connect_and_services' and isinstance(exc, BleakError)
                           and detail == 'Could not get GATT services: Unreachable')
            if unreachable:
                self._consecutive_unreachable[mac] = self._consecutive_unreachable.get(mac, 0) + 1
            next_profile = profile
            if profile == TARGETED_CACHED or detail.startswith('BLE_SERVICE_MISMATCH:'):
                next_profile = FULL_UNCACHED
            elif unreachable:
                next_profile = TARGETED_CACHED if profile == FULL_UNCACHED else FULL_UNCACHED
            if next_profile != profile:
                self._service_profiles[mac] = next_profile
                self._record('service_recovery', f'{mac} profile={profile}; next attempt={next_profile}')
            self._record('connect_failed', f'{mac} stage={stage} profile={profile} elapsed={time.monotonic()-started_at:.2f}s: {type(exc).__name__}: {detail}')
            if self._started:
                next_attempt = f'; next_profile={next_profile}' if next_profile != profile else ''
                self.events.put(GatewayEvent('error', mac, handle=handle, message=f'BLE_CONNECT_FAILED stage={stage} profile={profile}: {type(exc).__name__}: {detail}{next_attempt}'))
        finally:
            self._connecting.pop(mac, None)
            if not ready and client is not None:
                if self._clients.get(mac) is client:
                    self._clients.pop(mac, None)
                    self._handles.pop(mac, None)
                try:
                    await self._release_client(mac, client)
                except Exception:
                    logger.exception('BLE failed connection cleanup')
                    self._defer_cleanup(mac, client)
                finally:
                    self._require_rediscovery(mac, settle=10.0)

    def disconnect(self, mac):
        if self._started:
            mac = normalize_mac(mac)
            # Pause/delete can arrive while another device is connecting or
            # while scanning. Preserve the operation and the target session.
            handle = self._handles.get(mac, self._connecting.get(mac))
            self._pending_disconnects.setdefault(mac, handle)
            self._drain_disconnects()

    async def _disconnect(self, mac, expected_handle=None):
        client = self._clients.get(mac)
        handle = self._handles.get(mac)
        if expected_handle is not None and handle != expected_handle:
            # A link-loss event already released this generation. Never let
            # the old request tear down a later connection to the same MAC.
            self._record('stale_disconnect', f'{mac} expected={expected_handle} current={handle}')
            return
        self._intentional.add((mac, handle))
        try:
            if client is not None:
                await self._release_client(mac, client)
        except Exception as exc:
            # Keep ownership and report the operation failure; never pretend
            # a still-live link has been released.
            if client is not None and client.is_connected:
                self._record('disconnect_failed', f'{mac}: {exc}')
                self.events.put(GatewayEvent('info', mac, handle=handle, message=f'BLE_DISCONNECT_FAILED: {exc}'))
                self.events.put(GatewayEvent('connected', mac, handle=handle))
                return
            if client is not None:
                self._defer_cleanup(mac, client)
        finally:
            self._intentional.discard((mac, handle))
        if self._clients.get(mac) is client:
            self._clients.pop(mac, None)
            self._handles.pop(mac, None)
        if client is not None:
            self._require_rediscovery(mac)
            self._record('released', f'{mac} handle={handle}; waiting for fresh advertisement')
        if self._started:
            self.events.put(GatewayEvent('disconnected', mac, handle=handle))

    def report_data(self, mac):
        pass

    def report_no_data(self, mac):
        self._record('no_data', mac)

    def poll(self, limit=500):
        self._retry_cleanup()
        result = []
        for _ in range(limit):
            try:
                result.append(self.events.get_nowait())
            except Empty:
                break
        return result

    def diagnostics(self):
        return {'online': self.online, 'busy': self.busy, 'scanning': self.scanning,
                'pending_disconnects': list(self._pending_disconnects),
                'pending_native_cleanup': len(self._retired_clients),
                'deferred_native_cleanup': list(self._cleanup_retry),
                'full_service_discovery': sorted(mac for mac, profile in self._service_profiles.items()
                                                 if profile == FULL_UNCACHED),
                'service_profiles': dict(self._service_profiles),
                'consecutive_unreachable': dict(self._consecutive_unreachable),
                'consecutive_scan_errors': self._consecutive_scan_errors,
                'scan_interval_seconds': round(self._scan_interval, 1),
                'rediscovery_wait_seconds': {m: round(max(0, due-time.monotonic()), 1)
                                            for m, due in self._rediscover_after.items()},
                'ble_scan_error': self.last_scan_error,
                'active_connections': len(self._clients), 'event_history': list(self.history),
                'gatt_services': self.gatt, 'notification_stats': self.notifications, 'discovered_devices': [
                    {'mac': m, 'name': d.name, 'seconds_ago': round(time.monotonic()-self._seen[m], 1)}
                    for m, d in self._devices.items()]}

"""Tests for v0.7.0 PLC read-only sync, 5s window aggregation, and BLE adapter recovery."""
from __future__ import annotations

import asyncio
import io
import json
import zipfile
from types import SimpleNamespace

import pytest
from bleak.exc import BleakError
from fastapi.testclient import TestClient

from app import main
from app.ble_gateway import BleGateway
from app.config import Settings
from app.database import Database
from app.diagnostics import diagnostic_archive
from app.plc_sync import PlcSyncService
from app.protocol import SensorSample
from app.scheduler import DeviceRuntime, Scheduler, aggregate_samples
from test_ble_gateway import Client, DEVICE, MAC, gateway
from test_field_v0614 import finish
from test_scan_phases import MACS


class FakeCursor:
    def __init__(self, values: dict[str, tuple[object, ...]]):
        self.values = values
        self.queries: list[tuple[str, tuple[object, ...]]] = []
        self._last = None

    def execute(self, sql: str, params=()):
        self.queries.append((sql, tuple(params)))
        tag = params[0] if params else ""
        self._last = self.values.get(tag)

    def fetchone(self):
        return self._last


class FakeOdbcConnection:
    def __init__(self, values: dict[str, tuple[object, ...]], log: list[dict]):
        self.values = values
        self.log = log
        self.timeout = 0
        self.cursor_obj = FakeCursor(values)

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.log.append({"timeout": self.timeout, "queries": list(self.cursor_obj.queries)})
        return False

    def cursor(self):
        return self.cursor_obj


def test_database_plc_tables_migration_cache_and_run_rotation(tmp_path):
    path = tmp_path / "monitor.db"
    db = Database(path)

    # Idempotency check when migrations table is cleared (mirrors old upgrade tests).
    with db.connect() as conn:
        conn.execute("DELETE FROM migrations WHERE name='v0.7.0-add-run-id'")
    db = Database(path)

    mappings = db.upsert_part_mappings([
        {"press_id": "101", "part_number": "PN-A01", "mold_name": "上模A"},
        {"press_id": "102", "part_number": "PN-B02"},
    ])
    assert len(mappings) == 2
    assert db.resolve_part_number("101") == "PN-A01"
    assert db.resolve_part_number("999") is None

    # Upsert updates existing press_id.
    db.upsert_part_mappings([{"press_id": "101", "part_number": "PN-A01-REV2", "mold_name": "改模"}])
    assert db.resolve_part_number("101") == "PN-A01-REV2"

    run1 = db.open_or_rotate_run("101", "PN-A01-REV2", "RUNNING")
    run2 = db.open_or_rotate_run("102", "PN-B02", "STOPPED")
    assert run2 > run1
    runs = {row["id"]: row for row in db.list_production_runs()}
    assert runs[run1]["end_time"] is not None
    assert runs[run2]["end_time"] is None
    assert runs[run2]["part_number"] == "PN-B02"

    # save_sample uses _device_id_cache and writes run_id.
    device = db.get_device_by_mac("E8C5C0B8917E")
    db.save_sample(
        SensorSample(mac=device["mac"], timestamp="2026-12-08T01:00:00+00:00", temperature=26.5),
        run_id=run2,
    )
    assert device["mac"] in db._device_id_cache
    history = db.history(device["id"])
    assert history[-1]["run_id"] == run2

    # MAC update clears device_id cache so stale MAC is not used.
    db.update_device(device["id"], {"mac": "AA:BB:CC:DD:EE:11"})
    assert device["mac"] not in db._device_id_cache


def test_plc_sync_nolock_timeouts_rotation_and_offline_isolation(tmp_path):
    db = Database(tmp_path / "monitor.db")
    db.upsert_part_mappings([{"press_id": "42", "part_number": "PART-42"}])
    settings = Settings(
        plc_enabled=False,
        plc_conn_str="DRIVER={ODBC Driver 17 for SQL Server};SERVER=192.168.3.12;DATABASE=press;UID=ro;PWD=secret",
        plc_id_tag="TAG_ID",
        plc_state_tag="TAG_STATE",
    )

    state = {"TAG_ID": ("42",), "TAG_STATE": ("AUTO",)}
    connect_calls: list[dict] = []
    conn_log: list[dict] = []

    def fake_connect(conn_str, timeout=0):
        connect_calls.append({"conn_str": conn_str, "timeout": timeout})
        if state.get("fail"):
            raise RuntimeError("SQL Server timeout")
        return FakeOdbcConnection(state, conn_log)

    service = PlcSyncService(db, settings, connector=fake_connect)
    # Disabled: does not connect.
    assert service.poll_once() is False
    assert connect_calls == []
    assert service.status_dict()["enabled"] is False

    # Enabled: reads NOLOCK with timeout=3 / conn.timeout=2.
    settings.plc_enabled = True
    assert service.poll_once() is True
    assert connect_calls[-1]["timeout"] == 3
    assert conn_log[-1]["timeout"] == 2
    assert all("WITH (NOLOCK)" in sql for sql, _ in conn_log[-1]["queries"])
    status = service.status_dict()
    assert status["plc_online"] is True
    assert status["press_id"] == "42"
    assert status["part_number"] == "PART-42"
    assert status["press_state"] == "AUTO"
    first_run = status["run_id"]
    assert first_run is not None

    # Unchanged values keep same run_id.
    assert service.poll_once() is False
    assert service.current_run_id == first_run

    # Unmapped press ID falls back to "ID:<id>" and rotates run.
    state["TAG_ID"] = ("77",)
    state["TAG_STATE"] = ("MANUAL",)
    assert service.poll_once() is True
    assert service.part_number == "ID:77"
    assert service.current_run_id != first_run

    # Mapping added later refreshes live part number.
    db.upsert_part_mappings([{"press_id": "77", "part_number": "PART-77"}])
    assert service.refresh_mapping() is True
    assert service.part_number == "PART-77"

    # SQL Server outage never raises, only marks plc_online=False.
    state["fail"] = True
    assert service.poll_once() is True
    assert service.plc_online is False
    assert service.status_dict()["plc_online"] is False


def test_five_second_window_aggregation_preserves_stamping_peaks_and_run_id(tmp_path):
    db = Database(tmp_path / "monitor.db")
    settings = Settings(persist_interval_seconds=5, web_refresh_hz=10)
    published: list[dict] = []

    async def publish(msg):
        published.append(msg)

    plc = PlcSyncService(db, settings)
    plc.current_run_id = db.open_or_rotate_run("10", "PN-10", "RUN")
    scheduler = Scheduler(db, settings, publish, plc_sync=plc)
    scheduler._sync_devices()
    mac = "E8C5C0B8917E"

    async def feed():
        # First sample persists immediately at t=100.
        await scheduler._accept_sample(
            SensorSample(
                mac=mac, timestamp="2026-12-08T01:00:00+00:00",
                temperature=20.0, velocity_x=1.0, displacement_x=-2.0, frequency_x=10.0, source="ble",
            ),
            received_at=100.0,
        )
        # Next samples inside 5-second window include a sharp stamping spike.
        await scheduler._accept_sample(
            SensorSample(
                mac=mac, timestamp="2026-12-08T01:00:01+00:00",
                temperature=22.0, velocity_x=2.0, displacement_x=-45.0, frequency_x=12.0, source="ble",
            ),
            received_at=101.0,
        )
        await scheduler._accept_sample(
            SensorSample(
                mac=mac, timestamp="2026-12-08T01:00:02+00:00",
                temperature=26.0, velocity_x=88.5, displacement_x=10.0, frequency_x=64.0, source="ble",
            ),
            received_at=102.0,
        )
        await scheduler._accept_sample(
            SensorSample(
                mac=mac, timestamp="2026-12-08T01:00:05+00:00",
                temperature=24.0, velocity_x=1.5, displacement_x=3.0, frequency_x=11.0, source="ble",
            ),
            received_at=105.0,
        )

    asyncio.run(feed())
    device = db.get_device_by_mac(mac)
    rows = db.history(device["id"])
    assert len(rows) == 2
    assert rows[1]["run_id"] == plc.current_run_id
    # Mean of (22, 26, 24) = 24.0; peaks: velocity_x=88.5, |displacement_x|=45.0, frequency_x=64.0.
    assert rows[1]["temperature"] == 24.0
    assert rows[1]["velocity_x"] == 88.5
    assert rows[1]["displacement_x"] == 45.0
    assert rows[1]["frequency_x"] == 64.0
    # High-frequency WebSocket pushes still fired for all samples.
    assert len(published) == 4


def test_api_dashboard_production_part_mappings_and_redacted_diagnostics(tmp_path, monkeypatch):
    db = Database(tmp_path / "monitor.db")
    settings = Settings(
        plc_enabled=False,
        plc_conn_str="DRIVER={ODBC Driver 17};SERVER=192.168.3.12;UID=ro;PWD=SuperSecret123;",
    )

    async def publish(_):
        pass

    reset_calls = []

    async def fake_reset():
        reset_calls.append(True)
        return True, "mock radio reset ok"

    plc = PlcSyncService(db, settings)
    plc.press_id = "88"
    plc.part_number = "ID:88"
    plc.plc_online = True
    scheduler = Scheduler(db, settings, publish, plc_sync=plc, radio_resetter=fake_reset)
    scheduler._sync_devices()
    monkeypatch.setattr(main, "database", db)
    monkeypatch.setattr(main, "settings", settings)
    monkeypatch.setattr(main, "plc_sync", plc)
    monkeypatch.setattr(main, "scheduler", scheduler)

    client = TestClient(main.app)
    dash = client.get("/api/dashboard").json()
    assert dash["production"]["press_id"] == "88"
    assert dash["production"]["part_number"] == "ID:88"

    post_resp = client.post(
        "/api/part-mappings",
        json={"items": [{"press_id": "88", "part_number": "PN-8800", "mold_name": "88号模"}]},
    )
    assert post_resp.status_code == 200
    assert post_resp.json()["items"][0]["part_number"] == "PN-8800"
    assert plc.part_number == "PN-8800"

    get_resp = client.get("/api/part-mappings")
    assert get_resp.status_code == 200
    assert get_resp.json()["items"][0]["press_id"] == "88"

    reset_resp = client.post("/api/gateway/reset-bluetooth")
    assert reset_resp.status_code == 200
    assert reset_resp.json()["reset"]["succeeded"] is True
    assert len(reset_calls) == 1

    # Diagnostics archive must redact SQL Server password.
    archive_bytes = diagnostic_archive(scheduler.snapshot(), settings.public_dict(), tmp_path)
    with zipfile.ZipFile(io.BytesIO(archive_bytes)) as archive:
        payload = json.loads(archive.read("diagnostics.json").decode("utf-8"))
    assert "SuperSecret123" not in payload["settings"]["plc_conn_str"]
    assert "PWD=***" in payload["settings"]["plc_conn_str"]


def test_ble_unreachable_tracks_freshness_and_triggers_auto_radio_reset(tmp_path, monkeypatch):
    clock = [1000.0]
    monkeypatch.setattr("app.ble_gateway.time.monotonic", lambda: clock[0])
    monkeypatch.setattr("app.scheduler.time.monotonic", lambda: clock[0])

    class AlwaysUnreachable(Client):
        async def connect(self):
            raise BleakError("Could not get GATT services: Unreachable")

    async def run():
        g = gateway(AlwaysUnreachable)
        # Trigger 2 consecutive Unreachable failures -> requires <= 15s fresh ad.
        for _ in range(2):
            g.connect(MAC)
            await finish(g)
            clock[0] += 11
            g._detection(DEVICE, SimpleNamespace(rssi=-60, local_name=DEVICE.name))
        assert g.consecutive_unreachable[MAC] == 2
        assert g.discovered(MAC) is True
        clock[0] += 16
        assert g.discovered(MAC) is False

        # Scheduler auto-resets Windows Bluetooth radio once failure threshold is hit.
        db = Database(tmp_path / "monitor.db")
        settings = Settings(
            gateway_driver="ble",
            ble_auto_reset_enabled=True,
            ble_reset_failure_threshold=3,
            ble_reset_cooldown_seconds=600,
        )
        resets = []

        async def fake_radio_reset():
            resets.append(clock[0])
            return True, "WinRT 蓝牙适配器软重启成功"

        async def publish(_):
            pass

        scheduler = Scheduler(db, settings, publish, radio_resetter=fake_radio_reset)
        scheduler.states = {MAC: DeviceRuntime(MAC, status="retrying")}
        scheduler.gateway = SimpleNamespace(
            busy=False,
            consecutive_unreachable={MAC: 2},
            consecutive_scan_errors=0,
            stop=lambda: None,
            diagnostics=lambda: {"online": True, "busy": False},
            name="Windows 电脑蓝牙直连",
        )
        monkeypatch.setattr(scheduler, "_make_gateway", lambda: SimpleNamespace(
            busy=False,
            consecutive_unreachable={},
            consecutive_scan_errors=0,
            start=lambda: None,
            stop=lambda: None,
            diagnostics=lambda: {"online": True, "busy": False},
            name="Windows 电脑蓝牙直连",
        ))

        # Below threshold (2 < 3): no reset.
        assert await scheduler._maybe_auto_reset_bluetooth() is False
        assert resets == []

        # At threshold (3 >= 3): triggers reset.
        scheduler.gateway.consecutive_unreachable[MAC] = 3
        assert await scheduler._maybe_auto_reset_bluetooth() is True
        assert len(resets) == 1
        assert scheduler.snapshot()["gateway"]["ble_radio_resets"] == 1
        assert scheduler.states[MAC].status == "queued"

        # Within cooldown: does not reset again.
        scheduler.gateway.consecutive_unreachable[MAC] = 5
        clock[0] += 120
        assert await scheduler._maybe_auto_reset_bluetooth() is False
        assert len(resets) == 1

        # After cooldown expires: allowed to reset again.
        clock[0] += 500
        assert await scheduler._maybe_auto_reset_bluetooth() is True
        assert len(resets) == 2

        await g.aclose()

    asyncio.run(run())


def test_aggregate_samples_single_and_nullable_values():
    s = SensorSample(
        mac="E8C5C0B8917E",
        timestamp="2026-12-08T01:00:00+00:00",
        temperature=25.5,
        velocity_x=0.0,
        displacement_x=-12.0,
        frequency_x=15.0,
        battery=None,
        source="ble",
    )
    out = aggregate_samples([s])
    assert out.temperature == 25.5
    assert out.displacement_x == 12.0
    assert out.battery is None


def test_default_plc_conn_str_and_part_mapping_crud_csv_import_export(tmp_path, monkeypatch):
    from app.config import DEFAULT_PLC_CONN_STR

    assert (
        DEFAULT_PLC_CONN_STR
        == "DRIVER={ODBC Driver 17 for SQL Server};SERVER=192.168.3.12;DATABASE=press;Trusted_Connection=yes;"
    )
    # Older settings.json with empty plc_conn_str falls back to editable default.
    settings_path = tmp_path / "settings.json"
    settings_path.write_text(json.dumps({"plc_conn_str": ""}), encoding="utf-8")
    loaded = Settings.load(settings_path)
    assert loaded.plc_conn_str == DEFAULT_PLC_CONN_STR

    db = Database(tmp_path / "monitor.db")
    settings = Settings()

    async def publish(_):
        pass

    plc = PlcSyncService(db, settings)
    plc.press_id = "201"
    plc.part_number = "ID:201"
    plc.plc_online = True
    scheduler = Scheduler(db, settings, publish, plc_sync=plc)
    scheduler._sync_devices()
    monkeypatch.setattr(main, "database", db)
    monkeypatch.setattr(main, "settings", settings)
    monkeypatch.setattr(main, "plc_sync", plc)
    monkeypatch.setattr(main, "scheduler", scheduler)

    client = TestClient(main.app)

    # Import GBK CSV with Chinese headers (typical Windows Excel export).
    gbk_csv = "压机ID,零件号,模具名称\r\n201,LJ-201,前盖模\r\n202,LJ-202,后盖模\r\n,无效行,\r\n".encode("gb18030")
    imp = client.post("/api/part-mappings/import", content=gbk_csv, headers={"Content-Type": "text/csv"})
    assert imp.status_code == 200
    body = imp.json()
    assert body["imported"] == 2
    assert body["skipped"] == 1
    assert plc.part_number == "LJ-201"

    # Export CSV contains UTF-8 BOM and imported items.
    exp = client.get("/api/part-mappings/export")
    assert exp.status_code == 200
    exp_text = exp.content.decode("utf-8-sig")
    assert "press_id,part_number,mold_name" in exp_text
    assert "201,LJ-201,前盖模" in exp_text

    # Template export provides sample rows.
    tpl = client.get("/api/part-mappings/export?template=1")
    assert tpl.status_code == 200
    assert "LJ-2026-001" in tpl.content.decode("utf-8-sig")

    # Delete active press_id mapping falls back immediately to ID:201.
    del_resp = client.delete("/api/part-mappings/201")
    assert del_resp.status_code == 200
    assert len(del_resp.json()["items"]) == 1
    assert plc.part_number == "ID:201"
    assert client.delete("/api/part-mappings/nonexistent").status_code == 404

    # GET /api/part-mappings disables browser caching.
    get_resp = client.get("/api/part-mappings")
    assert get_resp.status_code == 200
    assert get_resp.headers.get("cache-control") == "no-store"


def test_part_mappings_persist_across_restart_and_recover_from_json_backup(tmp_path):
    db_path = tmp_path / "data" / "monitor.db"
    backup_path = tmp_path / "config" / "part_mappings.json"
    db = Database(db_path, mappings_path=backup_path)
    db.upsert_part_mappings([
        {"press_id": "101", "part_number": "PN-101"},
        {"press_id": "25", "part_number": "19D 821 105/106"},
        {"press_id": "98", "part_number": "19D 827 106H"},
    ])
    assert backup_path.is_file()
    # Natural numeric sorting by press_id.
    assert [item["press_id"] for item in db.list_part_mappings()] == ["25", "98", "101"]

    # Normal restart with a brand-new Database instance keeps all mappings.
    restarted = Database(db_path, mappings_path=backup_path)
    assert [item["press_id"] for item in restarted.list_part_mappings()] == ["25", "98", "101"]
    assert restarted.resolve_part_number("25") == "19D 821 105/106"

    # Even if monitor.db / WAL files are wiped or uncheckpointed, backup restores all mappings.
    for suffix in ("", "-wal", "-shm"):
        candidate = db_path.parent / f"{db_path.name}{suffix}"
        if candidate.exists():
            candidate.unlink()
    recovered = Database(db_path, mappings_path=backup_path)
    assert [item["press_id"] for item in recovered.list_part_mappings()] == ["25", "98", "101"]

    # Deleting mappings updates backup so deleted items are never resurrected on restart.
    assert recovered.delete_part_mapping("98") is True
    after_delete = Database(db_path, mappings_path=backup_path)
    assert [item["press_id"] for item in after_delete.list_part_mappings()] == ["25", "101"]
    assert after_delete.delete_part_mapping("25") is True
    assert after_delete.delete_part_mapping("101") is True
    assert Database(db_path, mappings_path=backup_path).list_part_mappings() == []



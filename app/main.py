from __future__ import annotations

import asyncio
import csv
import io
import logging
import sqlite3
import os
import sys
import tempfile
import threading
import webbrowser
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Literal

import uvicorn
from fastapi import FastAPI, HTTPException, Query, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse, JSONResponse, Response, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from .config import Settings, project_root, static_root
from .database import Database
from .plc_sync import PlcSyncService
from .scheduler import Scheduler
from .diagnostics import VERSION, configure_logging, diagnostic_archive
from .protocol import normalize_mac
from .serial_ports import available_ports


class DeviceCreate(BaseModel):
    mac: str
    name: str
    location: str = ""
    enabled: bool = True
    simulated: bool = False


class DeviceUpdate(BaseModel):
    mac: str | None = None
    name: str | None = None
    location: str | None = None
    enabled: bool | None = None
    thresholds: dict[str, float | None] | None = None


class SettingsUpdate(BaseModel):
    sensor_frame_bytes: Literal[28, 32] | None = None
    serial_connection_profile: Literal[-1, 0, 1, 2, 3, 4] | None = None
    gateway_driver: Literal["simulator", "serial", "ble"] | None = None
    serial_port: str | None = Field(None, min_length=3, max_length=20)
    baudrate: int | None = Field(None, ge=1200, le=921600)
    connect_timeout_seconds: int | None = Field(None, ge=5, le=60)
    max_connections: int | None = Field(None, ge=1, le=7)
    serial_concurrency_limit: int | None = Field(None, ge=1, le=7)
    dwell_seconds: int | None = Field(None, ge=60, le=300)
    reconnect_base_seconds: int | None = Field(None, ge=5, le=600)
    focus_lease_seconds: int | None = Field(None, ge=10, le=300)
    persist_interval_seconds: int | None = Field(None, ge=1, le=60)
    web_refresh_hz: int | None = Field(None, ge=1, le=10)
    plc_enabled: bool | None = None
    plc_conn_str: str | None = Field(None, max_length=1000)
    plc_id_tag: str | None = Field(None, max_length=200)
    plc_state_tag: str | None = Field(None, max_length=200)
    ble_auto_reset_enabled: bool | None = None
    ble_reset_failure_threshold: int | None = Field(None, ge=2, le=20)
    ble_reset_cooldown_seconds: int | None = Field(None, ge=60, le=3600)


class PartMappingItem(BaseModel):
    press_id: str = Field(..., min_length=1, max_length=100)
    part_number: str = Field(..., min_length=1, max_length=120)
    mold_name: str = Field("", max_length=200)


class PartMappingPayload(BaseModel):
    items: list[PartMappingItem] | None = None
    press_id: str | None = Field(None, min_length=1, max_length=100)
    part_number: str | None = Field(None, min_length=1, max_length=120)
    mold_name: str = Field("", max_length=200)


class SocketHub:
    def __init__(self) -> None:
        self.clients: set[WebSocket] = set()

    async def connect(self, socket: WebSocket) -> None:
        await socket.accept()
        self.clients.add(socket)

    def disconnect(self, socket: WebSocket) -> None:
        self.clients.discard(socket)

    async def publish(self, message: dict[str, Any]) -> None:
        stale: list[WebSocket] = []
        for socket in list(self.clients):
            try:
                await socket.send_json(message)
            except Exception:
                stale.append(socket)
        for socket in stale:
            self.disconnect(socket)


configure_logging()
settings = Settings.load()
database = Database()
hub = SocketHub()
plc_sync = PlcSyncService(database, settings)
scheduler = Scheduler(database, settings, hub.publish, plc_sync=plc_sync)


@asynccontextmanager
async def lifespan(_: FastAPI):
    await scheduler.start()
    yield
    await scheduler.stop()
    database.checkpoint()


def _temp_dir_warning() -> str | None:
    if not getattr(sys, "frozen", False):
        return None
    try:
        root = project_root().resolve()
        temp_dir = Path(tempfile.gettempdir()).resolve()
        if temp_dir in root.parents or root == temp_dir:
            return f"检测到程序运行在临时目录（{root}），关闭后配置和零件号映射可能丢失；请先将压缩包完整解压到固定文件夹后再运行"
    except OSError:
        return None
    return None


app = FastAPI(title="工业无线温振监测系统", version=VERSION, lifespan=lifespan)
app.mount("/static", StaticFiles(directory=static_root()), name="static")


@app.get("/")
def index():
    return FileResponse(static_root() / "index.html")


@app.get("/health")
def health():
    return {"ok": True, "version": VERSION, "gateway": scheduler.snapshot()["gateway"]}


@app.get("/api/diagnostics")
def diagnostics():
    return {
        "version": VERSION,
        "log_path": str(project_root() / "logs" / "monitor.log"),
        "database_path": str(database.path),
        "mappings_backup_path": str(database.mappings_path),
        "part_mappings_count": len(database.list_part_mappings()),
        "snapshot": scheduler.snapshot(),
    }


@app.get("/api/diagnostics/download")
def download_diagnostics():
    return Response(
        diagnostic_archive(scheduler.snapshot(), settings.public_dict()),
        media_type="application/zip",
        headers={"Content-Disposition": f'attachment; filename="WTVB-diagnostics-v{VERSION}.zip"'},
    )


@app.post("/api/gateway/reconnect")
async def reconnect_gateway():
    logging.getLogger(__name__).info("User requested gateway reconnect")
    await scheduler.restart_gateway()
    return {"ok": True, "gateway": scheduler.snapshot()["gateway"]}


@app.post("/api/gateway/reset-bluetooth")
async def reset_bluetooth_gateway():
    logging.getLogger(__name__).info("User requested Windows Bluetooth adapter soft reset")
    result = await scheduler.reset_bluetooth_adapter(reason="用户手动触发电脑蓝牙适配器软重启", automatic=False)
    return {"ok": True, "reset": result, "gateway": scheduler.snapshot()["gateway"]}


_CSV_ID_HEADERS = {"press_id", "id", "压机id", "压机编号", "模具id", "编号"}
_CSV_PART_HEADERS = {"part_number", "part", "part_no", "零件号", "件号", "产品编号"}
_CSV_MOLD_HEADERS = {"mold_name", "mold", "name", "remark", "模具名称", "模具名", "备注"}


def _parse_part_mappings_csv(raw: bytes) -> tuple[list[dict[str, str]], int]:
    if not raw or not raw.strip():
        raise ValueError("CSV 文件为空")
    text: str | None = None
    for encoding in ("utf-8-sig", "gb18030"):
        try:
            text = raw.decode(encoding)
            break
        except UnicodeDecodeError:
            continue
    if text is None:
        raise ValueError("无法识别 CSV 编码，请保存为 UTF-8 或 GBK 格式")

    rows = [row for row in csv.reader(io.StringIO(text)) if any(cell.strip() for cell in row)]
    if not rows:
        raise ValueError("CSV 中未找到有效数据行")

    id_idx, part_idx, mold_idx = 0, 1, 2
    first_norm = [cell.strip().lower().replace(" ", "") for cell in rows[0]]
    has_header = any(cell in _CSV_ID_HEADERS for cell in first_norm) or any(
        cell in _CSV_PART_HEADERS for cell in first_norm
    )
    if has_header:
        id_match = next((i for i, cell in enumerate(first_norm) if cell in _CSV_ID_HEADERS), None)
        part_match = next((i for i, cell in enumerate(first_norm) if cell in _CSV_PART_HEADERS), None)
        mold_match = next((i for i, cell in enumerate(first_norm) if cell in _CSV_MOLD_HEADERS), None)
        if id_match is None or part_match is None:
            raise ValueError("CSV 表头需包含 压机ID（press_id）与 零件号（part_number）列")
        id_idx, part_idx, mold_idx = id_match, part_match, mold_match
        data_rows = rows[1:]
    else:
        data_rows = rows

    parsed: list[dict[str, str]] = []
    skipped = 0
    for row in data_rows:
        press_id = row[id_idx].strip() if id_idx < len(row) else ""
        part_number = row[part_idx].strip() if part_idx < len(row) else ""
        mold_name = row[mold_idx].strip() if (mold_idx is not None and mold_idx < len(row)) else ""
        if not press_id or not part_number:
            skipped += 1
            continue
        parsed.append({"press_id": press_id, "part_number": part_number, "mold_name": mold_name})
    if not parsed:
        raise ValueError("未解析到有效映射，请确认每行至少包含压机 ID 与零件号")
    return parsed, skipped


@app.get("/api/part-mappings")
def list_part_mappings():
    return JSONResponse(
        {"items": database.list_part_mappings()},
        headers={"Cache-Control": "no-store"},
    )


@app.get("/api/part-mappings/export")
def export_part_mappings(template: bool = False):
    output = io.StringIO(newline="")
    writer = csv.writer(output)
    writer.writerow(["press_id", "part_number", "mold_name"])
    if template:
        writer.writerow(["101", "LJ-2026-001", "前盖模具A"])
        writer.writerow(["102", "LJ-2026-002", "后盖模具B"])
        filename = "WTVB-part-mappings-template.csv"
    else:
        for item in database.list_part_mappings():
            writer.writerow([item["press_id"], item["part_number"], item.get("mold_name", "")])
        filename = "WTVB-part-mappings.csv"
    return Response(
        ("\ufeff" + output.getvalue()).encode("utf-8"),
        media_type="text/csv; charset=utf-8",
        headers={"Content-Disposition": f'attachment; filename="{filename}"'},
    )


@app.post("/api/part-mappings/import")
async def import_part_mappings(request: Request):
    raw = await request.body()
    if len(raw) > 2 * 1024 * 1024:
        raise HTTPException(400, "CSV 文件过大（上限 2 MB）")
    try:
        parsed, skipped = _parse_part_mappings_csv(raw)
        items = database.upsert_part_mappings(parsed)
    except ValueError as exc:
        raise HTTPException(400, str(exc)) from exc
    if scheduler.plc_sync.refresh_mapping():
        await hub.publish({"type": "snapshot", "snapshot": scheduler.snapshot()})
    return {"ok": True, "imported": len(parsed), "skipped": skipped, "items": items}


@app.post("/api/part-mappings")
async def upsert_part_mappings(payload: PartMappingPayload):
    if payload.items is not None:
        raw_items = [item.model_dump() for item in payload.items]
    elif payload.press_id and payload.part_number:
        raw_items = [{"press_id": payload.press_id, "part_number": payload.part_number, "mold_name": payload.mold_name}]
    else:
        raise HTTPException(400, "请提供 items 列表或单个 press_id / part_number 映射")
    try:
        items = database.upsert_part_mappings(raw_items)
    except ValueError as exc:
        raise HTTPException(400, str(exc)) from exc
    if scheduler.plc_sync.refresh_mapping():
        await hub.publish({"type": "snapshot", "snapshot": scheduler.snapshot()})
    return {"ok": True, "items": items}


@app.delete("/api/part-mappings/{press_id:path}")
async def delete_part_mapping(press_id: str):
    if not database.delete_part_mapping(press_id):
        raise HTTPException(404, "未找到该压机 ID 的映射")
    if scheduler.plc_sync.refresh_mapping():
        await hub.publish({"type": "snapshot", "snapshot": scheduler.snapshot()})
    return {"ok": True, "items": database.list_part_mappings()}


@app.get("/api/serial/ports")
def serial_ports():
    return {"ports": available_ports()}


@app.get("/api/dashboard")
def dashboard():
    latest = database.latest_samples()
    snapshot = scheduler.snapshot()
    devices = []
    for device in database.list_devices():
        runtime = snapshot["devices"].get(device["mac"], {"status": "disabled", "is_focus": False})
        if not runtime.get("latest"):
            stored = latest.get(device["mac"])
            if stored and stored.get("source") == settings.gateway_driver:
                runtime["latest"] = stored
        devices.append({**device, "runtime": runtime})
    gateway = dict(snapshot["gateway"])
    temp_warning = _temp_dir_warning()
    if temp_warning:
        gateway["temp_dir_warning"] = temp_warning
    return {"settings": settings.public_dict(), "gateway": gateway,
            "production": snapshot["production"],
            "focus_mac": snapshot["focus_mac"], "queue_order": snapshot["queue_order"],
            "devices": devices}


@app.post("/api/devices")
def add_device(payload: DeviceCreate):
    try:
        return database.add_device(payload.model_dump())
    except (ValueError, Exception) as exc:
        if "UNIQUE constraint" in str(exc):
            raise HTTPException(409, "该MAC地址已经存在") from exc
        raise HTTPException(400, str(exc)) from exc


@app.patch("/api/devices/{device_id}")
async def update_device(device_id: int, payload: DeviceUpdate):
    device = database.get_device(device_id)
    if not device:
        raise HTTPException(404, "设备不存在")
    values = payload.model_dump(exclude_none=True)
    try:
        if "mac" in values:
            values["mac"] = normalize_mac(values["mac"])
    except ValueError as exc:
        raise HTTPException(400, "MAC 地址格式无效，请输入 12 位十六进制地址") from exc
    changing_mac = "mac" in values and values["mac"] != device["mac"]
    state = scheduler.states.get(device["mac"])
    if changing_mac and state and state.status in {"connected", "connecting", "disconnecting"}:
        if scheduler.gateway.online and not getattr(scheduler.gateway, "_faulted", False):
            raise HTTPException(409, "设备正在连接或采集，请先停用设备，等待连接结束后再修改 MAC")
    try:
        result = database.update_device(device_id, values)
    except sqlite3.IntegrityError as exc:
        raise HTTPException(409, "该 MAC 地址已被其他设备使用") from exc
    if changing_mac:
        await scheduler.remove_device(device["mac"])
        scheduler._sync_devices()
        logging.getLogger(__name__).info("Device MAC updated id=%s old=%s new=%s", device_id, device["mac"], values["mac"])
    return result


@app.get("/api/devices/{device_id}/history")
def device_history(
    device_id: int,
    limit: int = Query(720, ge=1, le=20000),
    minutes: int | None = Query(None, ge=1, le=10080),
    start: str | None = None,
    end: str | None = None,
    max_points: int = Query(2000, ge=1, le=5000),
):
    if not database.get_device(device_id):
        raise HTTPException(404, "设备不存在")
    if start is not None or end is not None:
        start_at, end_at = _history_bounds(start, end)
        return database.history_range(device_id, start_at, end_at, max_points)
    if minutes is not None:
        end_at = datetime.now(timezone.utc)
        start_at = end_at - timedelta(minutes=minutes)
        return database.history_range(
            device_id, start_at.isoformat(), end_at.isoformat(), max_points
        )
    return database.history(device_id, limit)


def _history_bounds(start: str | None, end: str | None) -> tuple[str, str]:
    if not start or not end:
        raise HTTPException(400, "开始和结束时间必须同时提供")
    try:
        start_at = datetime.fromisoformat(start.replace("Z", "+00:00"))
        end_at = datetime.fromisoformat(end.replace("Z", "+00:00"))
    except ValueError as exc:
        raise HTTPException(400, "历史时间格式无效") from exc
    if start_at.tzinfo is None:
        start_at = start_at.replace(tzinfo=timezone.utc)
    if end_at.tzinfo is None:
        end_at = end_at.replace(tzinfo=timezone.utc)
    start_at = start_at.astimezone(timezone.utc)
    end_at = end_at.astimezone(timezone.utc)
    if end_at <= start_at:
        raise HTTPException(400, "结束时间必须晚于开始时间")
    if end_at - start_at > timedelta(days=7):
        raise HTTPException(400, "单次历史查询不能超过 7 天")
    return start_at.isoformat(), end_at.isoformat()


@app.get("/api/devices/{device_id}/history/table")
def device_history_table(
    device_id: int,
    start: str,
    end: str,
    page: int = Query(1, ge=1),
    page_size: int = Query(100, ge=1, le=500),
):
    if not database.get_device(device_id):
        raise HTTPException(404, "设备不存在")
    start_at, end_at = _history_bounds(start, end)
    items, total = database.history_page(device_id, start_at, end_at, page, page_size)
    return {"items": items, "total": total, "page": page, "page_size": page_size}


@app.get("/api/devices/{device_id}/history/export")
def export_device_history(
    device_id: int,
    start: str,
    end: str,
):
    device = database.get_device(device_id)
    if not device:
        raise HTTPException(404, "设备不存在")
    start_at, end_at = _history_bounds(start, end)
    columns = (
        "timestamp", "temperature", "velocity_x", "velocity_y", "velocity_z",
        "displacement_x", "displacement_y", "displacement_z", "frequency_x",
        "frequency_y", "frequency_z", "vibration_angle_x", "vibration_angle_y",
        "vibration_angle_z", "acceleration_x", "acceleration_y", "acceleration_z",
        "angular_velocity_x", "angular_velocity_y", "angular_velocity_z", "battery", "source",
    )

    def csv_rows():
        output = io.StringIO(newline="")
        writer = csv.writer(output)
        writer.writerow(columns)
        yield "\ufeff" + output.getvalue()
        output.seek(0)
        output.truncate(0)
        _, total = database.history_page(device_id, start_at, end_at, page=1, page_size=5000)
        pages = (total + 4999) // 5000
        for page in range(pages, 0, -1):
            rows, _ = database.history_page(device_id, start_at, end_at, page=page, page_size=5000)
            for row in rows:
                writer.writerow([row.get(column, "") for column in columns])
            if rows:
                yield output.getvalue()
                output.seek(0)
                output.truncate(0)

    filename = f"WTVB-{device['id']}-history.csv"
    return StreamingResponse(
        csv_rows(),
        media_type="text/csv; charset=utf-8",
        headers={"Content-Disposition": f'attachment; filename="{filename}"'},
    )


@app.post("/api/devices/{device_id}/disconnect")
async def disconnect_device(device_id: int):
    device = database.get_device(device_id)
    if not device:
        raise HTTPException(404, "设备不存在")
    try:
        await scheduler.pause_device(device["mac"])
    except ValueError as exc:
        raise HTTPException(409, str(exc)) from exc
    return {"ok": True}


@app.post("/api/devices/{device_id}/reconnect")
async def reconnect_device(device_id: int):
    device = database.get_device(device_id)
    if not device:
        raise HTTPException(404, "设备不存在")
    if not device["enabled"]:
        raise HTTPException(409, "设备已停用，请先在设备设置中启用")
    try:
        await scheduler.resume_device(device["mac"])
    except ValueError as exc:
        raise HTTPException(409, str(exc)) from exc
    return {"ok": True}


@app.delete("/api/devices/{device_id}")
async def delete_device(device_id: int):
    device = database.get_device(device_id)
    if not device:
        raise HTTPException(404, "设备不存在")
    await scheduler.remove_device(device["mac"])
    database.delete_device(device_id)
    return {"ok": True}


@app.post("/api/devices/{device_id}/focus")
async def focus_device(device_id: int):
    device = database.get_device(device_id)
    if not device:
        raise HTTPException(404, "设备不存在")
    if not device["enabled"]:
        raise HTTPException(409, "设备已停用")
    if scheduler.states.get(device["mac"]) and scheduler.states[device["mac"]].manual_paused:
        raise HTTPException(409, "设备已手动断开，请先重新连接")
    scheduler.request_focus(device["mac"])
    await hub.publish({"type": "snapshot", "snapshot": scheduler.snapshot()})
    return {"ok": True, "focus_mac": device["mac"]}


@app.post("/api/focus/heartbeat")
def focus_heartbeat():
    scheduler.heartbeat_focus()
    return {"ok": True}


@app.delete("/api/focus")
async def clear_focus():
    scheduler.clear_focus()
    await hub.publish({"type": "snapshot", "snapshot": scheduler.snapshot()})
    return {"ok": True}


@app.patch("/api/settings")
async def update_settings(payload: SettingsUpdate):
    values = payload.model_dump(exclude_none=True)
    requires_gateway_restart = any(
        key in values and values[key] != getattr(settings, key)
        for key in ("gateway_driver", "serial_port", "baudrate", "connect_timeout_seconds", "sensor_frame_bytes", "serial_connection_profile")
    )
    plc_changed = any(
        key in values and values[key] != getattr(settings, key)
        for key in ("plc_enabled", "plc_conn_str", "plc_id_tag", "plc_state_tag")
    )
    try:
        settings.update(values)
        settings.save()
    except ValueError as exc:
        raise HTTPException(400, str(exc)) from exc
    if requires_gateway_restart:
        await scheduler.restart_gateway()
    if plc_changed:
        await scheduler.plc_sync.poll_now()
    safe_log = {key: ("***" if key == "plc_conn_str" and val else val) for key, val in values.items()}
    logging.getLogger(__name__).info("Settings updated: %s", safe_log)
    return settings.public_dict()


@app.websocket("/ws")
async def websocket_endpoint(socket: WebSocket):
    await hub.connect(socket)
    await socket.send_json({"type": "snapshot", "snapshot": scheduler.snapshot()})
    try:
        while True:
            message = await socket.receive_text()
            if message == "focus-heartbeat":
                scheduler.heartbeat_focus()
    except WebSocketDisconnect:
        hub.disconnect(socket)


def run() -> None:
    if os.environ.get("WTVB_NO_BROWSER") != "1":
        threading.Timer(1.2, lambda: webbrowser.open(f"http://127.0.0.1:{settings.port}")).start()
    uvicorn.run(app, host=settings.host, port=settings.port, reload=False, log_config=None)

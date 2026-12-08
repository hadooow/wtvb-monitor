from __future__ import annotations

import json
import sys
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any


def project_root() -> Path:
    if getattr(sys, "frozen", False):
        return Path(sys.executable).resolve().parent
    return Path(__file__).resolve().parents[1]


def static_root() -> Path:
    bundle = getattr(sys, "_MEIPASS", None)
    if bundle:
        return Path(bundle) / "app" / "static"
    return Path(__file__).resolve().parent / "static"


DEFAULT_PLC_CONN_STR = (
    "DRIVER={ODBC Driver 17 for SQL Server};"
    "SERVER=192.168.3.12;DATABASE=press;Trusted_Connection=yes;"
)


@dataclass(slots=True)
class Settings:
    gateway_driver: str = "simulator"
    serial_port: str = "auto"
    baudrate: int = 115200
    max_connections: int = 4
    serial_concurrency_limit: int = 3
    dwell_seconds: int = 180
    connect_timeout_seconds: int = 40
    reconnect_base_seconds: int = 10
    focus_lease_seconds: int = 30
    persist_interval_seconds: int = 5
    web_refresh_hz: int = 5
    sensor_frame_bytes: int = 32
    serial_connection_profile: int = -1
    host: str = "0.0.0.0"
    port: int = 8000
    plc_enabled: bool = False
    plc_conn_str: str = DEFAULT_PLC_CONN_STR
    plc_id_tag: str = ""
    plc_state_tag: str = ""
    ble_auto_reset_enabled: bool = True
    ble_reset_failure_threshold: int = 5
    ble_reset_cooldown_seconds: int = 600

    @classmethod
    def load(cls, path: Path | None = None) -> "Settings":
        path = path or project_root() / "config" / "settings.json"
        if not path.exists():
            path.parent.mkdir(parents=True, exist_ok=True)
            settings = cls()
            path.write_text(json.dumps(asdict(settings), ensure_ascii=False, indent=2), encoding="utf-8")
            return settings
        data = json.loads(path.read_text(encoding="utf-8"))
        allowed = cls.__dataclass_fields__.keys()
        filtered = {key: value for key, value in data.items() if key in allowed}
        if not str(filtered.get("plc_conn_str") or "").strip():
            filtered["plc_conn_str"] = DEFAULT_PLC_CONN_STR
        return cls(**filtered)

    def update(self, values: dict[str, Any]) -> None:
        for key, value in values.items():
            if key in self.__dataclass_fields__:
                setattr(self, key, value)
        self.validate()

    def validate(self) -> None:
        if self.sensor_frame_bytes not in {28, 32}:
            raise ValueError("sensor_frame_bytes must be 28 or 32")
        if self.serial_connection_profile not in {-1, 0, 1, 2, 3, 4}:
            raise ValueError("serial_connection_profile must be -1 or 0..4")
        if self.gateway_driver not in {"simulator", "serial", "ble"}:
            raise ValueError("gateway_driver must be simulator, serial or ble")
        if not 1 <= int(self.max_connections) <= 7:
            raise ValueError("max_connections must be between 1 and 7")
        if not 1 <= int(self.serial_concurrency_limit) <= 7:
            raise ValueError("serial_concurrency_limit must be between 1 and 7")
        if not 60 <= int(self.dwell_seconds) <= 300:
            raise ValueError("dwell_seconds must be between 60 and 300")
        if not 5 <= int(self.connect_timeout_seconds) <= 60:
            raise ValueError("connect_timeout_seconds must be between 5 and 60")
        if not 1 <= int(self.persist_interval_seconds) <= 60:
            raise ValueError("persist_interval_seconds must be between 1 and 60")
        if not 1 <= int(self.web_refresh_hz) <= 10:
            raise ValueError("web_refresh_hz must be between 1 and 10")
        self.plc_enabled = bool(self.plc_enabled)
        self.plc_conn_str = str(self.plc_conn_str or "")
        self.plc_id_tag = str(self.plc_id_tag or "")
        self.plc_state_tag = str(self.plc_state_tag or "")
        self.ble_auto_reset_enabled = bool(self.ble_auto_reset_enabled)
        if not 2 <= int(self.ble_reset_failure_threshold) <= 20:
            raise ValueError("ble_reset_failure_threshold must be between 2 and 20")
        if not 60 <= int(self.ble_reset_cooldown_seconds) <= 3600:
            raise ValueError("ble_reset_cooldown_seconds must be between 60 and 3600")

    def save(self, path: Path | None = None) -> None:
        self.validate()
        path = path or project_root() / "config" / "settings.json"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(asdict(self), ensure_ascii=False, indent=2), encoding="utf-8")

    def public_dict(self) -> dict[str, Any]:
        return asdict(self)

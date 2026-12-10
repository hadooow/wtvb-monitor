from __future__ import annotations

import json
import logging
import os
import sqlite3
import threading
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterator

from .config import project_root
from .protocol import SensorSample, display_mac, normalize_mac

logger = logging.getLogger(__name__)


SAMPLE_COLUMNS = [
    "temperature", "velocity_x", "velocity_y", "velocity_z",
    "displacement_x", "displacement_y", "displacement_z",
    "frequency_x", "frequency_y", "frequency_z",
    "vibration_angle_x", "vibration_angle_y", "vibration_angle_z",
    "acceleration_x", "acceleration_y", "acceleration_z",
    "angular_velocity_x", "angular_velocity_y", "angular_velocity_z", "battery",
]


class Database:
    def __init__(self, path: Path | None = None, mappings_path: Path | None = None) -> None:
        if path is None:
            root = project_root()
            self.path = root / "data" / "monitor.db"
            self.mappings_path = mappings_path or root / "config" / "part_mappings.json"
        else:
            self.path = path
            self.mappings_path = mappings_path or path.parent / "part_mappings.json"
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._device_id_cache: dict[str, int] = {}
        self._initialize()

    def connect(self) -> sqlite3.Connection:
        connection = sqlite3.connect(self.path, timeout=15, check_same_thread=False)
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA journal_mode=WAL")
        connection.execute("PRAGMA synchronous=FULL")
        connection.execute("PRAGMA foreign_keys=ON")
        return connection

    @contextmanager
    def _session(self, *, checkpoint: bool = False) -> Iterator[sqlite3.Connection]:
        """Open a SQLite connection, commit/rollback transaction, and always close it."""
        connection = self.connect()
        try:
            with connection:
                yield connection
            if checkpoint:
                try:
                    connection.execute("PRAGMA wal_checkpoint(TRUNCATE)")
                except sqlite3.DatabaseError:
                    logger.debug("WAL checkpoint skipped while database busy", exc_info=True)
        finally:
            connection.close()

    def checkpoint(self) -> None:
        """Flush WAL frames into the main SQLite database file."""
        with self._lock:
            connection = self.connect()
            try:
                connection.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            except sqlite3.DatabaseError:
                logger.warning("SQLite WAL checkpoint failed for %s", self.path, exc_info=True)
            finally:
                connection.close()

    def _initialize(self) -> None:
        with self._lock, self._session(checkpoint=True) as connection:
            connection.executescript(
                """
                CREATE TABLE IF NOT EXISTS devices (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    mac TEXT NOT NULL UNIQUE,
                    name TEXT NOT NULL,
                    location TEXT NOT NULL DEFAULT '',
                    enabled INTEGER NOT NULL DEFAULT 1,
                    simulated INTEGER NOT NULL DEFAULT 0,
                    thresholds TEXT NOT NULL DEFAULT '{}',
                    created_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS samples (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    device_id INTEGER NOT NULL REFERENCES devices(id),
                    timestamp TEXT NOT NULL,
                    temperature REAL,
                    velocity_x REAL, velocity_y REAL, velocity_z REAL,
                    displacement_x REAL, displacement_y REAL, displacement_z REAL,
                    frequency_x REAL, frequency_y REAL, frequency_z REAL,
                    vibration_angle_x REAL, vibration_angle_y REAL, vibration_angle_z REAL,
                    acceleration_x REAL, acceleration_y REAL, acceleration_z REAL,
                    angular_velocity_x REAL, angular_velocity_y REAL, angular_velocity_z REAL,
                    battery REAL,
                    source TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_samples_device_time
                    ON samples(device_id, timestamp DESC);
                CREATE TABLE IF NOT EXISTS migrations (name TEXT PRIMARY KEY);
                CREATE TABLE IF NOT EXISTS part_mapping (
                    press_id TEXT PRIMARY KEY,
                    part_number TEXT NOT NULL,
                    mold_name TEXT DEFAULT ''
                );
                CREATE TABLE IF NOT EXISTS production_runs (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    press_id TEXT NOT NULL,
                    part_number TEXT NOT NULL,
                    press_state TEXT NOT NULL DEFAULT '',
                    start_time TEXT NOT NULL,
                    end_time TEXT
                );
                CREATE INDEX IF NOT EXISTS idx_production_runs_open
                    ON production_runs(end_time, id DESC);
                """
            )
            count = connection.execute("SELECT COUNT(*) FROM devices").fetchone()[0]
            if count == 0:
                now = datetime.now(timezone.utc).isoformat()
                seed = [
                    ("E8C5C0B8917E", "CBF0-W31", "7-100", 0),
                    ("C2372102DEEF", "CBF1-W31", "7-100", 0),
                    ("E358B14B81B5", "CBF2-W31", "7-100", 0),
                    ("E91470052EF9", "CBF3-W31", "7-100", 0),
                    ("D5E44E23860B", "CBF4-W31", "7-100", 0),
                    ("F80D11C2A52E", "CBF5-W31", "7-100", 0),
                    ("F6D0D817D976", "CBF6-W31", "7-100", 0),
                    ("FE6DF407B3E4", "WTVB01-BT50", "", 0),
                ]
                connection.executemany(
                    "INSERT INTO devices(mac,name,location,simulated,created_at) VALUES(?,?,?,?,?)",
                    [(mac, name, location, simulated, now) for mac, name, location, simulated in seed],
                )
            # Upgrade existing databases once; preserve user names/settings,
            # and respect subsequent explicit deletion of CBF1.
            migration = "v0.6.0-add-cbf1"
            if not connection.execute("SELECT 1 FROM migrations WHERE name=?", (migration,)).fetchone():
                connection.execute(
                    "INSERT OR IGNORE INTO devices(mac,name,location,simulated,created_at) VALUES(?,?,?,?,?)",
                    ("C2372102DEEF", "CBF1-W31", "7-100", 0, datetime.now(timezone.utc).isoformat()),
                )
                connection.execute("INSERT INTO migrations(name) VALUES(?)", (migration,))

            # These four additional bench sensors were confirmed by both the
            # home diagnostic archive and a live Windows BLE scan. FE6 already
            # belongs to the original seed. Do not overwrite user registration.
            migration = "v0.6.14-bench-sensors"
            if not connection.execute("SELECT 1 FROM migrations WHERE name=?", (migration,)).fetchone():
                now = datetime.now(timezone.utc).isoformat()
                connection.executemany(
                    "INSERT OR IGNORE INTO devices(mac,name,location,simulated,created_at) VALUES(?,?,?,?,?)",
                    [(mac, name, "桌面测试", 0, now) for mac, name in (
                        ("E95BEA0C2DE1", "桌面传感器2"),
                        ("D169C0659EA8", "桌面传感器3"),
                        ("C5AE323B69BC", "桌面传感器4"),
                        ("D60F8E9D1899", "桌面传感器5"),
                    )],
                )
                connection.execute("INSERT INTO migrations(name) VALUES(?)", (migration,))

            migration = "v0.6.2-default-addresses"
            if not connection.execute("SELECT 1 FROM migrations WHERE name=?", (migration,)).fetchone():
                connection.execute(
                    "INSERT OR IGNORE INTO devices(mac,name,location,simulated,created_at) VALUES(?,?,?,?,?)",
                    ("FE6DF407B3E4", "WTVB01-BT50", "", 0, datetime.now(timezone.utc).isoformat()),
                )
                if connection.execute("SELECT 1 FROM devices WHERE mac='E8C5C0B8917E'").fetchone():
                    # Retain both histories if the user already registered the
                    # corrected MAC; disable only the confirmed incorrect one.
                    connection.execute("UPDATE devices SET enabled=0 WHERE mac='F8C5C0B8917E'")
                else:
                    connection.execute("UPDATE devices SET mac='E8C5C0B8917E' WHERE mac='F8C5C0B8917E'")
                connection.execute("INSERT INTO migrations(name) VALUES(?)", (migration,))

            migration = "v0.7.0-add-run-id"
            if not connection.execute("SELECT 1 FROM migrations WHERE name=?", (migration,)).fetchone():
                cols = {row["name"] for row in connection.execute("PRAGMA table_info(samples)").fetchall()}
                if "run_id" not in cols:
                    connection.execute("ALTER TABLE samples ADD COLUMN run_id INTEGER")
                connection.execute("CREATE INDEX IF NOT EXISTS idx_samples_run_id ON samples(run_id)")
                connection.execute("INSERT INTO migrations(name) VALUES(?)", (migration,))

        self._sync_mappings_backup()
        logger.info(
            "Database initialized path=%s mappings=%d backup=%s",
            self.path,
            len(self.list_part_mappings()),
            self.mappings_path,
        )

    @staticmethod
    def _mapping_sort_key(item: dict[str, Any]) -> tuple[int, int, str]:
        press_id = str(item.get("press_id", ""))
        if press_id.isdigit():
            return (0, int(press_id), press_id)
        return (1, 0, press_id)

    def _load_mappings_backup(self) -> list[dict[str, str]] | None:
        if not self.mappings_path.is_file():
            return None
        try:
            raw = json.loads(self.mappings_path.read_text(encoding="utf-8"))
        except Exception:
            logger.warning("Failed to read part_mappings backup %s", self.mappings_path, exc_info=True)
            return None
        if not isinstance(raw, list):
            return None
        items: list[dict[str, str]] = []
        for entry in raw:
            if not isinstance(entry, dict):
                continue
            press_id = str(entry.get("press_id", "")).strip()
            part_number = str(entry.get("part_number", "")).strip()
            mold_name = str(entry.get("mold_name", "") or "").strip()
            if press_id and part_number:
                items.append({"press_id": press_id, "part_number": part_number, "mold_name": mold_name})
        return items

    def _save_mappings_backup(self, items: list[dict[str, Any]]) -> None:
        self.mappings_path.parent.mkdir(parents=True, exist_ok=True)
        payload = json.dumps(items, ensure_ascii=False, indent=2)
        tmp_path = self.mappings_path.with_suffix(".json.tmp")
        with open(tmp_path, "w", encoding="utf-8") as handle:
            handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_path, self.mappings_path)

    def _sync_mappings_backup(self) -> None:
        with self._lock:
            db_items = self.list_part_mappings()
            file_items = self._load_mappings_backup()
            if file_items:
                existing_ids = {item["press_id"] for item in db_items}
                missing = [item for item in file_items if item["press_id"] not in existing_ids]
                if missing:
                    with self._session(checkpoint=True) as connection:
                        connection.executemany(
                            "INSERT OR IGNORE INTO part_mapping(press_id, part_number, mold_name) VALUES(?,?,?)",
                            [(i["press_id"], i["part_number"], i["mold_name"]) for i in missing],
                        )
                    logger.info(
                        "Restored %d part mappings from %s into %s",
                        len(missing),
                        self.mappings_path,
                        self.path,
                    )
            elif file_items is None and db_items:
                try:
                    self._save_mappings_backup(db_items)
                except OSError:
                    logger.warning("Failed to export initial part mappings backup to %s", self.mappings_path, exc_info=True)

    def list_devices(self, include_simulated: bool = True) -> list[dict[str, Any]]:
        query = "SELECT * FROM devices"
        params: tuple[Any, ...] = ()
        if not include_simulated:
            query += " WHERE simulated=0"
        query += " ORDER BY id"
        with self._lock, self._session() as connection:
            rows = connection.execute(query, params).fetchall()
        return [self._device_dict(row) for row in rows]

    def get_device(self, device_id: int) -> dict[str, Any] | None:
        with self._lock, self._session() as connection:
            row = connection.execute("SELECT * FROM devices WHERE id=?", (device_id,)).fetchone()
        return self._device_dict(row) if row else None

    def get_device_by_mac(self, mac: str) -> dict[str, Any] | None:
        with self._lock, self._session() as connection:
            row = connection.execute("SELECT * FROM devices WHERE mac=?", (normalize_mac(mac),)).fetchone()
        return self._device_dict(row) if row else None

    def add_device(self, values: dict[str, Any]) -> dict[str, Any]:
        mac = normalize_mac(values["mac"])
        now = datetime.now(timezone.utc).isoformat()
        with self._lock, self._session(checkpoint=True) as connection:
            cursor = connection.execute(
                "INSERT INTO devices(mac,name,location,enabled,simulated,thresholds,created_at) VALUES(?,?,?,?,?,?,?)",
                (
                    mac,
                    values.get("name") or display_mac(mac),
                    values.get("location", ""),
                    int(values.get("enabled", True)),
                    int(values.get("simulated", False)),
                    json.dumps(values.get("thresholds", {}), ensure_ascii=False),
                    now,
                ),
            )
            device_id = int(cursor.lastrowid)
            self._device_id_cache[mac] = device_id
        return self.get_device(device_id)

    def update_device(self, device_id: int, values: dict[str, Any]) -> dict[str, Any] | None:
        allowed = {"mac", "name", "location", "enabled", "thresholds"}
        assignments: list[str] = []
        parameters: list[Any] = []
        mac_changed = False
        for key, value in values.items():
            if key not in allowed:
                continue
            if key == "mac":
                value = normalize_mac(value)
                mac_changed = True
            if key == "thresholds":
                value = json.dumps(value or {}, ensure_ascii=False)
            if key == "enabled":
                value = int(bool(value))
            assignments.append(f"{key}=?")
            parameters.append(value)
        if assignments:
            parameters.append(device_id)
            with self._lock, self._session(checkpoint=True) as connection:
                connection.execute(f"UPDATE devices SET {','.join(assignments)} WHERE id=?", parameters)
                if mac_changed:
                    self._device_id_cache.clear()
        return self.get_device(device_id)

    def delete_device(self, device_id: int) -> bool:
        """Delete a registered device and its measurements as one transaction."""
        with self._lock, self._session(checkpoint=True) as connection:
            exists = connection.execute("SELECT 1 FROM devices WHERE id=?", (device_id,)).fetchone()
            if not exists:
                return False
            connection.execute("DELETE FROM samples WHERE device_id=?", (device_id,))
            connection.execute("DELETE FROM devices WHERE id=?", (device_id,))
            self._device_id_cache.clear()
        return True

    def resolve_part_number(self, press_id: str) -> str | None:
        key = str(press_id or "").strip()
        if not key:
            return None
        with self._lock, self._session() as connection:
            row = connection.execute(
                "SELECT part_number FROM part_mapping WHERE press_id=?",
                (key,),
            ).fetchone()
        return str(row["part_number"]) if row else None

    def open_or_rotate_run(self, press_id: str, part_number: str, press_state: str = "") -> int:
        now = datetime.now(timezone.utc).isoformat(timespec="seconds")
        clean_id = str(press_id or "").strip()
        clean_part = str(part_number or "").strip() or "—"
        clean_state = str(press_state or "").strip()
        with self._lock, self._session() as connection:
            connection.execute(
                "UPDATE production_runs SET end_time=? WHERE end_time IS NULL",
                (now,),
            )
            cursor = connection.execute(
                "INSERT INTO production_runs(press_id, part_number, press_state, start_time, end_time) VALUES(?,?,?,?,NULL)",
                (clean_id, clean_part, clean_state, now),
            )
            return int(cursor.lastrowid)

    def upsert_part_mappings(self, items: list[dict[str, Any]]) -> list[dict[str, Any]]:
        rows: list[tuple[str, str, str]] = []
        for item in items:
            press_id = str(item.get("press_id", "")).strip()
            part_number = str(item.get("part_number", "")).strip()
            mold_name = str(item.get("mold_name", "") or "").strip()
            if not press_id or not part_number:
                raise ValueError("press_id and part_number are required")
            rows.append((press_id, part_number, mold_name))
        with self._lock:
            with self._session(checkpoint=True) as connection:
                connection.executemany(
                    """
                    INSERT INTO part_mapping(press_id, part_number, mold_name)
                    VALUES(?,?,?)
                    ON CONFLICT(press_id) DO UPDATE SET
                        part_number=excluded.part_number,
                        mold_name=excluded.mold_name
                    """,
                    rows,
                )
            saved = self.list_part_mappings()
            self._save_mappings_backup(saved)
            logger.info("Persisted %d part mappings to %s and %s", len(saved), self.path, self.mappings_path)
            return saved

    def list_part_mappings(self) -> list[dict[str, Any]]:
        with self._lock, self._session() as connection:
            rows = connection.execute(
                "SELECT press_id, part_number, mold_name FROM part_mapping ORDER BY press_id"
            ).fetchall()
        items = [dict(row) for row in rows]
        items.sort(key=self._mapping_sort_key)
        return items

    def delete_part_mapping(self, press_id: str) -> bool:
        key = str(press_id or "").strip()
        if not key:
            return False
        with self._lock:
            with self._session(checkpoint=True) as connection:
                cursor = connection.execute(
                    "DELETE FROM part_mapping WHERE press_id=?",
                    (key,),
                )
                deleted = cursor.rowcount > 0
            if deleted:
                remaining = self.list_part_mappings()
                self._save_mappings_backup(remaining)
                logger.info("Deleted part mapping press_id=%s; %d remaining", key, len(remaining))
            return deleted

    def list_production_runs(self, limit: int = 100) -> list[dict[str, Any]]:
        with self._lock, self._session() as connection:
            rows = connection.execute(
                "SELECT * FROM production_runs ORDER BY id DESC LIMIT ?",
                (min(max(int(limit), 1), 1000),),
            ).fetchall()
        return [dict(row) for row in rows]

    def save_sample(self, sample: SensorSample, run_id: int | None = None) -> None:
        mac = normalize_mac(sample.mac)
        with self._lock:
            device_id = self._device_id_cache.get(mac)
            if device_id is None:
                device = self.get_device_by_mac(mac)
                if not device:
                    return
                device_id = int(device["id"])
                self._device_id_cache[mac] = device_id
            values = sample.as_dict()
            columns = ["device_id", "timestamp", *SAMPLE_COLUMNS, "source", "run_id"]
            row = [
                device_id,
                values["timestamp"],
                *[values[name] for name in SAMPLE_COLUMNS],
                values["source"],
                run_id,
            ]
            placeholders = ",".join("?" for _ in columns)
            with self._session() as connection:
                connection.execute(
                    f"INSERT INTO samples({','.join(columns)}) VALUES({placeholders})",
                    row,
                )

    def latest_samples(self) -> dict[str, dict[str, Any]]:
        with self._lock, self._session() as connection:
            rows = connection.execute(
                """
                SELECT d.mac, s.* FROM devices d
                JOIN samples s ON s.id=(SELECT id FROM samples WHERE device_id=d.id ORDER BY timestamp DESC LIMIT 1)
                """
            ).fetchall()
        return {row["mac"]: {key: row[key] for key in row.keys() if key != "mac"} for row in rows}

    def history(self, device_id: int, limit: int = 720) -> list[dict[str, Any]]:
        with self._lock, self._session() as connection:
            rows = connection.execute(
                "SELECT * FROM samples WHERE device_id=? ORDER BY timestamp DESC LIMIT ?",
                (device_id, min(max(limit, 1), 5000)),
            ).fetchall()
        return [dict(row) for row in reversed(rows)]

    def history_since(self, device_id: int, minutes: int, limit: int = 20000) -> list[dict[str, Any]]:
        cutoff = (datetime.now(timezone.utc) - timedelta(minutes=minutes)).isoformat()
        with self._lock, self._session() as connection:
            rows = connection.execute(
                "SELECT * FROM samples WHERE device_id=? AND timestamp>=? ORDER BY timestamp DESC LIMIT ?",
                (device_id, cutoff, limit),
            ).fetchall()
        return [dict(row) for row in reversed(rows)]

    def history_range(
        self, device_id: int, start: str, end: str, max_points: int | None = 2000
    ) -> list[dict[str, Any]]:
        """Return chronologically ordered history, evenly sampled for charts."""
        max_points = min(max(int(max_points), 1), 5000) if max_points is not None else None
        with self._lock, self._session() as connection:
            if max_points is None:
                rows = connection.execute(
                    "SELECT * FROM samples WHERE device_id=? AND timestamp>=? AND timestamp<=? "
                    "ORDER BY timestamp ASC",
                    (device_id, start, end),
                ).fetchall()
                return [dict(row) for row in rows]
            count = connection.execute(
                "SELECT COUNT(*) FROM samples WHERE device_id=? AND timestamp>=? AND timestamp<=?",
                (device_id, start, end),
            ).fetchone()[0]
            if not count:
                return []
            stride = max(1, (count + max_points - 1) // max_points)
            rows = connection.execute(
                """
                SELECT * FROM (
                    SELECT samples.*, row_number() OVER (ORDER BY timestamp ASC) AS sample_no,
                           count(*) OVER () AS sample_count
                    FROM samples
                    WHERE device_id=? AND timestamp>=? AND timestamp<=?
                )
                WHERE (sample_no - 1) % ? = 0 OR sample_no=sample_count
                ORDER BY timestamp ASC
                """,
                (device_id, start, end, stride),
            ).fetchall()
        return [{key: row[key] for key in row.keys() if key not in {"sample_no", "sample_count"}} for row in rows]

    def history_page(
        self, device_id: int, start: str, end: str, page: int = 1, page_size: int = 100
    ) -> tuple[list[dict[str, Any]], int]:
        page = max(int(page), 1)
        page_size = min(max(int(page_size), 1), 5000)
        offset = (page - 1) * page_size
        with self._lock, self._session() as connection:
            total = connection.execute(
                "SELECT COUNT(*) FROM samples WHERE device_id=? AND timestamp>=? AND timestamp<=?",
                (device_id, start, end),
            ).fetchone()[0]
            rows = connection.execute(
                "SELECT * FROM samples WHERE device_id=? AND timestamp>=? AND timestamp<=? "
                "ORDER BY timestamp DESC LIMIT ? OFFSET ?",
                (device_id, start, end, page_size, offset),
            ).fetchall()
        return [dict(row) for row in reversed(rows)], total

    @staticmethod
    def _device_dict(row: sqlite3.Row) -> dict[str, Any]:
        result = dict(row)
        result["enabled"] = bool(result["enabled"])
        result["simulated"] = bool(result["simulated"])
        result["thresholds"] = json.loads(result["thresholds"] or "{}")
        result["mac_display"] = display_mac(result["mac"])
        return result

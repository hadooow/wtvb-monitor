"""Read-only SQL Server PLC snapshot synchronizer (dbo.ID / dbo.state)."""
from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timezone
from typing import Any, Awaitable, Callable

try:
    import pyodbc
except ImportError:  # pragma: no cover - optional on non-Windows dev hosts
    pyodbc = None

from .config import Settings
from .database import Database

logger = logging.getLogger(__name__)


class PlcSyncService:
    POLL_INTERVAL_SECONDS = 5.0

    def __init__(
        self,
        database: Database,
        settings: Settings,
        *,
        connector: Callable[..., Any] | None = None,
    ) -> None:
        self.database = database
        self.settings = settings
        self._connector = connector
        self.current_run_id: int | None = None
        self.press_id: str | None = None
        self.part_number: str = "—"
        self.press_state: str = ""
        self.plc_online: bool = False
        self.last_error: str | None = None
        self.last_poll_at: str | None = None
        self._consecutive_errors: int = 0
        self._task: asyncio.Task | None = None
        self._running: bool = False
        self._on_change: Callable[[], Awaitable[None]] | None = None

    def _get_connector(self) -> Callable[..., Any] | None:
        if self._connector is not None:
            return self._connector
        if pyodbc is not None:
            return pyodbc.connect
        return None

    def refresh_mapping(self) -> bool:
        """Re-resolve current press_id against updated part_mapping entries."""
        if not self.press_id:
            return False
        new_part = self.database.resolve_part_number(self.press_id) or f"ID:{self.press_id}"
        if new_part != self.part_number:
            self.part_number = new_part
            if self.plc_online:
                self.current_run_id = self.database.open_or_rotate_run(
                    self.press_id, self.part_number, self.press_state
                )
            return True
        return False

    def poll_once(self) -> bool:
        """Execute a single read-only NOLOCK poll against SQL Server.

        Returns True if the visible production status changed.
        Never raises: any connectivity or driver error only marks plc_online=False.
        """
        before = self.status_dict()
        if not self.settings.plc_enabled:
            self.plc_online = False
            self.last_error = None
            self._consecutive_errors = 0
            return self.status_dict() != before

        connector = self._get_connector()
        if connector is None:
            self._record_failure("pyodbc 未安装，无法连接 SQL Server")
            return self.status_dict() != before

        conn_str = (self.settings.plc_conn_str or "").strip()
        id_tag = (self.settings.plc_id_tag or "").strip()
        state_tag = (self.settings.plc_state_tag or "").strip()
        if not conn_str or not id_tag:
            self._record_failure("PLC 连接串或 ID 点位名未配置")
            return self.status_dict() != before

        try:
            with connector(conn_str, timeout=3) as conn:
                conn.timeout = 2
                cur = conn.cursor()
                cur.execute(
                    "SELECT _VALUE FROM dbo.ID WITH (NOLOCK) WHERE _NAME=?",
                    (id_tag,),
                )
                id_row = cur.fetchone()
                if state_tag:
                    cur.execute(
                        "SELECT _VALUE FROM dbo.state WITH (NOLOCK) WHERE _NAME=?",
                        (state_tag,),
                    )
                    state_row = cur.fetchone()
                else:
                    state_row = None

            new_id = str(id_row[0]).strip() if id_row and id_row[0] is not None else ""
            new_state = str(state_row[0]).strip() if state_row and state_row[0] is not None else ""
            new_part = self.database.resolve_part_number(new_id) or (
                f"ID:{new_id}" if new_id else "未匹配"
            )

            if (
                self.current_run_id is None
                or new_id != (self.press_id or "")
                or new_state != self.press_state
                or new_part != self.part_number
            ):
                self.current_run_id = self.database.open_or_rotate_run(
                    new_id, new_part, new_state
                )
                self.press_id = new_id
                self.part_number = new_part
                self.press_state = new_state

            if not self.plc_online:
                logger.info(
                    "PLC sync online press_id=%s part_number=%s state=%s run_id=%s",
                    self.press_id,
                    self.part_number,
                    self.press_state,
                    self.current_run_id,
                )
            self.plc_online = True
            self.last_error = None
            self._consecutive_errors = 0
            self.last_poll_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
        except Exception as exc:
            self._record_failure(str(exc))

        return self.status_dict() != before

    def _record_failure(self, message: str) -> None:
        self.plc_online = False
        self.last_error = message
        self._consecutive_errors += 1
        if self._consecutive_errors == 1 or self._consecutive_errors % 12 == 0:
            logger.warning(
                "PLC sync failed (attempt=%s): %s", self._consecutive_errors, message
            )

    async def start(self, on_change: Callable[[], Awaitable[None]] | None = None) -> None:
        if self._running:
            return
        self._running = True
        self._on_change = on_change
        self._task = asyncio.create_task(self._loop(), name="plc-sync")

    async def stop(self) -> None:
        self._running = False
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None

    async def poll_now(self) -> bool:
        changed = await asyncio.to_thread(self.poll_once)
        if changed and self._on_change is not None:
            try:
                await self._on_change()
            except Exception:
                logger.exception("PLC change notification failed")
        return changed

    async def _loop(self) -> None:
        while self._running:
            try:
                await self.poll_now()
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("Unexpected PLC sync loop error")
            await asyncio.sleep(self.POLL_INTERVAL_SECONDS)

    def status_dict(self) -> dict[str, Any]:
        return {
            "enabled": bool(self.settings.plc_enabled),
            "plc_online": self.plc_online,
            "press_id": self.press_id or "—",
            "part_number": self.part_number,
            "press_state": self.press_state,
            "run_id": self.current_run_id,
            "error": self.last_error,
            "last_poll_at": self.last_poll_at,
        }

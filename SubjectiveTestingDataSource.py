import os
import socket
import threading
import time
from datetime import datetime
from typing import Any

from brainboost_data_source_logger_package.BBLogger import BBLogger
from subjective_abstract_data_source_package import SubjectiveDataSource


BOOLEAN_TRUE = {"1", "true", "yes", "on"}
BOOLEAN_FALSE = {"0", "false", "no", "off"}


class SubjectiveTestingDataSource(SubjectiveDataSource):
    DEFAULT_INTERVAL_SECONDS = 2.0
    DEFAULT_SIGNAL_NAME = "health_check"
    DEFAULT_STATUS = "ok"

    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self._stop_event = threading.Event()
        self._host_name = socket.gethostname()
        self._default_interval_seconds = self._coerce_float(
            self._resolve_request_value({}, "interval_seconds"),
            default=self.DEFAULT_INTERVAL_SECONDS,
            minimum=0.01,
        )
        self._default_signal_name = self._string_or_default(
            self._resolve_request_value({}, "signal_name"),
            self.DEFAULT_SIGNAL_NAME,
        )
        self._default_status = self._string_or_default(
            self._resolve_request_value({}, "status"),
            self.DEFAULT_STATUS,
        )
        self._default_emit_immediately = self._coerce_bool(
            self._resolve_request_value({}, "emit_immediately"),
            default=True,
        )

        BBLogger.log(
            "Testing datasource initialized "
            f"(interval_seconds={self._default_interval_seconds}, "
            f"signal_name={self._default_signal_name}, status={self._default_status})"
        )

    @classmethod
    def connection_schema(cls) -> dict:
        return {
            "interval_seconds": {
                "type": "number",
                "label": "Interval Seconds",
                "description": "How often to emit the health check signal.",
                "required": False,
                "default": cls.DEFAULT_INTERVAL_SECONDS,
                "min": 0.01,
            },
            "signal_name": {
                "type": "text",
                "label": "Signal Name",
                "description": "Name included in each emitted health check payload.",
                "required": False,
                "default": cls.DEFAULT_SIGNAL_NAME,
                "placeholder": cls.DEFAULT_SIGNAL_NAME,
            },
            "status": {
                "type": "text",
                "label": "Status",
                "description": "Status string included in each emitted payload.",
                "required": False,
                "default": cls.DEFAULT_STATUS,
                "placeholder": cls.DEFAULT_STATUS,
            },
            "emit_immediately": {
                "type": "bool",
                "label": "Emit Immediately",
                "description": "Emit the first health check immediately on start.",
                "required": False,
                "default": True,
            },
        }

    @classmethod
    def request_schema(cls) -> dict:
        return {
            "interval_seconds": {
                "type": "number",
                "label": "Interval Seconds",
                "description": "Optional per-run override for the health check interval.",
                "required": False,
                "default": cls.DEFAULT_INTERVAL_SECONDS,
                "min": 0.01,
            },
            "signal_name": {
                "type": "text",
                "label": "Signal Name",
                "description": "Optional per-run override for the signal name.",
                "required": False,
                "placeholder": cls.DEFAULT_SIGNAL_NAME,
            },
            "status": {
                "type": "text",
                "label": "Status",
                "description": "Optional per-run override for the emitted status.",
                "required": False,
                "placeholder": cls.DEFAULT_STATUS,
            },
            "emit_immediately": {
                "type": "bool",
                "label": "Emit Immediately",
                "description": "Emit once immediately before waiting for the first interval.",
                "required": False,
                "default": True,
            },
            "max_events": {
                "type": "int",
                "label": "Max Events",
                "description": "Use 0 for an unbounded stream.",
                "required": False,
                "default": 0,
                "min": 0,
            },
        }

    @classmethod
    def output_schema(cls) -> dict:
        return {
            "event_type": {
                "type": "select",
                "label": "Event Type",
                "options": ["health_check"],
            },
            "signal_name": {"type": "text", "label": "Signal Name"},
            "healthy": {"type": "bool", "label": "Healthy"},
            "status": {"type": "text", "label": "Status"},
            "sequence": {"type": "int", "label": "Sequence"},
            "timestamp": {"type": "number", "label": "Timestamp"},
            "timestamp_iso": {"type": "text", "label": "Timestamp ISO"},
            "interval_seconds": {"type": "number", "label": "Interval Seconds"},
            "delivery_mode": {
                "type": "select",
                "label": "Delivery Mode",
                "options": ["stream", "batch_preview"],
            },
            "datasource_name": {"type": "text", "label": "Datasource Name"},
            "datasource_class": {"type": "text", "label": "Datasource Class"},
            "plugin_name": {"type": "text", "label": "Plugin Name"},
            "connection_name": {"type": "text", "label": "Connection Name"},
            "hostname": {"type": "text", "label": "Hostname"},
            "pid": {"type": "int", "label": "Process ID"},
            "notification_text": {"type": "text", "label": "Notification Text"},
        }

    @classmethod
    def icon(cls) -> str:
        icon_path = os.path.join(os.path.dirname(__file__), "icon.svg")
        try:
            with open(icon_path, "r", encoding="utf-8") as handle:
                return handle.read()
        except Exception as exc:
            BBLogger.log(f"Error reading icon file: {exc}")
            return ""

    def supports_streaming(self) -> bool:
        return True

    def run(self, request: dict) -> Any:
        request = request or {}
        payload = self._build_health_payload(
            sequence=1,
            interval_seconds=self._resolve_interval_seconds(request),
            signal_name=self._resolve_signal_name(request),
            status=self._resolve_status(request),
            delivery_mode="batch_preview",
        )
        BBLogger.log("run() called; returning single health check preview payload")
        return payload

    def stream(self, request: dict):
        request = request or {}
        self._stop_event.clear()

        interval_seconds = self._resolve_interval_seconds(request)
        signal_name = self._resolve_signal_name(request)
        status = self._resolve_status(request)
        emit_immediately = self._coerce_bool(
            self._resolve_request_value(request, "emit_immediately"),
            default=self._default_emit_immediately,
        )
        max_events = self._coerce_int(
            self._resolve_request_value(request, "max_events"),
            default=0,
            minimum=0,
        )

        BBLogger.log(
            "Starting health check stream "
            f"(interval_seconds={interval_seconds}, signal_name={signal_name}, "
            f"status={status}, max_events={max_events or 'unbounded'})"
        )

        emitted = 0
        if not emit_immediately and self._stop_event.wait(timeout=interval_seconds):
            BBLogger.log("Health check stream stopped before the first emission")
            return

        while not self._stop_event.is_set():
            emitted += 1
            payload = self._build_health_payload(
                sequence=emitted,
                interval_seconds=interval_seconds,
                signal_name=signal_name,
                status=status,
                delivery_mode="stream",
            )
            BBLogger.log(
                f"Emitting health check #{emitted} "
                f"for connection='{self.connection_name or 'default'}'"
            )
            yield payload

            if max_events and emitted >= max_events:
                break

            if self._stop_event.wait(timeout=interval_seconds):
                break

        BBLogger.log(f"Health check stream stopped after {emitted} event(s)")

    def stop(self) -> None:
        self._stop_event.set()
        BBLogger.log("Health check stream stop requested")

    def _build_health_payload(
        self,
        *,
        sequence: int,
        interval_seconds: float,
        signal_name: str,
        status: str,
        delivery_mode: str,
    ) -> dict[str, Any]:
        timestamp = time.time()
        datasource_name = self.get_data_source_type_name() or "Testing"
        connection_name = self.connection_name
        return {
            "event_type": "health_check",
            "signal_name": signal_name,
            "healthy": True,
            "status": status,
            "sequence": sequence,
            "timestamp": timestamp,
            "timestamp_iso": datetime.fromtimestamp(timestamp).isoformat(timespec="seconds"),
            "interval_seconds": interval_seconds,
            "delivery_mode": delivery_mode,
            "datasource_name": datasource_name,
            "datasource_class": self.__class__.__name__,
            "plugin_name": self.__class__.__name__,
            "connection_name": connection_name,
            "hostname": self._host_name,
            "pid": os.getpid(),
            "notification_text": (
                f"Health check #{sequence} emitted with status '{status}' "
                f"every {interval_seconds} seconds."
            ),
        }

    def _resolve_interval_seconds(self, request: dict[str, Any]) -> float:
        return self._coerce_float(
            self._resolve_request_value(request, "interval_seconds"),
            default=self._default_interval_seconds,
            minimum=0.01,
        )

    def _resolve_signal_name(self, request: dict[str, Any]) -> str:
        return self._string_or_default(
            self._resolve_request_value(request, "signal_name"),
            self._default_signal_name,
        )

    def _resolve_status(self, request: dict[str, Any]) -> str:
        return self._string_or_default(
            self._resolve_request_value(request, "status"),
            self._default_status,
        )

    def _resolve_request_value(self, request: dict[str, Any], key: str) -> Any:
        value = request.get(key)
        if value not in (None, ""):
            return value

        connection = getattr(self, "_connection", {}) or {}
        value = connection.get(key)
        if value not in (None, ""):
            return value

        params = getattr(self, "params", {}) or {}
        value = params.get(key)
        if value not in (None, ""):
            return value

        return None

    @staticmethod
    def _string_or_default(value: Any, default: str) -> str:
        text = str(value or "").strip()
        return text or default

    @staticmethod
    def _coerce_bool(value: Any, *, default: bool) -> bool:
        if value in (None, ""):
            return default
        if isinstance(value, bool):
            return value
        normalized = str(value).strip().lower()
        if normalized in BOOLEAN_TRUE:
            return True
        if normalized in BOOLEAN_FALSE:
            return False
        return bool(value)

    @staticmethod
    def _coerce_float(value: Any, *, default: float, minimum: float) -> float:
        if value in (None, ""):
            return default
        coerced = float(value)
        if coerced < minimum:
            raise ValueError(f"Expected a number greater than or equal to {minimum}.")
        return coerced

    @staticmethod
    def _coerce_int(value: Any, *, default: int, minimum: int) -> int:
        if value in (None, ""):
            return default
        coerced = int(value)
        if coerced < minimum:
            raise ValueError(f"Expected an integer greater than or equal to {minimum}.")
        return coerced

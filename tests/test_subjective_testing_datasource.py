import json
import sys
import warnings
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from SubjectiveTestingDataSource import SubjectiveTestingDataSource


def _make_datasource(tmp_path: Path) -> SubjectiveTestingDataSource:
    return SubjectiveTestingDataSource(
        connection={
            "interval_seconds": 2.0,
            "signal_name": "health_check",
            "status": "ok",
            "emit_immediately": True,
        },
        config={
            "connection_name": "pytest_health_stream",
            "output_dir": str(tmp_path),
        },
    )


def test_connection_schema_exposes_health_check_fields() -> None:
    schema = SubjectiveTestingDataSource.connection_schema()

    assert set(schema.keys()) == {
        "interval_seconds",
        "signal_name",
        "status",
        "emit_immediately",
    }
    assert schema["interval_seconds"]["default"] == 2.0
    assert schema["signal_name"]["default"] == "health_check"


def test_run_returns_single_preview_payload(tmp_path: Path) -> None:
    datasource = _make_datasource(tmp_path)

    payload = datasource.run({})

    assert payload["event_type"] == "health_check"
    assert payload["delivery_mode"] == "batch_preview"
    assert payload["healthy"] is True
    assert payload["status"] == "ok"
    assert payload["connection_name"] == "pytest_health_stream"
    assert payload["datasource_class"] == "SubjectiveTestingDataSource"


def test_stream_emits_requested_number_of_health_checks(tmp_path: Path) -> None:
    datasource = _make_datasource(tmp_path)

    events = list(
        datasource.stream(
            {
                "interval_seconds": 0.01,
                "max_events": 2,
                "signal_name": "health_probe",
                "status": "alive",
            }
        )
    )

    assert len(events) == 2
    assert [event["sequence"] for event in events] == [1, 2]
    assert all(event["event_type"] == "health_check" for event in events)
    assert all(event["delivery_mode"] == "stream" for event in events)
    assert all(event["signal_name"] == "health_probe" for event in events)
    assert all(event["status"] == "alive" for event in events)


def test_stop_ends_the_stream_cleanly(tmp_path: Path) -> None:
    datasource = _make_datasource(tmp_path)
    generator = datasource.stream({"interval_seconds": 1.0})

    first_event = next(generator)
    assert first_event["sequence"] == 1

    datasource.stop()

    with pytest.raises(StopIteration):
        next(generator)


def test_context_output_helper_writes_stream_payload_to_disk(tmp_path: Path) -> None:
    datasource = _make_datasource(tmp_path)
    event = next(datasource.stream({"interval_seconds": 0.01, "max_events": 1}))

    with warnings.catch_warnings():
        warnings.simplefilter("ignore", DeprecationWarning)
        output_path = datasource._write_context_output(event)

    written_path = Path(output_path)
    assert written_path.is_file()

    payload = json.loads(written_path.read_text(encoding="utf-8"))
    assert payload["event_type"] == "health_check"
    assert payload["connection_name"] == "pytest_health_stream"

# SubjectiveTestingDataSource

Streaming test datasource that emits a health-check payload every 2 seconds.

## Behavior

- `supports_streaming()` returns `True`, so the Subjective launcher consumes `stream(request)`.
- Each emitted payload includes datasource metadata, connection name, timestamps, sequence number, and a human-readable `notification_text`.
- Each emission is logged through `BBLogger.log(...)`.
- The Subjective launcher writes each streamed payload to the standard context output path, so the health-check events appear in context like any other datasource output.

## Connection Fields

- `interval_seconds`
  Default: `2.0`
- `signal_name`
  Default: `health_check`
- `status`
  Default: `ok`
- `emit_immediately`
  Default: `true`

## Request Overrides

- `interval_seconds`
- `signal_name`
- `status`
- `emit_immediately`
- `max_events`
  Use this for finite test runs. `0` means unbounded streaming.

## Repository

- Folder: `subjective_testing_datasource`
- Main class: `SubjectiveTestingDataSource`

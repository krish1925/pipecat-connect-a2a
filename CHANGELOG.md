# Changelog

Format: [Keep a Changelog](https://keepachangelog.com/en/1.1.0/). Versioning: SemVer.

## [Unreleased]

## [0.1.0] - unreleased

First version. Not yet tested against a live Amazon Connect instance.

### Added
- `connect_a2a`: Pipecat-free A2A protocol library: wire models, event parser, response builders,
  the per-call artifact/task state machine, per-turn OTLP traces, FRAGMENT split and reassembly,
  bearer auth, frame capture, and a Connect simulator with a protocol validator.
- `pipecat_connect_a2a`: `AmazonConnectA2AFrameSerializer`, `accept_connect_session` and
  `accept_connect_call` (with `SessionRegistry` for Connect's one voice reconnect),
  `A2ATurnProcessor`, escalate and end-call tool handlers, and `report_fatal_errors`.
- HTTP 401 on a bad API key, `TASK_STATE_FAILED` on unusable services, and no output after a
  fatal Connect `ERROR`.
- Oversized traces are sent as FRAGMENTs and long message contents are truncated.
- Examples: a smoke server with no Pipecat, and a Deepgram + OpenAI + Cartesia bot.
- Tooling: mock-call eval (`make eval`), a local call runner, capture scrubbing and replay tests,
  an AWS setup script and guide.

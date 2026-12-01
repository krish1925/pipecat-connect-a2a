# pipecat-connect-a2a

Let any [Pipecat](https://github.com/pipecat-ai/pipecat) voice agent take over a live
[Amazon Connect](https://aws.amazon.com/connect/) call through Connect's native agent-to-agent (A2A)
protocol, with audio streaming both ways. Connect keeps telephony, routing and hand-back; you keep
turn detection, STT, the LLM and TTS.

> **Status: pre-alpha.** The protocol library, simulator and Pipecat serializer are tested against
> AWS's published sample events and a local Connect simulator. **It has not yet taken a real Connect
> call**: that needs an account with third-party AI agents enabled (see Phase 0 below). Measured
> latency numbers will go here once it has.

## Why

Amazon Connect can hand a live call to an external AI agent over A2A: one persistent `wss://`
connection per call carrying JSON-RPC messages and base64 16-bit PCM in both directions. Pipecat
has serializers for Genesys, Twilio and others, but none for Connect, so wiring a Pipecat bot to it
meant implementing a stateful protocol by hand. A single protocol slip (a second open audio
artifact, a missing trace, closing with 1000) makes Connect drop the call. This project does that
part once, with tests, so you write the bot and not the protocol.

## Install

```bash
pip install pipecat-amazon-connect   # not on PyPI yet; until then: pip install git+https://github.com/krish1925/pipecat-connect-a2a
```

The distribution is `pipecat-amazon-connect`; the import names are `connect_a2a` and
`pipecat_connect_a2a`.

## What's in the box

| Package | What it is |
|---|---|
| `connect_a2a` | Pipecat-free protocol library: Pydantic models for every event, response builders, the artifact/task state machine, per-turn OTLP trace builder, FRAGMENT reassembly, bearer auth. Also `connect_a2a.simulator`, which plays Connect's side of a call. |
| `pipecat_connect_a2a` | `AmazonConnectA2AFrameSerializer` for `FastAPIWebsocketTransport`; `accept_connect_call()` handshake with reconnect resume (`SessionRegistry`); `A2ATurnProcessor`; `escalate_to_human` / `end_call` tool handlers; `report_fatal_errors()` so a dead STT/LLM/TTS reaches Connect as `TASK_STATE_FAILED`. |

## Quick start

```python
registry = SessionRegistry()  # one per process; lets Connect's reconnect resume the call

call = await accept_connect_call(websocket, api_key=A2A_API_KEY, registry=registry)
if call.resumed:              # Connect reconnected: the running pipeline took this socket
    await call.wait_released()
    return
serializer = call.serializer
transport = FastAPIWebsocketTransport(
    websocket=call.websocket,  # the reconnectable wrapper, not the raw socket
    params=FastAPIWebsocketParams(
        audio_in_enabled=True,
        audio_out_enabled=True,
        serializer=serializer,
        audio_out_10ms_chunks=2,  # 20 ms chunks
    ),
)
# pipeline: input -> STT -> user agg -> LLM -> TTS -> A2ATurnProcessor(serializer) -> output
# set PipelineParams(audio_in_sample_rate=serializer.audio_in_sample_rate, ...)
escalate, end_call = make_finish_handlers(serializer)
llm.register_function("escalate_to_human", escalate)  # sends FINISH ESCALATE
worker = PipelineWorker(pipeline, processor_unusable_policy=ProcessorUnusablePolicy.END, ...)
report_fatal_errors(worker, serializer)               # dead service -> TASK_STATE_FAILED
# run the worker, then: await call.close()
```

`accept_connect_session()` is the simpler form, with no reconnect support: it returns
`(serializer, init)`, and you pass the raw socket to the transport.

Full bot: [`examples/bot.py`](examples/bot.py). Run it with `uv run --extra examples uvicorn examples.bot:app`.

## How events map

| Connect | Pipecat |
|---|---|
| `INIT_SESSION` / `CHANNEL_STATE READY` | handled in `accept_connect_session`; rates come from the negotiated audio config |
| caller audio (`audio/lpcm`) | `InputAudioRawFrame` (resampled to the pipeline rate) |
| `INTERRUPTION` | `InterruptionFrame` |
| `DTMF_INPUT_COMPLETE` | one `InputDTMFFrame` per digit |
| bot audio | `AUDIO_RESPONSE_CHUNK` artifact, one per spoken response |
| end of bot speech (`TTSStoppedFrame`) | `lastChunk`, then `TRACING_SPAN`, then terminal `statusUpdate` |
| local barge-in | `INTERRUPTION` to Connect, audio dropped with no `lastChunk`, task closed |
| `EndFrame` | `FINISH` (`COMPLETE`, or `ESCALATE` if a tool asked for it) |
| unusable processor / fatal error | `TASK_STATE_FAILED` with `424 DEPENDENCY_FAILURE` (Error branch in the flow) |
| socket drop (1005/1006/1012/1013/1014) | wait for Connect's one reconnect, then continue on the new socket |
| fatal `ERROR` from Connect (408) | stop sending; the close ends the pipeline |

The state machine enforces what makes Connect drop a call: one open audio artifact at a time,
`lastChunk` on every finished response, a trace before every terminal status, nothing after `FINISH`,
and no speech before `READY`. Never close with 1000 to end a call; the library sends `FINISH`.

## Evaluation on mock data

```bash
make eval    # 7 scenarios x 4 rate pairs through the real Pipecat transport, with a simulated Connect
```

Scenarios: single turn, barge-in, DTMF, silence prompt, escalation, completion, reconnect. Every run
is checked for protocol violations; the connector's own added latency (text in to first audio chunk
out) is about 16 ms p50 with an instant bot. That is the connector's overhead, not end-to-end latency,
which depends on your STT, LLM and TTS and still has to be measured on real calls.

## Test without Connect

```bash
make check                      # ruff, mypy --strict, pytest (includes simulator runs)
A2A_API_KEY=dev-key uv run uvicorn examples.smoke_server:app --port 8765
```

`connect_a2a.simulator.ConnectSimulator` connects to any A2A server, streams caller PCM, barges in,
presses DTMF, drops and reconnects, and records protocol violations.

```bash
make local-call                 # keyless call through the real transport, prints every turn
uv run --extra examples python scripts/local_call.py --wav me-8k.wav   # the real bot, your voice
```

Calls can be recorded (`A2A_RECORD_DIR=captures`), scrubbed (`scripts/scrub_capture.py`) and dropped
into `tests/fixtures/captures/`, where `tests/test_replay.py` replays them on every test run.

## Phase 0: try it on a real account

`examples/smoke_server.py` is a no-Pipecat server that logs every frame, answers the handshake, plays
a 3-second tone, sends one trace and FINISHes. `infra/setup.sh` creates the KMS key, secret and
`A2A_SERVER` application, the orchestration AI agent, the security profile and the agent version;
[docs/AWS_SETUP.md](docs/AWS_SETUP.md) covers the console steps (Lex bot, flow, number). AWS docs list no allowlist, but ElevenLabs' guide says third-party AI agents must be enabled
for the account and Region, so this is the step that settles access.

## Known gaps

- Reconnect resume is in-process: it works only if Connect's reconnect reaches the same process.
  Behind a load balancer, route by `contextId` or accept that a reconnect elsewhere starts over.
- The contract does not state a frame-size limit (traces over 64 KiB are sent as FRAGMENTs), the
  idle-timeout length, or whether the input rate can be counter-proposed.
- Trace attribute coverage follows the docs' samples; check Connect's informational `ERROR` events on first calls.

How a call works, step by step: [docs/HOW_IT_WORKS.md](docs/HOW_IT_WORKS.md).

Protocol reference: [AWS A2A developer guide](https://docs.aws.amazon.com/connect/latest/devguide/a2a-developer-guide.html),
[sample events](https://docs.aws.amazon.com/connect/latest/devguide/a2a-sample-events.html).

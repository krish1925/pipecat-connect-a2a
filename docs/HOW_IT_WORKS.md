# How an Amazon Connect A2A voice call works

Amazon Connect can hand a live phone call to an external agent over its agent-to-agent (A2A)
protocol. Connect keeps the phone line, routing and the flow; your agent hears the caller and talks
back over one WebSocket. This page follows one call through that socket and shows what this library
does at each step.

## The call, start to finish

```mermaid
sequenceDiagram
    participant C as Amazon Connect
    participant S as accept_connect_call
    participant P as Pipecat pipeline
    C->>S: WebSocket upgrade (Authorization: Bearer, A2A-Extensions, traceparent)
    S-->>C: 101 (echo A2A-Extensions) or 401 on a bad key
    C->>S: INIT_SESSION (contextId, audio in/out configs, finish types, history)
    S-->>C: INIT_SESSION_RESPONSE (same request id; optional output-rate counter-proposal)
    C->>S: CHANNEL_STATE READY
    S->>P: serializer + reconnectable socket, pipeline starts
    loop each turn
        C->>P: caller audio (base64 16-bit PCM, no event type)
        P-->>C: AUDIO_RESPONSE_CHUNK artifact (append, lastChunk on the final chunk)
        P-->>C: TRACING_SPAN (OTLP spans for the turn)
        P-->>C: statusUpdate TASK_STATE_COMPLETED (ends the turn's task)
    end
    C->>P: INTERRUPTION (caller barged in)
    P-->>C: INTERRUPTION, trace, COMPLETED (abandon the response: no lastChunk)
    P-->>C: statusUpdate COMPLETED + FINISH (COMPLETE or ESCALATE)
    Note over C: the flow continues: hang up, or route to a human queue
```

## The rules Connect enforces

Connect closes the call when the agent breaks one of these rules. `AgentSession` enforces them,
and the simulator's `Validator` checks them in tests.

- **One task per turn.** Each response is a task (`task-1`, `task-2`, ...). It ends with exactly
  one terminal `statusUpdate`. `TASK_STATE_COMPLETED` ends the turn only. `FAILED`, `CANCELED`
  or `REJECTED` end the whole collaboration.
- **One open audio artifact at a time.** Audio streams as `artifactUpdate` chunks:
  - The first chunk has `append: false` and the rest have `append: true`.
  - The final chunk has `lastChunk: true`. The serializer holds back one 20 ms chunk so it can
    mark the final chunk when speech ends.
  - Each chunk must play on its own and fit in one WebSocket frame.
- **A trace for every turn, sent before its status.** Each turn gets one `TRACING_SPAN` artifact
  in OTLP/JSON:
  - a root `invoke_agent` span, parented to Connect's `traceparent`;
  - `chat` spans for what the bot said;
  - `execute_tool` spans for tool calls.

  Connect can disable an endpoint that skips traces. Traces over 64 KiB are split into FRAGMENTs,
  and audio never is.
- **End with FINISH, not a close.** `FINISH` is the last status update. Closing with 1000 is not
  how a call ends, and nothing may be sent after `FINISH`.

## When the socket drops

Connect reconnects a voice call **once**. That happens after a drop with no close frame or with
code 1005, 1006, 1012, 1013 or 1014. It opens a new connection and sends a new `INIT_SESSION`
with the **same** `contextId`.

`ReconnectableWebSocket` sits between Pipecat's transport and the real socket. When the socket
drops, it waits for the replacement instead of ending the pipeline. `accept_connect_call` finds
the live call in the `SessionRegistry` and attaches the new socket. The serializer forgets the
turn that was in flight, because Connect discarded it. The LLM context, the turn counter and the
pipeline carry on.

If the call drops a second time, or Connect doesn't come back in time, the pipeline ends.
During deploys, close live calls with 1012: `SessionRegistry.close_all()` does that on shutdown.

## When something fails

| What happened | What the library does |
|---|---|
| Wrong API key | HTTP 401. Connect does not retry it. |
| STT, LLM or TTS becomes unusable | `TASK_STATE_FAILED` with 424 `DEPENDENCY_FAILURE`. The contact takes the flow's Error branch. |
| Connect sends a fatal `ERROR` (408 idle) | Stops sending. Connect's close then ends the pipeline. |
| Connect sends a malformed-trace `ERROR` (400) | Logs it and continues. |

## Mapping to Pipecat

The serializer turns Connect events into Pipecat frames:

- caller audio becomes `InputAudioRawFrame`, resampled to the pipeline rate;
- `INTERRUPTION` becomes `InterruptionFrame`;
- each DTMF digit becomes an `InputDTMFFrame`.

Going the other way:

- **Bot audio:** becomes audio artifact chunks.
- **End of a turn:** `A2ATurnProcessor` sits after TTS. When `TTSStoppedFrame` arrives, it sends
  an end-of-turn marker, and the serializer then closes the artifact, sends the trace and ends the
  task.
- **End of the call:** `EndFrame` becomes `FINISH`.

A Pipecat serializer normally returns one payload per frame, but a turn ending needs three frames
in order. So this serializer writes to the socket itself and returns `None`.

Sources: the AWS
[A2A developer guide](https://docs.aws.amazon.com/connect/latest/devguide/a2a-developer-guide.html)
and its [sample events](https://docs.aws.amazon.com/connect/latest/devguide/a2a-sample-events.html).

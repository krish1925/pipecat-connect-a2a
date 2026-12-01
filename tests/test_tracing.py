"""Trace output: golden structure, truncation, and FRAGMENT splitting of oversized traces."""

import json
from pathlib import Path
from typing import Any

from pipecat.frames.frames import OutputTransportMessageFrame

from connect_a2a.tracing import ToolCall, TraceConfig, TraceContext, TurnRecord, build_turn_otlp
from pipecat_connect_a2a.serializer import MSG_END_TURN
from tests.test_serializer import _check, audio, make

GOLDEN = Path(__file__).parent / "golden"
CTX = TraceContext.from_headers("00-550e8400e29b41d4a716446655440000-6ba7b8109dad11d1-01")


def _normalize(obj: Any) -> Any:
    """Replace ids and timestamps so the structure can be compared."""
    if isinstance(obj, dict):
        out = {}
        for k, v in obj.items():
            if k in ("spanId", "parentSpanId") and v != CTX.parent_span_id:
                out[k] = "<span>"
            elif k.endswith("UnixNano"):
                out[k] = "<ns>"
            else:
                out[k] = _normalize(v)
        return out
    if isinstance(obj, list):
        return [_normalize(x) for x in obj]
    return obj


def _turn(*, tools: bool = False, interrupted: bool = False) -> TurnRecord:
    t = TurnRecord(started_ns=1_000)
    t.add_user_input("what is my balance", at_ns=2_000)
    t.first_audio_ns = 3_000
    t.add_output("Your balance is ten dollars.", at_ns=4_000)
    t.input_tokens, t.output_tokens = 120, 12
    if tools:
        t.tools.append(
            ToolCall(
                name="get_balance",
                tool_id="call-1",
                arguments={"account": "ACCT-0001"},
                started_ns=2_500,
                result={"balance": 10},
                ended_ns=2_900,
            )
        )
    t.interrupted = interrupted
    return t


def _golden(name: str, otlp: dict[str, Any]) -> None:
    path = GOLDEN / f"{name}.json"
    got = _normalize(otlp)
    if not path.exists():  # first run writes the file; review it, then commit
        path.write_text(json.dumps(got, indent=1) + "\n")
    assert got == json.loads(path.read_text())


def test_golden_basic_turn() -> None:
    cfg = TraceConfig(agent_name="billing", model="gpt-4.1")
    _golden("turn_basic", build_turn_otlp(_turn(), CTX, cfg, ended_ns=5_000))


def test_golden_turn_with_tool() -> None:
    cfg = TraceConfig(agent_name="billing", model="gpt-4.1")
    _golden("turn_tools", build_turn_otlp(_turn(tools=True), CTX, cfg, ended_ns=5_000))


def test_golden_interrupted_turn() -> None:
    cfg = TraceConfig(agent_name="billing", model="gpt-4.1")
    _golden("turn_interrupted", build_turn_otlp(_turn(interrupted=True), CTX, cfg, ended_ns=5_000))


def test_root_span_is_child_of_connect_span() -> None:
    otlp = build_turn_otlp(_turn(), CTX, TraceConfig(), ended_ns=5_000)
    root = otlp["resourceSpans"][0]["scopeSpans"][0]["spans"][0]
    assert root["traceId"] == CTX.trace_id
    assert root["parentSpanId"] == CTX.parent_span_id
    assert root["kind"] == 2


def test_long_content_is_truncated() -> None:
    t = _turn()
    t.add_output("x" * 50_000, at_ns=4_500)
    otlp = build_turn_otlp(t, CTX, TraceConfig(max_content_chars=1000), ended_ns=5_000)
    text = json.dumps(otlp)
    assert "x" * 1001 not in text
    assert "[truncated]" in text


async def test_oversized_trace_goes_out_as_fragments() -> None:
    ser, sent = await make()
    ser._params = ser._params.model_copy(update={"max_frame_chars": 2000})
    ser._params.trace.max_content_chars = 0  # no truncation: force a big trace
    for _ in range(3):
        await ser.serialize(audio())
    ser.turn.add_output("y" * 20_000)
    await ser.serialize(OutputTransportMessageFrame(message={"a2a": MSG_END_TURN}))
    ser._params.trace.max_content_chars = 8192
    rec = _check(sent)
    assert rec.violations == []
    assert rec.fragments > 1
    assert all(len(json.dumps(f)) < 4000 for f in sent if "artifactUpdate" not in f["result"])
    assert sent[-1]["result"]["statusUpdate"]["status"]["state"] == "TASK_STATE_COMPLETED"

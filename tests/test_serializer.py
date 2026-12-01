import asyncio
import base64
import json

from pipecat.frames.frames import (
    EndFrame,
    InputAudioRawFrame,
    InputDTMFFrame,
    InterruptionFrame,
    OutputAudioRawFrame,
    OutputTransportMessageFrame,
)

from connect_a2a import FinishType
from connect_a2a.simulator import CallRecord, Validator
from pipecat_connect_a2a import AmazonConnectA2AFrameSerializer
from pipecat_connect_a2a.serializer import MSG_END_TURN
from tests.fixtures import aws_samples as S


async def make():
    sent: list[dict] = []

    async def send(text: str) -> None:
        sent.append(json.loads(text))

    params = AmazonConnectA2AFrameSerializer.InputParams(
        audio_in_sample_rate=8000, audio_out_sample_rate=16000
    )
    ser = AmazonConnectA2AFrameSerializer(
        context_id=S.CTX, send=send, params=params, supported_finish_types=["COMPLETE", "ESCALATE"]
    )
    ser._sample_rate = 16000  # what setup() records from the pipeline
    return ser, sent


def audio(n: int = 320) -> OutputAudioRawFrame:
    return OutputAudioRawFrame(audio=b"\x01\x00" * n, sample_rate=16000, num_channels=1)


async def test_turn_end_to_end_is_valid():
    ser, sent = await make()
    for _ in range(3):
        await ser.serialize(audio())
    await ser.serialize(OutputTransportMessageFrame(message={"a2a": MSG_END_TURN}))
    await ser.serialize(EndFrame())
    rec = CallRecord()
    v = Validator(rec)
    for f in sent:
        v.check(f)
    assert rec.violations == []
    assert rec.finish == {"type": "COMPLETE"}
    assert len(rec.audio) == 3 * 640


async def test_barge_in_then_new_response_is_valid():
    ser, sent = await make()
    await ser.serialize(audio())
    await ser.serialize(audio())
    await ser.serialize(InterruptionFrame())  # local VAD barge-in -> INTERRUPTION to Connect
    await ser.serialize(audio())
    await ser.serialize(OutputTransportMessageFrame(message={"a2a": MSG_END_TURN}))
    rec = CallRecord()
    v = Validator(rec)
    for f in sent:
        v.check(f)
    assert rec.violations == []
    kinds = [next(iter(f["result"])) for f in sent]
    assert "message" in kinds  # the INTERRUPTION


async def test_remote_interruption_is_echoed_and_closes_the_artifact():
    ser, sent = await make()
    await ser.serialize(audio())
    frame = await ser.deserialize(json.dumps(S.INTERRUPTION))
    assert isinstance(frame, InterruptionFrame)
    before = len(sent)
    await ser.serialize(frame)
    new = sent[before:]
    assert new[0]["result"]["message"]["metadata"][S.KEY] == "INTERRUPTION"
    assert next(iter(new[-1]["result"])) == "statusUpdate"


async def test_escalation_sends_finish_escalate():
    ser, sent = await make()
    await ser.serialize(audio())
    ser.request_finish(FinishType.ESCALATE, "caller asked for a human")
    await ser.serialize(EndFrame())
    last = sent[-1]["result"]["statusUpdate"]["status"]["message"]["parts"][0]["data"]["finish"]
    assert last == {"type": "ESCALATE", "reason": "caller asked for a human"}


async def test_inbound_audio_resampled_and_dtmf_queued():
    ser, _ = await make()
    pcm = b"\x00\x01" * 160  # 20 ms at 8 kHz
    f = await ser.deserialize(json.dumps(S.audio_input(1, base64.b64encode(pcm).decode())))
    assert isinstance(f, InputAudioRawFrame) and f.sample_rate == 16000
    assert 600 <= len(f.audio) <= 680  # ~20 ms at 16 kHz

    first = await ser.deserialize(json.dumps(S.DTMF))  # "1234"
    assert isinstance(first, InputDTMFFrame) and first.button.value == "1"
    rest = [await ser.deserialize(json.dumps(S.SILENCE)) for _ in range(3)]
    assert [r.button.value for r in rest if isinstance(r, InputDTMFFrame)] == ["2", "3", "4"]


def _check(sent: list[dict]) -> CallRecord:
    rec = CallRecord()
    v = Validator(rec)
    for f in sent:
        v.check(f)
    return rec


async def test_fail_mid_response_closes_audio_traces_and_stops():
    ser, sent = await make()
    for _ in range(3):
        await ser.serialize(audio())
    await ser.fail("tts down")
    n = len(sent)
    await ser.serialize(audio())
    await ser.serialize(EndFrame())
    assert len(sent) == n, "nothing may follow a FAILED status"
    rec = _check(sent)
    assert rec.violations == []
    assert rec.failed == {
        "errorCode": 424,
        "errorReason": "tts down",
        "errorCategory": "DEPENDENCY_FAILURE",
    }
    assert sent[-1]["result"]["statusUpdate"]["status"]["state"] == "TASK_STATE_FAILED"


async def test_fatal_connect_error_stops_all_output():
    ser, sent = await make()
    await ser.serialize(audio())
    err = {
        "jsonrpc": "2.0",
        "method": "SendMessage",
        "id": "e1",
        "params": {
            "message": {
                "messageId": "m-e1",
                "contextId": S.CTX,
                "role": "ROLE_USER",
                "parts": [
                    {
                        "data": {
                            "error": {
                                "errorCode": 408,
                                "errorReason": "idle",
                                "errorCategory": "TIMEOUT",
                            }
                        },
                        "mediaType": "application/json",
                    }
                ],
                "metadata": {"https://docs.aws.amazon.com/connect/a2a/ext/v1/eventType": "ERROR"},
            }
        },
    }
    errors: list = []

    @ser.event_handler("on_connect_error")
    async def _e(_s, e):  # type: ignore[no-untyped-def]
        errors.append(e)

    await ser.deserialize(json.dumps(err))
    await asyncio.sleep(0.05)  # event handlers run as tasks
    n = len(sent)
    await ser.serialize(audio())
    await ser.serialize(EndFrame())
    assert len(sent) == n
    assert errors and errors[0].error_code == 408

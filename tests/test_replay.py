"""Replay recorded calls: Connect's frames must parse, ours must pass the validator.

Real captures go in tests/fixtures/captures/ after scripts/scrub_capture.py.
``synthetic-sim.jsonl`` was recorded from the simulator so this runs before any
real call exists; regenerate it with ``uv run python -m tests.test_replay``.
"""

import asyncio
import json
import shutil
import sys
from pathlib import Path

import pytest

from connect_a2a.capture import read_capture, restore_audio
from connect_a2a.events import UnknownEvent, parse_event
from connect_a2a.simulator import CallRecord, ConnectSimulator, Validator

CAPTURES = Path(__file__).parent / "fixtures" / "captures"
FILES = sorted(CAPTURES.glob("*.jsonl"))


@pytest.mark.parametrize("path", FILES, ids=[p.name for p in FILES])
def test_capture_replays_clean(path: Path) -> None:
    _meta, frames = read_capture(path)
    assert frames, "empty capture"
    unknown = []
    rec = CallRecord()
    v = Validator(rec)
    for f in frames:
        frame = restore_audio(f["frame"])
        if f["dir"] == "in":
            ev = parse_event(frame)  # raises ProtocolError on anything malformed
            if isinstance(ev, UnknownEvent):
                unknown.append(ev.event_type)
        else:
            v.check(frame)
    assert not unknown, f"events the parser does not know: {unknown}"
    assert not rec.violations, rec.violations


def test_scrubber_removes_identifiers_and_is_idempotent() -> None:
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "scripts"))
    from scrub_capture import scrub

    raw = (
        '{"contactArn":"arn:aws:connect:us-east-1:987654321098:instance/'
        '1b2c3d4e-1111-2222-3333-444455556666/contact/9f8e7d6c-aaaa-bbbb-cccc-ddddeeeeffff",'
        '"customerAddress":"+14155550123","email":"jane.doe@corp.com",'
        '"authorization":"Bearer sk-live-abc123"}'
    )
    once = scrub(raw)
    for secret in ("987654321098", "1b2c3d4e", "9f8e7d6c", "+14155550123", "jane.doe", "sk-live"):
        assert secret not in once
    assert scrub(once) == once


async def _record(dest: Path) -> None:
    from tests.helpers import KEY, build_app, serve

    tmp = dest.parent / "_rec"
    shutil.rmtree(tmp, ignore_errors=True)
    async with serve(build_app(capture_dir=tmp)) as url:
        sim = ConnectSimulator(url, api_key=KEY, realtime=False)
        await sim.connect()
        await sim.send_text("hello")
        await sim.wait_for(lambda r: any("statusUpdate" in f["result"] for f in r.frames))
        await sim.send_text("give me a long answer")
        await sim.wait_for(lambda r: len(r.audio) > 8000)
        await sim.barge_in()
        await sim.dtmf("12#")
        await sim.send_silence(0.1)
        await sim.send_text("<EMPTY_USER_INPUT>")
        await sim.send_text("ok bye")
        await sim.wait_finish()
        await sim.close(1000)
        await asyncio.sleep(0.3)
    (only,) = tmp.glob("*.jsonl")
    lines = only.read_text().splitlines()
    # keep the call short: drop most caller-audio frames (they are all alike)
    kept, audio_in = [], 0
    for line in lines:
        obj = json.loads(line)
        frame = obj.get("frame") or {}
        parts = (frame.get("params") or {}).get("message", {}).get("parts", [])
        if obj.get("dir") == "in" and parts and parts[0].get("mediaType") == "audio/lpcm":
            audio_in += 1
            if audio_in > 3:
                continue
        kept.append(line)
    dest.write_text("\n".join(kept) + "\n")
    shutil.rmtree(tmp)


async def test_capture_of_live_pipeline_replays_clean(tmp_path: Path) -> None:
    dest = tmp_path / "call.jsonl"
    await _record(dest)
    test_capture_replays_clean(dest)
    meta, frames = read_capture(dest)
    dirs = {f["dir"] for f in frames}
    assert dirs == {"in", "out"}
    first_in = next(f for f in frames if f["dir"] == "in")
    assert "initSession" in json.dumps(first_in["frame"]), "handshake must be captured"


if __name__ == "__main__":
    asyncio.run(_record(CAPTURES / "synthetic-sim.jsonl"))
    print("wrote", CAPTURES / "synthetic-sim.jsonl")

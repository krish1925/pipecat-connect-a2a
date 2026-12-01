"""Call a bot locally with the simulator playing Amazon Connect. No AWS needed.

    # no API keys: scripted bot, text turns
    uv run python scripts/local_call.py --scripted --say hello --say "a long one" --say bye

    # the real example bot (needs DEEPGRAM/OPENAI/CARTESIA keys), your voice from a WAV
    uv run --extra examples python scripts/local_call.py --wav question-8k.wav --listen 8

Writes the bot's audio to bot_reply.wav and prints each turn, its latency and any
protocol violation. The WAV must be 16-bit mono at --in-rate (default 8000 Hz).
"""

import argparse
import asyncio
import os
import sys
import time
import wave
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from loguru import logger  # noqa: E402

from connect_a2a.constants import EVENT_TYPE_KEY  # noqa: E402
from connect_a2a.simulator import ConnectSimulator, read_wav_pcm  # noqa: E402


def _summary(sim: ConnectSimulator, t0: float) -> None:
    print("\nframes from the bot:")
    for f, t in zip(sim.rec.frames, sim.rec.times, strict=False):
        res = f.get("result", {})
        if "artifactUpdate" in res:
            u = res["artifactUpdate"]
            etype = u["artifact"].get("metadata", {}).get(EVENT_TYPE_KEY)
            if etype == "AUDIO_RESPONSE_CHUNK" and u["append"] and not u["lastChunk"]:
                continue  # one line per audio artifact, not per chunk
            flag = " (last)" if u["lastChunk"] else ""
            print(f"  {1000 * (t - t0):8.0f} ms  {etype:22} {u['taskId']}{flag}")
        elif "statusUpdate" in res:
            st = res["statusUpdate"]["status"]
            msg = st.get("message") or {}
            etype = (msg.get("metadata") or {}).get(EVENT_TYPE_KEY, "")
            print(f"  {1000 * (t - t0):8.0f} ms  STATUS {st['state']} {etype}")
        elif "message" in res:
            etype = (res["message"].get("metadata") or {}).get(EVENT_TYPE_KEY)
            print(f"  {1000 * (t - t0):8.0f} ms  {etype}")
    for text, sent in sim.sent_at.items():
        later = [
            t
            for f, t in zip(sim.rec.frames, sim.rec.times, strict=False)
            if t >= sent and "artifactUpdate" in f.get("result", {})
        ]
        if later:
            print(f"latency {text!r}: {1000 * (later[0] - sent):.0f} ms to first frame")
    print(f"\nviolations: {[f'{v.rule}: {v.detail}' for v in sim.rec.violations] or 'none'}")
    print(f"finish: {sim.rec.finish}  failed: {sim.rec.failed}")


async def main(a: argparse.Namespace) -> int:
    if a.scripted:
        from tests.helpers import KEY, build_app, serve

        app, key = build_app(), KEY
    else:
        os.environ.setdefault("A2A_API_KEY", "local-key")
        from examples.bot import app  # type: ignore[no-redef]
        from tests.helpers import serve

        key = os.environ["A2A_API_KEY"]

    async with serve(app) as url:
        sim = ConnectSimulator(url, api_key=key, in_rate=a.in_rate, out_rate=a.out_rate)
        t0 = time.monotonic()
        await sim.connect()
        if a.wav:
            await sim.send_audio(read_wav_pcm(a.wav, a.in_rate))
            await sim.send_silence(1.0)  # let VAD notice the end of speech
        for text in a.say:
            n = sum("statusUpdate" in f.get("result", {}) for f in sim.rec.frames)
            await sim.send_text(text)
            await sim.wait_for(
                lambda r, n=n: (
                    sum("statusUpdate" in f.get("result", {}) for f in r.frames) > n
                    or r.finish is not None
                ),
                a.listen,
            )
            await asyncio.sleep(0.2)
        if a.wav and not a.say:
            end = time.monotonic() + a.listen
            while time.monotonic() < end and sim.rec.finish is None:
                await sim.send_silence(0.2)
        await sim.close(1000)

    with wave.open(a.out, "wb") as w:
        w.setnchannels(1)
        w.setsampwidth(2)
        w.setframerate(a.out_rate)
        w.writeframes(bytes(sim.rec.audio))
    _summary(sim, t0)
    print(f"bot audio: {len(sim.rec.audio) / 2 / a.out_rate:.1f} s -> {a.out}")
    return 1 if sim.rec.violations else 0


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    ap.add_argument("--scripted", action="store_true", help="use the keyless scripted test bot")
    ap.add_argument("--wav", help="caller audio, 16-bit mono at --in-rate")
    ap.add_argument("--say", action="append", default=[], help="caller text turn (repeatable)")
    ap.add_argument("--in-rate", type=int, default=8000, choices=[8000, 16000, 24000])
    ap.add_argument("--out-rate", type=int, default=16000, choices=[8000, 16000, 24000])
    ap.add_argument("--listen", type=float, default=10.0, help="seconds to wait per turn")
    ap.add_argument("--out", default="bot_reply.wav")
    ap.add_argument("-v", "--verbose", action="store_true")
    args = ap.parse_args()
    if not args.verbose:
        logger.remove()
        logger.add(sys.stderr, level="WARNING")
    if not (args.wav or args.say):
        ap.error("give --wav and/or --say")
    sys.exit(asyncio.run(main(args)))

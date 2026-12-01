"""Record every frame of a call to JSONL, so real Connect traffic becomes test fixtures.

Each line: ``{"t_ms": <ms since start>, "dir": "in"|"out", "frame": <parsed JSON or raw text>}``
plus a first ``{"meta": {...}}`` line with the upgrade headers (Authorization removed).
Audio payloads are replaced by ``{"bytes": n, "sha1": ...}`` unless ``keep_audio``.
Run ``scripts/scrub_capture.py`` before committing a capture.
"""

import base64
import hashlib
import json
import time
from pathlib import Path
from typing import Any, TextIO

_SENSITIVE_HEADERS = {"authorization", "cookie", "x-api-key"}


def _strip_audio(obj: Any) -> Any:
    if isinstance(obj, dict):
        if obj.get("mediaType") == "audio/lpcm" and isinstance(obj.get("raw"), str):
            try:
                pcm = base64.b64decode(obj["raw"])
            except ValueError:
                pcm = obj["raw"].encode()
            return {
                **obj,
                "raw": {"bytes": len(pcm), "sha1": hashlib.sha1(pcm).hexdigest()[:12]},
            }
        return {k: _strip_audio(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_strip_audio(x) for x in obj]
    return obj


class CaptureWriter:
    def __init__(
        self,
        path: str | Path,
        *,
        headers: dict[str, str] | None = None,
        keep_audio: bool = False,
    ) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._f: TextIO | None = self.path.open("w")
        self._t0 = time.monotonic()
        self._keep_audio = keep_audio
        meta = {
            "headers": {
                k.lower(): v
                for k, v in (headers or {}).items()
                if k.lower() not in _SENSITIVE_HEADERS
            }
        }
        self._write({"meta": meta})

    def _write(self, obj: dict[str, Any]) -> None:
        if self._f is None:
            return
        self._f.write(json.dumps(obj, separators=(",", ":")) + "\n")
        self._f.flush()

    def record(self, direction: str, data: str | bytes | dict[str, Any]) -> None:
        frame: Any = data
        if isinstance(data, (str, bytes)):
            try:
                frame = json.loads(data)
            except ValueError:
                frame = data.decode(errors="replace") if isinstance(data, bytes) else data
        if not self._keep_audio:
            frame = _strip_audio(frame)
        self._write(
            {
                "t_ms": round((time.monotonic() - self._t0) * 1000, 1),
                "dir": direction,
                "frame": frame,
            }
        )

    def close(self) -> None:
        if self._f is not None:
            self._f.close()
            self._f = None


def read_capture(path: str | Path) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """Return (meta, frames) from a capture file."""
    meta: dict[str, Any] = {}
    frames: list[dict[str, Any]] = []
    for line in Path(path).read_text().splitlines():
        if not line.strip():
            continue
        obj = json.loads(line)
        if "meta" in obj:
            meta = obj["meta"]
        else:
            frames.append(obj)
    return meta, frames


def restore_audio(obj: Any) -> Any:
    """Undo audio stripping with silence of the recorded length, so frames parse again."""
    if isinstance(obj, dict):
        raw = obj.get("raw")
        if obj.get("mediaType") == "audio/lpcm" and isinstance(raw, dict) and "bytes" in raw:
            return {**obj, "raw": base64.b64encode(b"\0" * int(raw["bytes"])).decode()}
        return {k: restore_audio(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [restore_audio(x) for x in obj]
    return obj

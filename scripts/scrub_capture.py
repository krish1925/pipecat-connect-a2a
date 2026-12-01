"""Replace account ids, ARNs, contact ids, phone numbers and emails in a capture.

    uv run python scripts/scrub_capture.py captures/call.jsonl tests/fixtures/captures/call.jsonl

Idempotent: values it produced are left alone on a second run. Review the output
before committing it; the scrubber covers known shapes, not every possible secret.
"""

import hashlib
import re
import sys
from pathlib import Path

FAKE_ACCOUNT = "123456789012"
FAKE_UUID_PREFIX = "00000000-0000-4000-8000-"

_ACCOUNT = re.compile(r"(?<=:)\d{12}(?=:)")
_UUID = re.compile(r"\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b", re.I)
_PHONE = re.compile(r"\+\d{10,15}\b")
_EMAIL = re.compile(r"\b[\w.+-]+@[\w-]+(\.[\w-]+)+\b")
_BEARER = re.compile(r"(?i)(bearer\s+)[\w.~+/=-]+")


def _h(value: str, n: int) -> str:
    return hashlib.sha1(value.encode()).hexdigest()[:n]


def _uuid(m: re.Match[str]) -> str:
    v = m.group(0)
    return v if v.startswith(FAKE_UUID_PREFIX) else FAKE_UUID_PREFIX + _h(v.lower(), 12)


def _phone(m: re.Match[str]) -> str:
    v = m.group(0)
    if v.startswith("+1555"):
        return v
    return "+1555010" + str(int(_h(v, 8), 16) % 10000).zfill(4)


def _email(m: re.Match[str]) -> str:
    v = m.group(0)
    return v if v.endswith("example.test") else f"user-{_h(v, 6)}@example.test"


def scrub(text: str) -> str:
    text = _ACCOUNT.sub(FAKE_ACCOUNT, text)
    text = _UUID.sub(_uuid, text)
    text = _PHONE.sub(_phone, text)
    text = _EMAIL.sub(_email, text)
    text = _BEARER.sub(r"\1<redacted>", text)
    return text


def main(argv: list[str]) -> int:
    if len(argv) != 3:
        print(__doc__)
        return 2
    src, dst = Path(argv[1]), Path(argv[2])
    dst.parent.mkdir(parents=True, exist_ok=True)
    dst.write_text(scrub(src.read_text()))
    print(f"scrubbed {src} -> {dst}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))

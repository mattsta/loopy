#!/usr/bin/env python3
"""Compare what loopyIoUring.{c,h} write down of io_uring with the kernel's header.

They write it down because the machine that builds may have older headers than the
kernel that runs.  A name this machine's header does not know yet is not judged.
Exits 1 on a difference, and 77 (skipped) without the header.
"""

import re
import sys
from pathlib import Path

HEADER = Path(sys.argv[1] if len(sys.argv) > 1 else "/usr/include/linux/io_uring.h")
SOURCE = Path(__file__).resolve().parent.parent / "src"


def without_comments(text: str) -> str:
    return re.sub(r"/\*.*?\*/", "", text, flags=re.DOTALL)


def number(value: str, known: dict[str, int]) -> int | None:
    """What a C constant expression of shifts, ors and names comes to."""
    value = re.sub(r"\b(0x[0-9a-fA-F]+|\d+)[uUlL]*\b", r"\1", value.strip())
    words = re.findall(r"[A-Za-z_]\w*", re.sub(r"0x[0-9a-fA-F]+", "", value))
    if not value or not re.fullmatch(r"[\w\s()<|~]+", value) or any(word not in known for word in words):
        return None
    return eval(value, {"__builtins__": {}}, dict(known)) & 0xFFFFFFFFFFFFFFFF  # noqa: S307 - the pattern above


def enumerators(text: str, known: dict[str, int]) -> dict[str, int]:
    found: dict[str, int] = {}
    for body in re.findall(r"\benum\b[^{;]*\{(.*?)\}", text, flags=re.DOTALL):
        following: int | None = 0
        for item in body.split(","):
            name, _, value = item.partition("=")
            if not name.strip():
                continue
            here = number(value, {**known, **found}) if value.strip() else following
            if here is None:
                following = None
                continue
            found[name.strip()] = here
            following = here + 1
    return found


def defines(text: str, known: dict[str, int]) -> dict[str, int]:
    found: dict[str, int] = {}
    for name, value in re.findall(r"^[ \t]*#[ \t]*define[ \t]+(\w+)[ \t]+(.+)$", text, flags=re.MULTILINE):
        here = number(value, {**known, **found})
        if here is not None:
            found[name] = here
    return found


def main() -> int:
    if not HEADER.exists():
        print(f"no {HEADER} here")
        return 77
    text = without_comments(HEADER.read_text())
    kernel = enumerators(text, {})
    kernel |= defines(text, kernel)
    kernel |= enumerators(text, kernel)
    ours: dict[str, int] = {}
    for name in ("loopyIoUring.h", "loopyIoUring.c"):
        source = without_comments((SOURCE / name).read_text())
        ours |= {**enumerators(source, {}), **defines(source, {})}
    judged = wrong = 0
    for name, value in ours.items():
        theirs = re.sub(r"^LOOPY_IOURING_", "IORING_OP_", name)
        if theirs not in kernel:
            continue
        judged += 1
        if kernel[theirs] != value:
            wrong += 1
            print(f"{name} is {value}; the kernel's {theirs} is {kernel[theirs]}")
    print(f"{judged} constants compared with {HEADER}, {wrong} wrong")
    return 1 if wrong or judged < 40 else 0


if __name__ == "__main__":
    sys.exit(main())

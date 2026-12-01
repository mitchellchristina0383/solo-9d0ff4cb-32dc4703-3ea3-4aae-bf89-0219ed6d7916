#!/usr/bin/env python3
"""Generate the two deterministic 128 KiB sample files used by the drill."""
import os
import sys

SIZE = 128 * 1024


def make(path: str, seed: int) -> None:
    # Deterministic, high-entropy-ish content (LCG), so a byte-level compare
    # after resume is meaningful.
    state = seed
    buf = bytearray(SIZE)
    for i in range(SIZE):
        state = (state * 1103515245 + 12345) & 0x7FFFFFFF
        buf[i] = state >> 16 & 0xFF
    with open(path, "wb") as fh:
        fh.write(buf)


def main() -> int:
    out = sys.argv[1] if len(sys.argv) > 1 else "/data/samples"
    os.makedirs(out, exist_ok=True)
    make(os.path.join(out, "sample1.bin"), 20261201)
    make(os.path.join(out, "sample2.bin"), 42424242)
    for name in ("sample1.bin", "sample2.bin"):
        p = os.path.join(out, name)
        print(f"{p} {os.path.getsize(p)} bytes")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

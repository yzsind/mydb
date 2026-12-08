#!/usr/bin/env python3
"""Regenerate the UCA 4 primary table from the official Unicode allkeys file.

Usage: python3 scripts/generate_uca4_weights.py /path/to/allkeys-4.0.0.txt
Source: https://www.unicode.org/Public/UCA/4.0.0/allkeys-4.0.0.txt
Network-free, deterministic; MySQL's legacy unicode_ci has BMP-only tables.
"""
from pathlib import Path
import re
import struct
import sys

source = Path(sys.argv[1]).read_text()
if "@version 4.0.0" not in source:
    raise SystemExit("Expected Unicode 4.0.0 allkeys")
entries = []
for line in source.splitlines():
    line = line.split("#", 1)[0].strip()
    if ";" not in line or line.startswith("@"):
        continue
    points, weights = line.split(";", 1)
    points = points.split()
    if len(points) != 1 or int(points[0], 16) > 0xFFFF:
        continue
    primary = [int(w, 16) for w in re.findall(r"\[[.*]([0-9A-F]+)\.", weights)]
    entries.append((int(points[0], 16), [w for w in primary if w]))
entries.sort()
packed = bytearray()
weights = []
for point, primary in entries:
    packed.extend(struct.pack("<IIH", point, len(weights), len(primary)))
    weights.extend(primary)
packed.extend(b"".join(struct.pack("<H", w) for w in weights))
root = Path(__file__).resolve().parent.parent
(root / "crates/wodenbase-charset/src/charset_uca4_primary.bin").write_bytes(packed)
module = root / "crates/wodenbase-charset/src/charset_uca4.rs"
module.write_text(re.sub(r"const COUNT: usize = \d+;", f"const COUNT: usize = {len(entries)};", module.read_text()))

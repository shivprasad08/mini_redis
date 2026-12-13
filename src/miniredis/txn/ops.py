"""Wire/disk encoding of a transaction's operations (JSON, binary-safe)."""

from __future__ import annotations

import base64
import json

TXN_OPS = ("SET", "DEL")


def encode_ops(ops: list[tuple[str, bytes, bytes]]) -> bytes:
    return json.dumps(
        [
            {"op": op, "k": base64.b64encode(k).decode("ascii"), "v": base64.b64encode(v).decode("ascii")}
            for op, k, v in ops
        ],
        sort_keys=True,
        separators=(",", ":"),
    ).encode("ascii")


def decode_ops(data: bytes) -> list[tuple[str, bytes, bytes]]:
    ops = []
    for item in json.loads(data.decode("ascii")):
        if item["op"] not in TXN_OPS:
            raise ValueError(f"unsupported transaction operation {item['op']!r}")
        ops.append((item["op"], base64.b64decode(item["k"]), base64.b64decode(item["v"])))
    return ops

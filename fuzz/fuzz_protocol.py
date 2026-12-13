"""Atheris fuzz target for the RESP parser (Linux; run by the nightly workflow).

    pip install atheris
    python fuzz/fuzz_protocol.py -max_total_time=600 fuzz/corpus

The input is split into chunks at fuzzer-chosen points and fed to CommandParser,
parsed as client commands or as server replies. The only exception allowed is
ProtocolError. RecursionError from deeply nested arrays is known (P3 item (n),
docs/chaos/baseline_report.md) and tolerated unless FUZZ_STRICT=1, so the fuzzer
keeps looking for other defects.
"""

from __future__ import annotations

import os
import sys

import atheris

with atheris.instrument_imports():
    from miniredis.protocol import CommandParser, ProtocolError

KNOWN: tuple[type[BaseException], ...] = () if os.environ.get("FUZZ_STRICT") == "1" else (RecursionError,)


def test_one_input(data: bytes) -> None:
    fdp = atheris.FuzzedDataProvider(data)
    as_reply = fdp.ConsumeBool()
    cuts = sorted(fdp.ConsumeIntInRange(0, 64) for _ in range(fdp.ConsumeIntInRange(0, 6)))
    payload = fdp.ConsumeBytes(fdp.remaining_bytes())
    parser = CommandParser()
    edges = [0, *(min(c, len(payload)) for c in cuts), len(payload)]
    try:
        for start, end in zip(edges, edges[1:], strict=False):
            parser.feed(payload[start:end])
            for _ in range(64):  # drain pipelined messages
                if as_reply:
                    if parser.try_parse_response() is CommandParser._INCOMPLETE:
                        break
                elif parser.try_parse() is None:
                    break
    except ProtocolError:
        return
    except KNOWN:
        return


def main() -> None:
    atheris.Setup(sys.argv, test_one_input)
    atheris.Fuzz()


if __name__ == "__main__":
    main()

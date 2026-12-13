"""Generate the gRPC Python stubs for every ``.proto`` under ``src/miniredis/**/proto/``.

This is the single implementation of stub generation. It is used by:

* the setuptools ``build_py`` hook in ``setup.py`` (so ``pip install`` works on a fresh clone),
* ``python scripts/gen_proto.py`` and ``python scripts/dev.py proto`` (manual regeneration),
* ``scripts/gen_proto.sh`` (thin POSIX wrapper).

Output goes next to each ``.proto`` file (``*_pb2.py``, ``*_pb2_grpc.py``); those files are
gitignored.
"""

from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def find_protos(src_dir: Path) -> list[Path]:
    """Every ``.proto`` file inside a ``proto`` directory of the ``miniredis`` package."""
    return sorted(p for p in (src_dir / "miniredis").rglob("*.proto") if p.parent.name == "proto")


def generate(src_dir: Path | None = None) -> list[Path]:
    """Run ``grpc_tools.protoc`` on every proto; return the protos compiled.

    Raises ``RuntimeError`` if protoc reports an error.
    """
    from importlib import resources

    from grpc_tools import protoc

    src = (src_dir or ROOT / "src").resolve()
    protos = find_protos(src)
    if not protos:
        raise RuntimeError(f"no .proto files found under {src / 'miniredis'}")
    well_known = str(resources.files("grpc_tools") / "_proto")
    # Paths relative to the include root keep the generated imports package-qualified
    # (``from miniredis.x.proto import y_pb2``).
    rel = [p.relative_to(src).as_posix() for p in protos]
    args = [
        "grpc_tools.protoc",
        f"-I{src}",
        f"-I{well_known}",
        f"--python_out={src}",
        f"--grpc_python_out={src}",
        *[str(src / r) for r in rel],
    ]
    code = protoc.main(args)
    if code != 0:
        raise RuntimeError(f"grpc_tools.protoc failed with exit code {code}")
    return protos


def main() -> int:
    print("Generating gRPC code...")
    for proto in generate():
        print(f"  {proto.relative_to(ROOT).as_posix()}")
    print("Done.")
    return 0


if __name__ == "__main__":
    sys.exit(main())

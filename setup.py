"""setuptools shim: only adds a ``build_py`` hook that generates the gRPC stubs.

All project metadata lives in ``pyproject.toml``. The hook runs for wheel builds
(``pip wheel .``, ``python -m build``) and for PEP 660 editable installs
(``pip install -e .``), so a fresh clone never needs a manual protoc step.
Generation itself lives in ``scripts/gen_proto.py``.
"""

from __future__ import annotations

import importlib.util
from pathlib import Path

from setuptools import setup
from setuptools.command.build_py import build_py

HERE = Path(__file__).resolve().parent


def _generate_protos() -> None:
    spec = importlib.util.spec_from_file_location("_miniredis_gen_proto", HERE / "scripts" / "gen_proto.py")
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    module.generate(HERE / "src")


class BuildPyWithProto(build_py):
    """Generate ``*_pb2.py`` / ``*_pb2_grpc.py`` into ``src/`` before the normal build_py."""

    def run(self) -> None:
        _generate_protos()
        super().run()


setup(cmdclass={"build_py": BuildPyWithProto})

FROM python:3.11-slim

WORKDIR /app

# Everything the package build needs: metadata, the setup.py build hook and the script
# it runs, and the sources with their .proto files.
COPY pyproject.toml setup.py README.md ./
COPY scripts/gen_proto.py ./scripts/gen_proto.py
COPY src/ ./src/

# Non-editable install. The setup.py build_py hook generates the gRPC stubs during the
# wheel build (grpcio-tools is the pinned [build-system] requirement, installed in pip's
# isolated build environment), so the installed package ships them; there is no
# separate protoc step. Runtime grpcio/protobuf come from the project dependencies.
RUN pip install --no-cache-dir .

# Expose default TCP server port and gRPC replication/election port
EXPOSE 6380 6381

# Default entrypoint runs miniredis.server with CLI arguments
ENTRYPOINT ["python", "-m", "miniredis.server"]
CMD []

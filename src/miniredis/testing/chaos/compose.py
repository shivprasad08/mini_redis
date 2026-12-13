"""Generate ``docker-compose.chaos.yml``: every node on its own network, all
node-to-node gRPC traffic through Toxiproxy.

Topology for nodes ``node-a`` .. (index i = 1..N):

* network ``net-i`` (subnet ``<base>.i.0/24``) holds node i (``.10``) and Toxiproxy (``.2``).
  Node i shares no network with any other node, so it cannot bypass the proxy.
* node i resolves every peer name ``node-j`` to Toxiproxy's address on its own network
  (``extra_hosts``). Gossip spreads ``node-j:<grpc_j>`` addresses, which keep resolving
  through the proxy.
* one proxy per directed link ``i->j`` listens on ``<base>.i.2:<grpc_j>`` and forwards
  to ``<base>.j.10:<grpc_j>``: a fault can cut one direction of one link. gRPC ports
  differ per node, so the proxies of one network do not collide.
* client ports are published from the node containers to ``127.0.0.1`` on the host; the
  Toxiproxy API is published too. Clients are never partitioned (as in Jepsen).
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

IMAGE = "miniredis:chaos"
TOXIPROXY_IMAGE = "ghcr.io/shopify/toxiproxy:2.9.0"
CLIENT_PORT = 6380  # inside each node container
GRPC_BASE = 7001  # node i listens for gRPC on GRPC_BASE + i


def node_names(count: int) -> list[str]:
    if not 1 <= count <= 26:
        raise ValueError("between 1 and 26 nodes")
    return [f"node-{chr(ord('a') + i)}" for i in range(count)]


@dataclass
class Topology:
    nodes: list[str]
    host_ports: dict[str, int]  # node -> host port of its client listener
    api_port: int  # host port of the Toxiproxy API
    subnet_base: str = "10.231"  # first two octets
    write_mode: str = "quorum"
    project: str = "miniredis-chaos"
    extra_args: list[str] = field(default_factory=list)

    def index(self, node: str) -> int:
        return self.nodes.index(node) + 1

    def grpc_port(self, node: str) -> int:
        return GRPC_BASE + self.index(node)

    def node_ip(self, node: str) -> str:
        return f"{self.subnet_base}.{self.index(node)}.10"

    def proxy_ip(self, node: str) -> str:
        """Toxiproxy's address on *node*'s network."""
        return f"{self.subnet_base}.{self.index(node)}.2"

    def links(self) -> list[tuple[str, str]]:
        return [(a, b) for a in self.nodes for b in self.nodes if a != b]

    @staticmethod
    def proxy_name(source: str, target: str) -> str:
        return f"{source}->{target}"

    def proxies(self) -> list[dict[str, Any]]:
        """The Toxiproxy proxies to create, one per directed link."""
        return [
            {
                "name": self.proxy_name(a, b),
                "listen": f"{self.proxy_ip(a)}:{self.grpc_port(b)}",
                "upstream": f"{self.node_ip(b)}:{self.grpc_port(b)}",
                "enabled": True,
            }
            for a, b in self.links()
        ]

    def container(self, node: str) -> str:
        return f"{self.project}-{node}"

    def command(self, node: str) -> list[str]:
        primary = self.nodes[0]
        args = [
            "--node-id", node, "--host", "0.0.0.0", "--port", str(CLIENT_PORT),
            "--grpc-port", str(self.grpc_port(node)), "--write-mode", self.write_mode,
            "--data-dir", "/data",
        ]  # fmt: skip
        if node == primary:
            args += ["--role", "primary"]
            for other in self.nodes[1:]:
                args += ["--replica-of", f"{other}:{self.grpc_port(other)}"]
        else:
            args += ["--role", "replica", "--primary-address", f"{primary}:{self.grpc_port(primary)}"]
            args += ["--primary-node-id", primary]
        for other in self.nodes:
            if other != node:
                args += ["--peer", f"{other},{other}:{self.grpc_port(other)},{other}:{CLIENT_PORT}"]
        return args + self.extra_args

    def compose(self) -> dict[str, Any]:
        services: dict[str, Any] = {
            "toxiproxy": {
                "image": TOXIPROXY_IMAGE,
                "container_name": f"{self.project}-toxiproxy",
                "command": ["-host=0.0.0.0", "-port=8474"],
                "ports": [f"127.0.0.1:{self.api_port}:8474"],
                "networks": {f"net-{self.index(n)}": {"ipv4_address": self.proxy_ip(n)} for n in self.nodes},
            }
        }
        for node in self.nodes:
            services[node] = {
                "image": IMAGE,
                "container_name": self.container(node),
                "hostname": node,
                "command": self.command(node),
                "ports": [f"127.0.0.1:{self.host_ports[node]}:{CLIENT_PORT}"],
                "networks": {f"net-{self.index(node)}": {"ipv4_address": self.node_ip(node)}},
                "extra_hosts": [f"{other}:{self.proxy_ip(node)}" for other in self.nodes if other != node],
                "volumes": [f"{node}-data:/data"],
                "depends_on": ["toxiproxy"],
                "stop_grace_period": "3s",
            }
        return {
            "name": self.project,
            "services": services,
            "networks": {
                f"net-{self.index(n)}": {
                    "driver": "bridge",
                    "ipam": {"config": [{"subnet": f"{self.subnet_base}.{self.index(n)}.0/24"}]},
                }
                for n in self.nodes
            },
            "volumes": {f"{n}-data": {} for n in self.nodes},
        }


HEADER = """\
# Generated by python -m miniredis.testing.chaos (miniredis/testing/chaos/compose.py).
# Do not edit: regenerated for every run. One network per node; all node-to-node
# gRPC traffic goes through Toxiproxy, one proxy per directed link.
"""


def to_yaml(value: Any, indent: int = 0) -> str:
    """A small YAML emitter for the compose document (dicts, lists, scalars)."""
    pad = "  " * indent
    if isinstance(value, dict):
        if not value:
            return " {}\n"
        out = "\n"
        for key, item in value.items():
            out += f"{pad}{key}:{to_yaml(item, indent + 1)}"
        return out
    if isinstance(value, list):
        if not value:
            return " []\n"
        out = "\n"
        for item in value:
            rendered = to_yaml(item, indent + 1)
            out += f"{pad}-{rendered if not rendered.startswith(chr(10)) else ' ' + rendered.lstrip()}"
        return out
    if isinstance(value, bool):
        return f" {'true' if value else 'false'}\n"
    if isinstance(value, int):
        return f" {value}\n"
    text = str(value).replace("\\", "\\\\").replace('"', '\\"')
    return f' "{text}"\n'


def render(topology: Topology) -> str:
    return HEADER + to_yaml(topology.compose()).lstrip("\n")

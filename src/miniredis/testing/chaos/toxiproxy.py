"""A minimal Toxiproxy HTTP API client (standard library only)."""

from __future__ import annotations

import asyncio
import json
import urllib.error
import urllib.request
from typing import Any


class ToxiproxyError(RuntimeError):
    pass


class Toxiproxy:
    def __init__(self, port: int, host: str = "127.0.0.1", timeout_s: float = 5.0) -> None:
        self.base = f"http://{host}:{port}"
        self.timeout_s = timeout_s

    def _request(self, method: str, path: str, body: Any = None) -> Any:
        data = None if body is None else json.dumps(body).encode()
        request = urllib.request.Request(self.base + path, data=data, method=method)
        request.add_header("Content-Type", "application/json")
        try:
            with urllib.request.urlopen(request, timeout=self.timeout_s) as response:  # noqa: S310  # local API
                raw = response.read()
        except urllib.error.HTTPError as exc:
            raise ToxiproxyError(
                f"{method} {path}: {exc.code} {exc.read().decode(errors='replace')}"
            ) from exc
        return json.loads(raw) if raw else None

    async def call(self, method: str, path: str, body: Any = None) -> Any:
        return await asyncio.to_thread(self._request, method, path, body)

    async def wait_ready(self, timeout_s: float = 60.0) -> None:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout_s
        while True:
            try:
                await self.call("GET", "/version")
                return
            except (OSError, ToxiproxyError):
                if loop.time() > deadline:
                    raise
                await asyncio.sleep(0.5)

    async def create(self, proxies: list[dict[str, Any]]) -> None:
        for proxy in proxies:
            await self.call("POST", "/proxies", proxy)

    async def reset(self) -> None:
        """Enable every proxy and remove every toxic."""
        await self.call("POST", "/reset")

    async def set_enabled(self, name: str, enabled: bool) -> None:
        await self.call("POST", f"/proxies/{name}", {"enabled": enabled})

    async def add_toxic(
        self, proxy: str, name: str, kind: str, attributes: dict[str, Any], stream: str = "downstream"
    ) -> None:
        await self.call(
            "POST",
            f"/proxies/{proxy}/toxics",
            {"name": name, "type": kind, "stream": stream, "toxicity": 1.0, "attributes": attributes},
        )

    async def remove_toxic(self, proxy: str, name: str) -> None:
        await self.call("DELETE", f"/proxies/{proxy}/toxics/{name}")

    async def blackhole(self, proxy: str) -> None:
        """Drop the link both ways without closing connections (a ``timeout`` toxic with
        timeout 0 holds every byte), so RPCs time out as on a real partition."""
        for stream in ("upstream", "downstream"):
            await self.add_toxic(proxy, f"partition-{stream}", "timeout", {"timeout": 0}, stream)

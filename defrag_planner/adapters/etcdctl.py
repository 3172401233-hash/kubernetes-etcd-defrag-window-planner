"""真实 etcd 集群适配器，通过 ``etcdctl`` 执行控制面操作。

规划器面向 :class:`EtcdAdmin` 协议编程，生产环境用本适配器、
验收环境用内存模拟器，二者可以互换。

注意：真实环境需要带认证的 etcdctl 端点参数，调用方通过
``endpoints_env`` / ``certs`` 注入，适配器本身不保存任何凭据。
"""

from __future__ import annotations

import asyncio
import json
import time
from dataclasses import dataclass
from typing import List, Optional, Sequence

from ..models import (
    ClusterHealthSnapshot,
    DefragOutcome,
    Member,
)


class EtcdctlError(RuntimeError):
    pass


@dataclass
class EtcdCerts:
    ca_cert: str
    cert: str
    cert_key: str

    def cli_args(self) -> List[str]:
        return [
            "--cacert", self.ca_cert,
            "--cert", self.cert,
            "--key", self.cert_key,
        ]


class EtcdctlAdmin:
    def __init__(
        self,
        endpoints: Sequence[str],
        certs: Optional[EtcdCerts] = None,
        binary: str = "etcdctl",
    ) -> None:
        if not endpoints:
            raise ValueError("at least one endpoint is required")
        self._endpoints = list(endpoints)
        self._certs = certs
        self._binary = binary

    def _base_command(self, endpoint: Optional[str] = None) -> List[str]:
        targets = endpoint or self._endpoints[0]
        command = [
            self._binary,
            "--endpoints", targets,
            "-w", "json",
        ]
        if self._certs:
            command.extend(self._certs.cli_args())
        return command

    async def _run(self, args: Sequence[str]) -> dict:
        process = await asyncio.create_subprocess_exec(
            *args,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        stdout, stderr = await process.communicate()
        if process.returncode != 0:
            raise EtcdctlError(
                f"command failed rc={process.returncode}: "
                f"{' '.join(args)} :: {stderr.decode(errors='replace').strip()}"
            )
        try:
            return json.loads(stdout.decode())
        except json.JSONDecodeError as exc:
            raise EtcdctlError(f"invalid JSON output: {exc}") from exc

    async def list_members(self) -> List[Member]:
        payload = await self._run(self._base_command() + ["member", "list"])
        members = []
        for entry in payload.get("members", []):
            peer_urls = entry.get("peerURLs", [])
            client_urls = entry.get("clientURLs", [])
            members.append(
                Member(
                    member_id=str(entry.get("ID", "")),
                    name=entry.get("name", ""),
                    endpoint=client_urls[0] if client_urls else (peer_urls[0] if peer_urls else ""),
                    is_leader=False,
                    alive=bool(client_urls),
                    db_size_bytes=int(entry.get("dbSize", 0) or 0),
                )
            )
        leader_id = await self._leader_id()
        for member in members:
            member.is_leader = member.member_id == leader_id
        return members

    async def health(self) -> ClusterHealthSnapshot:
        payload = await self._run(
            self._base_command(",".join(self._endpoints)) + ["endpoint", "health"]
        )
        entries = payload if isinstance(payload, list) else [payload]
        live = sum(1 for item in entries if item.get("health") is True)
        member_count = len(entries)
        leader_id = await self._leader_id() if live else ""
        return ClusterHealthSnapshot(
            member_count=member_count,
            live_members=live,
            leader_id=leader_id,
        )

    async def _leader_id(self) -> str:
        try:
            payload = await self._run(self._base_command() + ["endpoint", "status"])
        except EtcdctlError:
            return ""
        entries = payload if isinstance(payload, list) else [payload]
        leader = next((item for item in entries if item.get("Status", {}).get("leader")), None)
        if leader is None:
            return ""
        return str(leader["Status"]["leader"])

    async def transfer_leadership(self, from_leader: str, to_member: str) -> float:
        started = time.monotonic()
        await self._run(self._base_command() + ["move-leader", to_member])
        return max(0.0, time.monotonic() - started)

    async def defragment(self, member: Member) -> DefragOutcome:
        started = time.monotonic()
        payload = await self._run(
            self._base_command(member.endpoint) + ["defrag"]
        )
        duration = max(0.0, time.monotonic() - started)
        reclaimed = 0
        if isinstance(payload, dict):
            reclaimed = int(payload.get("reclaimedBytes", 0) or 0)
        # 真实 watch 断流由 WatchMonitor 测量；适配器不臆造数值
        return DefragOutcome(
            member_id=member.member_id,
            duration_s=duration,
            watch_gap_s=0.0,
            db_size_reclaimed_bytes=reclaimed,
        )

"""维护互斥锁。

同一时间只允许一个控制面维护任务占用 etcd（defrag、快照、压缩、
升级等都属于维护操作）。锁具备 TTL 租约、持锁续约和单调递增的
fencing token：持有者崩溃后锁自动过期，陈旧持有者即便复活，其
过期 token 也会被拒绝。
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Optional, Protocol

from .clock import Clock


class LockAcquireError(RuntimeError):
    pass


class LockExpiredError(RuntimeError):
    pass


@dataclass(frozen=True)
class Lease:
    """一次成功加锁的租约凭证。"""

    key: str
    token: int
    ttl_seconds: float
    acquired_at: float
    owner: str

    def valid_at(self, now: float) -> bool:
        return now < self.acquired_at + self.ttl_seconds


class MaintenanceLock(Protocol):
    """维护锁协议，模拟实现与真实 etcd 锁都满足该接口。"""

    async def acquire(self, owner: str, timeout: float) -> Lease: ...

    async def renew(self, lease: Lease) -> Lease: ...

    async def release(self, lease: Lease) -> None: ...

    def current_token(self) -> Optional[int]: ...


class InMemoryLeaseLock:
    """进程内 TTL 租约锁，用于模拟器与单元测试。

    语义对齐 etcd lease + 事务写入：
    - 锁被占用且未过期时，新的获取请求排队等待到 timeout；
    - 续约只接受当前 fencing token，拒绝陈旧持有者；
    - TTL 到期后锁自动释放，等待者可立即竞争。
    """

    def __init__(self, clock: Clock, key: str = "maintenance/etcd", ttl_seconds: float = 30.0) -> None:
        self._clock = clock
        self.key = key
        self.default_ttl = ttl_seconds
        self._holder: Optional[Lease] = None
        self._next_token = 1

    def current_token(self) -> Optional[int]:
        self._expire_if_needed()
        return self._holder.token if self._holder else None

    async def acquire(self, owner: str, timeout: float) -> Lease:
        deadline = self._clock.now() + timeout
        while True:
            self._expire_if_needed()
            if self._holder is None:
                lease = Lease(
                    key=self.key,
                    token=self._next_token,
                    ttl_seconds=self.default_ttl,
                    acquired_at=self._clock.now(),
                    owner=owner,
                )
                self._next_token += 1
                self._holder = lease
                return lease
            if self._clock.now() >= deadline:
                raise LockAcquireError(
                    f"maintenance lock '{self.key}' held by {self._holder.owner} "
                    f"token={self._holder.token}"
                )
            await self._clock.sleep(min(0.2, max(0.0, deadline - self._clock.now())))

    def try_acquire_now(self, owner: str) -> Optional[Lease]:
        """非阻塞获取：仅在锁空闲时成功，供场景预置持锁者。"""
        self._expire_if_needed()
        if self._holder is not None:
            return None
        lease = Lease(
            key=self.key,
            token=self._next_token,
            ttl_seconds=self.default_ttl,
            acquired_at=self._clock.now(),
            owner=owner,
        )
        self._next_token += 1
        self._holder = lease
        return lease

    async def renew(self, lease: Lease) -> Lease:
        self._expire_if_needed()
        if self._holder is None or self._holder.token != lease.token:
            raise LockExpiredError(
                f"stale holder token={lease.token}, current={self._holder.token if self._holder else None}"
            )
        renewed = Lease(
            key=lease.key,
            token=lease.token,
            ttl_seconds=lease.ttl_seconds,
            acquired_at=self._clock.now(),
            owner=lease.owner,
        )
        self._holder = renewed
        return renewed

    async def release(self, lease: Lease) -> None:
        if self._holder is not None and self._holder.token == lease.token:
            self._holder = None

    def _expire_if_needed(self) -> None:
        if self._holder is not None and not self._holder.valid_at(self._clock.now()):
            self._holder = None


class LeaseRenewer:
    """持锁期间周期性续约，TTL 过半即续，留出网络抖动余量。"""

    def __init__(self, clock: Clock, lock: MaintenanceLock, lease: Lease) -> None:
        self._clock = clock
        self._lock = lock
        self._lease = lease
        self._stopped = False

    @property
    def lease(self) -> Lease:
        return self._lease

    async def run(self) -> None:
        while not self._stopped and self._lease.valid_at(self._clock.now()):
            renew_at = self._lease.acquired_at + self._lease.ttl_seconds * 0.5
            delay = max(0.0, renew_at - self._clock.now())
            await self._clock.sleep(delay)
            if self._stopped:
                break
            self._lease = await self._lock.renew(self._lease)

    async def stop(self) -> None:
        self._stopped = True

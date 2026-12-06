"""小型连接池：硬借用上限 + FIFO 等待队列 + 等待成本统计。"""

from __future__ import annotations

import threading
import time
from collections import deque
from dataclasses import dataclass

from .backend import BackendSession, Storage
from .errors import PoolExhausted


@dataclass
class PoolStats:
    acquires: int = 0
    contended: int = 0          # 至少等过一次的借用次数
    wait_time_total: float = 0.0
    wait_time_max: float = 0.0
    timeouts: int = 0
    rebuilt: int = 0            # 后端崩溃后重建次数
    max_in_use_seen: int = 0


class Pool:
    def __init__(self, size: int, storage: Storage, op_latency: float = 0.0,
                 acquire_timeout: float = 5.0) -> None:
        self.size = size
        self.storage = storage
        self.op_latency = op_latency
        self.acquire_timeout = acquire_timeout

        self._cond = threading.Condition()
        self._idle: deque[BackendSession] = deque()
        self._in_use: set[str] = set()
        self._all: dict[str, BackendSession] = {}
        self._seq = 0
        # FIFO 等待者：每个等待者带一个唤醒事件
        self._waiters: deque[threading.Event] = deque()
        self.stats = PoolStats()
        self._shutdown = False

        for i in range(size):
            b = self._new_backend(f"be{i}")
            self._idle.append(b)
            self._all[b.id] = b

    def _new_backend(self, backend_id: str) -> BackendSession:
        return BackendSession(backend_id, self.storage, op_latency=self.op_latency)

    @property
    def in_use(self) -> int:
        with self._cond:
            return len(self._in_use)

    @property
    def idle_count(self) -> int:
        with self._cond:
            return len(self._idle)

    # --------------------------------------------------------------- 借

    def acquire(self, label: str = "") -> BackendSession:
        """借一条连接；池满时按 FIFO 排队，超时抛 PoolExhausted。"""
        with self._cond:
            self.stats.acquires += 1
            my_turn = threading.Event()
            self._waiters.append(my_turn)
            start = time.monotonic()
            waited = False

            while True:
                # 队首 + 有空闲连接才放行（严格 FIFO，杜绝插队）
                if self._waiters[0] is my_turn and self._idle:
                    self._waiters.popleft()
                    b = self._idle.popleft()
                    self._in_use.add(b.id)
                    self.stats.max_in_use_seen = max(
                        self.stats.max_in_use_seen, len(self._in_use))
                    if waited:
                        self.stats.contended += 1
                        dt = time.monotonic() - start
                        self.stats.wait_time_total += dt
                        self.stats.wait_time_max = max(self.stats.wait_time_max, dt)
                    b.last_used = time.monotonic()
                    # 唤醒下一个等待者，让它有机会检查
                    self._cond.notify_all()
                    return b

                deadline_left = self.acquire_timeout - (time.monotonic() - start)
                if deadline_left <= 0 or self._shutdown:
                    if my_turn in self._waiters:
                        self._waiters.remove(my_turn)
                    self.stats.timeouts += 1
                    self._cond.notify_all()
                    raise PoolExhausted(
                        f"连接池已满（上限 {self.size}，在用 {len(self._in_use)}），"
                        f"等待 {self.acquire_timeout}s 超时 [{label}]")
                waited = True
                self._cond.wait(timeout=min(deadline_left, 0.05))

    # --------------------------------------------------------------- 还

    def release(self, backend: BackendSession) -> None:
        """归还一条健康连接。调用方必须已完成临时对象清理。"""
        with self._cond:
            if backend.id not in self._in_use:
                return
            self._in_use.discard(backend.id)
            if backend.alive:
                self._idle.append(backend)
            else:
                # 崩溃连接不回池，原地重建（模拟驱动重连后端）
                nb = self._new_backend(backend.id)
                self._all[backend.id] = nb
                self._idle.append(nb)
                self.stats.rebuilt += 1
            self._cond.notify_all()

    def replace(self, backend: BackendSession) -> BackendSession:
        """后端崩溃：销毁旧连接、重建一条新连接，借用关系不解除。"""
        with self._cond:
            nb = self._new_backend(backend.id)
            self._all[backend.id] = nb
            self.stats.rebuilt += 1
            return nb

    def shutdown(self) -> None:
        with self._cond:
            self._shutdown = True
            self._cond.notify_all()

    def snapshot(self) -> dict:
        with self._cond:
            return {
                "size": self.size,
                "in_use": len(self._in_use),
                "idle": len(self._idle),
                "waiters": len(self._waiters),
                "stats": self.stats.__dict__.copy(),
            }

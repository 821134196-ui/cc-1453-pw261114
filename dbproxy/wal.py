"""崩溃恢复日志（WAL）：会话逻辑状态的持久前缀。

演示用 JSONL 追加写，每条 fsync；代理重启后按会话读出前缀，
在新后端连接上重建变量、临时表与事务内已缓冲的写。
"""

from __future__ import annotations

import json
import os
import threading
from dataclasses import dataclass, asdict
from typing import Any


@dataclass
class LogEntry:
    seq: int
    session: str
    etype: str          # STMT / CONNECT / DISCONNECT / CLOSE / COMMIT_DONE / ROLLBACK_DONE
    sql: str | None = None
    kind: str | None = None
    idem_key: str | None = None
    temp: bool = False
    table: str | None = None
    columns: list[str] | None = None
    txn_active: bool = False
    note: str = ""


class WAL:
    def __init__(self, path: str) -> None:
        self.path = path
        self._lock = threading.Lock()
        self._seq = 0
        d = os.path.dirname(path)
        if d:
            os.makedirs(d, exist_ok=True)
        # 每次启动新建日志（演示场景；真实系统会归档轮转）
        with open(path, "w") as f:
            f.write("")

    def append(self, session: str, etype: str, **kw: Any) -> LogEntry:
        with self._lock:
            self._seq += 1
            e = LogEntry(seq=self._seq, session=session, etype=etype, **kw)
            with open(self.path, "a") as f:
                f.write(json.dumps(asdict(e), ensure_ascii=False) + "\n")
                f.flush()
                os.fsync(f.fileno())
        return e

    def read_all(self) -> list[LogEntry]:
        out: list[LogEntry] = []
        if not os.path.exists(self.path):
            return out
        with open(self.path, "r") as f:
            for line in f:
                line = line.strip()
                if line:
                    out.append(LogEntry(**json.loads(line)))
        return out

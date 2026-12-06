"""模拟后端数据库：连接、事务（undo log）、保存点、临时表、游标。

Storage 模拟所有后端连接共享的持久化存储，代理重启后仍然存在；
临时表只活在单个 BackendSession 内，连接销毁即消失。
"""

from __future__ import annotations

import threading
from dataclasses import dataclass, field
from typing import Any

from . import sqlparser as sp
from .errors import (
    BackendGone,
    QueryCancelled,
    QueryError,
    TransactionAborted,
)


class Storage:
    """共享持久存储（模拟磁盘上的库）。

    行带可选 _xmin 标签：None 表示已提交、对所有事务可见；
    非 None 是写入它的事务 id，只有该事务自身能看到。
    连接崩溃时未提交的行成为孤儿，由 purge_orphans 按事务 id 回收，
    模拟真实数据库的崩溃恢复（启动回滚）。
    """

    def __init__(self) -> None:
        self.lock = threading.RLock()
        # 表名 -> 列定义
        self.table_cols: dict[str, list[str]] = {}
        # 表名 -> 行列表，每行是带全局唯一 id 的 dict
        self.tables: dict[str, list[dict[str, Any]]] = {}
        # 已应用的幂等键（模拟持久化的幂等日志）
        self.idem_applied: set[str] = set()
        self._next_id = 1
        self._next_xid = 0

    def new_row_id(self) -> int:
        rid = self._next_id
        self._next_id += 1
        return rid

    def new_xid(self) -> int:
        self._next_xid += 1
        return self._next_xid

    def visible_rows(self, table: str, xid: int | None) -> list[dict[str, Any]]:
        """返回某事务视角下可见的行（已提交行 + 自己的未提交行）。"""
        return [r for r in self.tables[table]
                if r.get("_xmin") is None or r.get("_xmin") == xid]

    def purge_orphans(self, xid: int) -> int:
        """连接崩溃后回收指定事务的全部未提交行，返回清除行数。"""
        removed = 0
        with self.lock:
            for rows in self.tables.values():
                keep = [r for r in rows if r.get("_xmin") != xid]
                removed += len(rows) - len(keep)
                rows[:] = keep
        return removed


@dataclass
class Cursor:
    cid: str
    rows: list[dict[str, Any]]
    pos: int = 0
    closed: bool = False

    @property
    def remaining(self) -> int:
        return len(self.rows) - self.pos


@dataclass
class Result:
    """语句执行结果。"""
    kind: str
    text: str
    row_count: int = 0
    cursor_id: str | None = None
    columns: list[str] = field(default_factory=list)
    # 非 SELECT 语句附带的提示信息（如 "COMMIT"）
    message: str = ""


class BackendSession:
    """一条后端物理连接。"""

    def __init__(self, backend_id: str, storage: Storage, op_latency: float = 0.0) -> None:
        self.id = backend_id
        self.storage = storage
        self.op_latency = op_latency
        self.alive = True

        # 事务状态：txn 为 None 表示自动提交；否则是 undo 条目栈
        self.txn: list[tuple] | None = None
        self.xid: int | None = None  # 当前事务 id（用于存储层可见性标签）
        self.savepoints: dict[str, int] = {}
        self.aborted = False

        # 会话级对象
        self.temp_tables: dict[str, list[dict[str, Any]]] = {}
        self.temp_defs: dict[str, list[str]] = {}
        self.vars: dict[str, Any] = {}
        self.cursors: dict[str, Cursor] = {}
        self._cursor_seq = 0

        self.cancel_event = threading.Event()
        self.last_used = 0.0

    # ------------------------------------------------------------------ 基础

    def _sleep_interruptible(self) -> None:
        """模拟后端处理耗时；cancel 触发时立即醒来。"""
        if self.op_latency > 0 and self.cancel_event.wait(self.op_latency):
            raise QueryCancelled("语句已被客户端取消")

    def _check_ready(self) -> None:
        if not self.alive:
            raise BackendGone(f"后端连接 {self.id} 已失效")
        if self.cancel_event.is_set():
            raise QueryCancelled("语句已被客户端取消")

    def _table_rows(self, name: str) -> list[dict[str, Any]]:
        if name in self.temp_tables:
            return self.temp_tables[name]
        with self.storage.lock:
            if name not in self.storage.tables:
                raise QueryError(f"表 {name!r} 不存在")
            # 持久表按事务可见性过滤（读已提交：只看已提交行 + 本事务未提交行）
            return self.storage.visible_rows(name, self.xid)

    # ----------------------------------------------------------- 事务原语

    def _undo_push(self, entry: tuple) -> None:
        if self.txn is not None:
            self.txn.append(entry)

    def _apply_undo(self, entry: tuple) -> None:
        kind = entry[0]
        s = self.storage
        if kind == "insert":
            _, table, rid, is_temp = entry
            rows = self.temp_tables[table] if is_temp else s.tables[table]
            rows[:] = [r for r in rows if r["id"] != rid]
        elif kind == "delete":
            _, table, rid, snapshot, index, is_temp = entry
            rows = self.temp_tables[table] if is_temp else s.tables[table]
            rows.insert(min(index, len(rows)), snapshot)
        elif kind == "update":
            _, table, rid, old, is_temp = entry
            rows = self.temp_tables[table] if is_temp else s.tables[table]
            for r in rows:
                if r["id"] == rid:
                    r.clear()
                    r.update(old)
                    break
        elif kind == "create_table":
            _, name = entry
            s.tables.pop(name, None)
            s.table_cols.pop(name, None)
        elif kind == "drop_table":
            _, name, cols, rows = entry
            s.table_cols[name] = cols
            s.tables[name] = [dict(r) for r in rows]
        elif kind == "create_temp":
            _, name = entry
            self.temp_tables.pop(name, None)
            self.temp_defs.pop(name, None)
        elif kind == "drop_temp":
            _, name, cols, rows = entry
            self.temp_defs[name] = cols
            self.temp_tables[name] = [dict(r) for r in rows]
        elif kind == "set_var":
            _, name, existed, old = entry
            if existed:
                self.vars[name] = old
            else:
                self.vars.pop(name, None)
        elif kind == "idem":
            s.idem_applied.discard(entry[1])
        else:  # pragma: no cover - 防御
            raise RuntimeError(f"未知 undo 条目: {entry}")

    def _rollback_to(self, mark: int) -> None:
        while len(self.txn) > mark:
            self._apply_undo(self.txn.pop())

    # --------------------------------------------------------------- 写操作

    def _do_insert(self, p: sp.Parsed, idem_key: str | None) -> int:
        is_temp = p.table in self.temp_tables
        # 写操作针对物理表全集（含本事务未提交行），不能用可见性视图
        if is_temp:
            rows = self.temp_tables[p.table]
        else:
            if p.table not in self.storage.tables:
                raise QueryError(f"表 {p.table!r} 不存在")
            rows = self.storage.tables[p.table]
        cols = self.temp_defs[p.table] if is_temp else self.storage.table_cols[p.table]
        s = self.storage
        # 幂等：持久表的重复写入直接跳过（临时表随连接重建，无需持久幂等）
        if not is_temp and idem_key and idem_key in s.idem_applied:
            return 0
        applied = 0
        for raw in p.rows:
            if len(raw) != len(cols):
                raise QueryError(f"列数不匹配: {p.table} 需要 {cols}，得到 {raw}")
            row = {c: v for c, v in zip(cols, raw)}
            row["id"] = s.new_row_id()
            # 事务内写打事务标签，提交时才对其他事务可见；自动提交写直接可见
            if not is_temp and self.txn is not None:
                row["_xmin"] = self.xid
            rows.append(row)
            applied += 1
            self._undo_push(("insert", p.table, row["id"], is_temp))
        if not is_temp and idem_key:
            s.idem_applied.add(idem_key)
            self._undo_push(("idem", idem_key))
        return applied

    def _do_update(self, p: sp.Parsed) -> int:
        is_temp = p.table in self.temp_tables
        # 写操作针对物理表全集，再按可见性过滤出本事务能改的行
        if is_temp:
            all_rows = self.temp_tables[p.table]
        else:
            if p.table not in self.storage.tables:
                raise QueryError(f"表 {p.table!r} 不存在")
            all_rows = self.storage.tables[p.table]
        rows = (all_rows if is_temp
                else self.storage.visible_rows(p.table, self.xid))
        col, val = p.where_cond if p.where_cond else (None, None)
        applied = 0
        for idx, row in enumerate(list(rows)):
            if col is not None and row.get(col) != val:
                continue
            old = dict(row)
            for c, v in p.assignments.items():
                if c not in row:
                    raise QueryError(f"未知列 {c!r}")
                row[c] = v
            applied += 1
            self._undo_push(("update", p.table, row["id"], old, is_temp))
        return applied

    def _do_delete(self, p: sp.Parsed) -> int:
        is_temp = p.table in self.temp_tables
        if is_temp:
            physical = self.temp_tables[p.table]
            visible = physical
        else:
            if p.table not in self.storage.tables:
                raise QueryError(f"表 {p.table!r} 不存在")
            physical = self.storage.tables[p.table]
            visible = self.storage.visible_rows(p.table, self.xid)
        col, val = p.where_cond if p.where_cond else (None, None)
        applied = 0
        for idx, row in enumerate(list(visible)):
            if col is not None and row.get(col) != val:
                continue
            # 在物理表上按 id 删除（可见性视图是副本，不能直接对它 remove）
            phys_index = next(i for i, r in enumerate(physical) if r["id"] == row["id"])
            self._undo_push(("delete", p.table, row["id"], dict(row),
                             phys_index, is_temp))
            physical.remove(row)
            applied += 1
        return applied

    def _do_create(self, p: sp.Parsed) -> None:
        if p.temp:
            if p.table in self.temp_tables:
                raise QueryError(f"临时表 {p.table!r} 已存在")
            self.temp_defs[p.table] = list(p.columns)
            self.temp_tables[p.table] = []
            self._undo_push(("create_temp", p.table))
            return
        with self.storage.lock:
            if p.table in self.storage.tables:
                raise QueryError(f"表 {p.table!r} 已存在")
            self.storage.table_cols[p.table] = list(p.columns)
            self.storage.tables[p.table] = []
            self._undo_push(("create_table", p.table))

    def _do_drop(self, p: sp.Parsed) -> None:
        if p.table in self.temp_tables:
            self._undo_push(
                ("drop_temp", p.table, list(self.temp_defs[p.table]),
                 [dict(r) for r in self.temp_tables[p.table]])
            )
            self.temp_tables.pop(p.table)
            self.temp_defs.pop(p.table)
            return
        with self.storage.lock:
            if p.table not in self.storage.tables:
                raise QueryError(f"表 {p.table!r} 不存在")
            self._undo_push(
                ("drop_table", p.table, list(self.storage.table_cols[p.table]),
                 [dict(r) for r in self.storage.tables[p.table]])
            )
            self.storage.tables.pop(p.table)
            self.storage.table_cols.pop(p.table)

    # --------------------------------------------------------------- 读操作

    def _do_select(self, p: sp.Parsed) -> Cursor:
        rows = [dict(r) for r in self._table_rows(p.table)]
        if p.where_cond is not None:
            col, val = p.where_cond
            rows = [r for r in rows if r.get(col) == val]
        if p.order_by is not None:
            col, direction = p.order_by
            rows.sort(key=lambda r: (r.get(col) is None, r.get(col)),
                      reverse=(direction == "DESC"))
        self._cursor_seq += 1
        cid = f"cur_{self.id}_{self._cursor_seq}"
        cur = Cursor(cid=cid, rows=rows)
        self.cursors[cid] = cur
        return cur

    # ----------------------------------------------------------------- 入口

    def execute(self, sql: str, idem_key: str | None = None) -> Result:
        self._check_ready()
        try:
            p = sp.parse(sql)
        except ValueError as e:
            raise QueryError(str(e)) from e

        if self.aborted and p.kind not in (sp.ROLLBACK, sp.ROLLBACK_TO):
            raise TransactionAborted("事务已中止，请先 ROLLBACK")

        self._sleep_interruptible()
        try:
            return self._dispatch(p, idem_key)
        except QueryError:
            if self.txn is not None:
                self.aborted = True
            raise

    def _dispatch(self, p: sp.Parsed, idem_key: str | None) -> Result:
        k = p.kind

        if k == sp.BEGIN:
            if self.txn is not None:
                raise QueryError("已有事务在进行中")
            self.txn = []
            self.xid = self.storage.new_xid()
            self.aborted = False
            return Result(k, p.text, message="BEGIN")

        if k == sp.COMMIT:
            if self.txn is None:
                raise QueryError("没有进行中的事务")
            # 固化：本事务写入的行去掉 _xmin 标签，对所有事务可见
            xid = self.xid
            with self.storage.lock:
                for rows in self.storage.tables.values():
                    for r in rows:
                        if r.get("_xmin") == xid:
                            r.pop("_xmin", None)
            self.txn = None
            self.xid = None
            self.savepoints.clear()
            self.aborted = False
            return Result(k, p.text, message="COMMIT")

        if k == sp.ROLLBACK:
            if self.txn is None:
                raise QueryError("没有进行中的事务")
            self._rollback_to(0)
            self.txn = None
            self.xid = None
            self.savepoints.clear()
            self.aborted = False
            return Result(k, p.text, message="ROLLBACK")

        if k == sp.SAVEPOINT:
            if self.txn is None:
                raise QueryError("SAVEPOINT 只能在事务内使用")
            if p.savepoint in self.savepoints:
                raise QueryError(f"保存点 {p.savepoint!r} 已存在")
            self.savepoints[p.savepoint] = len(self.txn)
            return Result(k, p.text, message=f"SAVEPOINT {p.savepoint}")

        if k == sp.ROLLBACK_TO:
            if self.txn is None or p.savepoint not in self.savepoints:
                raise QueryError(f"保存点 {p.savepoint!r} 不存在")
            self._rollback_to(self.savepoints[p.savepoint])
            self.aborted = False
            return Result(k, p.text, message=f"ROLLBACK TO {p.savepoint}")

        if k == sp.RELEASE_SP:
            self.savepoints.pop(p.savepoint, None)
            return Result(k, p.text, message=f"RELEASE {p.savepoint}")

        if k == sp.SET_VAR:
            name = p.var
            existed = name in self.vars
            old = self.vars.get(name)
            self._undo_push(("set_var", name, existed, old))
            self.vars[name] = p.assignments[name]
            return Result(k, p.text, message="SET")

        if k == sp.CREATE_TABLE:
            self._do_create(p)
            return Result(k, p.text, message="CREATE")

        if k == sp.DROP_TABLE:
            self._do_drop(p)
            return Result(k, p.text, message="DROP")

        if k == sp.INSERT:
            n = self._do_insert(p, idem_key)
            return Result(k, p.text, row_count=n, message=f"INSERT {n}")

        if k == sp.UPDATE:
            n = self._do_update(p)
            return Result(k, p.text, row_count=n, message=f"UPDATE {n}")

        if k == sp.DELETE:
            n = self._do_delete(p)
            return Result(k, p.text, row_count=n, message=f"DELETE {n}")

        if k == sp.SELECT:
            cur = self._do_select(p)
            return Result(k, p.text, row_count=len(cur.rows),
                          cursor_id=cur.cid,
                          columns=list(cur.rows[0].keys()) if cur.rows else p.select_cols)

        raise QueryError(f"未实现的语句类型: {k}")  # pragma: no cover

    # ----------------------------------------------------------------- 游标

    def fetch(self, cursor_id: str, limit: int = 1) -> list[dict[str, Any]]:
        self._check_ready()
        cur = self.cursors.get(cursor_id)
        if cur is None or cur.closed:
            raise BackendGone("游标不存在（连接可能已被回收/重启）")
        # 每行之间可被取消打断
        batch: list[dict[str, Any]] = []
        for _ in range(limit):
            if cur.pos >= len(cur.rows):
                cur.closed = True
                self.cursors.pop(cursor_id, None)
                break
            self._sleep_interruptible()
            batch.append(dict(cur.rows[cur.pos]))
            cur.pos += 1
        return batch

    def close_cursor(self, cursor_id: str) -> None:
        cur = self.cursors.pop(cursor_id, None)
        if cur is not None:
            cur.closed = True

    # ---------------------------------------------------------- 故障与清理

    def kill(self) -> None:
        """模拟后端连接崩溃：临时表、游标、未提交事务全部丢失。

        未提交的持久行带本事务 xid 标签，对其他事务本就不可见；
        这里通知存储回收这些孤儿行，模拟崩溃恢复的启动回滚。
        """
        self.alive = False
        self.cancel_event.set()
        self.cursors.clear()
        self.temp_tables.clear()
        self.temp_defs.clear()
        if self.xid is not None:
            self.storage.purge_orphans(self.xid)
        self.txn = None
        self.xid = None
        self.savepoints.clear()
        self.vars.clear()

    def clear_cancel(self) -> None:
        self.cancel_event.clear()

    def request_cancel(self) -> None:
        """客户端取消：置位取消信号，不销毁连接。"""
        self.cancel_event.set()

    def discard_all(self) -> None:
        """连接归还前的统一清理：回滚事务、删临时表、复位变量、关游标。"""
        if self.txn is not None:
            self._rollback_to(0)
            self.txn = None
            self.xid = None
            self.savepoints.clear()
            self.aborted = False
        self.temp_tables.clear()
        self.temp_defs.clear()
        self.vars.clear()
        for c in self.cursors.values():
            c.closed = True
        self.cursors.clear()
        self.cancel_event.clear()

    def physical_anchors(self) -> dict[str, list[str]]:
        """当前连接上阻止归还的物理锚点（统一状态规则的事实来源）。"""
        return {
            "open_txn": ["txn"] if self.txn is not None else [],
            "temp_tables": sorted(self.temp_tables),
            "open_cursors": sorted(cid for cid, c in self.cursors.items() if not c.closed),
        }

    def snapshot_physical(self) -> dict[str, Any]:
        """导出可在另一条连接上重建的全部会话物理状态。"""
        return {
            "txn_active": self.txn is not None,
            "aborted": self.aborted,
            "savepoints": dict(self.savepoints),
            "txn_len": len(self.txn) if self.txn is not None else 0,
            "temp_defs": {k: list(v) for k, v in self.temp_defs.items()},
            "temp_rows": {k: [dict(r) for r in v] for k, v in self.temp_tables.items()},
            "vars": dict(self.vars),
        }

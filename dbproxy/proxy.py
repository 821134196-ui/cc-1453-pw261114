"""代理主体：前端会话、连接借还状态机、断线重连、取消与重启恢复。

三种池化模式共用同一套锚点规则（见 state.py）：
  FIXED  —— 会话开始即钉住一条后端连接，直到会话关闭才归还；
  PIN    —— 存在物理锚点（事务/临时表/游标）时钉住，锚点清零立即清理归还；
  REPLAY —— 每条语句结束即可归还，重借时按 WAL 前缀在新连接上重建逻辑状态。
"""

from __future__ import annotations

import threading
import time
import uuid
from dataclasses import dataclass
from typing import Any

from . import sqlparser as sp
from .backend import BackendSession, Result, Storage
from .errors import (
    BackendGone,
    ProxyError,
    QueryCancelled,
    QueryError,
    RequestTerminated,
    SessionGone,
    StreamClosed,
)
from .pool import Pool
from .state import (
    FIXED,
    PIN,
    REPLAY,
    AnchorState,
    anchors_of,
    classify_request,
    cleanup_actions,
)
from .wal import WAL

PoolMode = str  # FIXED / PIN / REPLAY


@dataclass
class Stream:
    """结果流：物理游标可能随连接被回收，但逻辑流在会话内持续存在。"""
    stream_id: str
    sql: str
    kind: str
    columns: list[str]
    total_rows: int
    cursor_id: str | None
    delivered: int = 0
    closed: bool = False
    backend_id: str | None = None

    @property
    def remaining(self) -> int:
        return max(0, self.total_rows - self.delivered)


class FrontendSession:
    """一个客户端会话的全部代理侧状态（断线后继续存活）。"""

    def __init__(self, session_id: str, mode: PoolMode, idle_timeout: float) -> None:
        self.id = session_id
        self.mode = mode
        self.idle_timeout = idle_timeout

        self.lock = threading.RLock()
        self.frontend: FrontendConn | None = None
        self.backend: BackendSession | None = None

        # 逻辑目录（REPLAY 模式连接被回收后，状态只留在这里 + WAL）
        self.vars: dict[str, Any] = {}
        self.temp_defs: dict[str, list[str]] = {}
        self.txn_active = False
        self.aborted = False

        # 结果流（游标关闭/连接回收后仍可按 SQL 重跑续读）
        self.stream: Stream | None = None
        # 断裂时在途请求（重连时据此决定重放还是终止）
        self.inflight: dict[str, Any] | None = None
        # 客户端取消意图：连接被回收后仍要保留，重借连接时重新置位
        self.cancel_pending = False
        self.last_active = time.monotonic()
        self.closed = False
        self.dead_reason = ""

    # ------------------------------------------------------- 状态快照

    def logical_anchors(self) -> dict:
        return {
            "txn_active": self.txn_active,
            "temp_tables": sorted(self.temp_defs),
            "open_stream": self.stream.stream_id if self.stream and not self.stream.closed else None,
            "stream_remaining": self.stream.remaining if self.stream and not self.stream.closed else 0,
        }

    def anchor_snapshot(self) -> AnchorState | None:
        with self.lock:
            if self.backend is None:
                return None
            return anchors_of(self.backend)


class FrontendConn:
    """客户端持有的连接句柄；掉线后句柄失效，可用 session_id 换一个新句柄。"""

    def __init__(self, session: FrontendSession, proxy: "Proxy") -> None:
        self.session_id = session.id
        self._session = session
        self._proxy = proxy
        self.alive = True

    def execute(self, sql: str) -> Result | Stream:
        if not self.alive:
            raise SessionGone("前端连接已掉线，请先 reconnect")
        return self._proxy.execute(self._session, sql)

    def fetch(self, limit: int = 1) -> list[dict]:
        if not self.alive:
            raise SessionGone("前端连接已掉线，请先 reconnect")
        return self._proxy.fetch(self._session, limit)

    def drain(self, limit: int = 100) -> list[dict]:
        """读完当前结果流的剩余全部行；流关闭后正常返回已收集的行。"""
        from .errors import StreamClosed
        out: list[dict] = []
        while True:
            try:
                rows = self.fetch(limit)
            except StreamClosed:
                return out
            if not rows:
                return out
            out.extend(rows)

    def cancel(self) -> None:
        if not self.alive:
            raise SessionGone("前端连接已掉线")
        self._proxy.client_cancel(self._session)

    def disconnect(self, graceful: bool = False) -> None:
        if not self.alive:
            return
        self.alive = False
        self._proxy.disconnect(self._session, graceful=graceful)

    def close(self) -> None:
        if self.alive:
            self.alive = False
        self._proxy.close_session(self._session)


class Proxy:
    def __init__(self, pool_size: int = 3, mode: PoolMode = REPLAY,
                 wal_path: str = "/tmp/dbproxy-demo/wal.log",
                 op_latency: float = 0.0,
                 acquire_timeout: float = 5.0,
                 idle_timeout: float = 30.0) -> None:
        self.mode = mode
        self.storage = Storage()
        self.pool = Pool(pool_size, self.storage, op_latency=op_latency,
                         acquire_timeout=acquire_timeout)
        self.wal = WAL(wal_path)
        self.idle_timeout = idle_timeout
        self.sessions: dict[str, FrontendSession] = {}
        self._lock = threading.RLock()
        self._idem_seq = 0

    # ============================================================ 连接管理

    def connect(self, mode: PoolMode | None = None,
                idle_timeout: float | None = None) -> FrontendConn:
        sid = f"s_{uuid.uuid4().hex[:8]}"
        m = mode or self.mode
        s = FrontendSession(sid, m, idle_timeout or self.idle_timeout)
        with self._lock:
            self.sessions[sid] = s
        self.wal.append(sid, "CONNECT", note=m)
        s.frontend = FrontendConn(s, self)
        # FIXED：会话建立即钉住一条后端连接
        if m == FIXED:
            s.backend = self.pool.acquire(label=f"connect {sid}")
        return s.frontend

    def reconnect(self, session_id: str) -> FrontendConn:
        """前端掉线后凭 session_id 重连。"""
        with self._lock:
            s = self.sessions.get(session_id)
            if s is None or s.closed:
                raise SessionGone(f"会话 {session_id} 已不存在（可能被空闲回收或重启清除）")
        with s.lock:
            if s.frontend is not None and s.frontend.alive:
                raise ProxyError("该会话仍有活跃前端连接")
            # 断裂时有在途请求：按统一判定表决定重放还是终止。
            # 可重放的请求不在这里立即执行——WAL 只含已确认前缀，
            # _borrow_backend 据此重建，客户端重发该请求即可（幂等/只读保证安全）。
            if s.inflight is not None:
                v = classify_request(
                    s.inflight["kind"], inflight=True,
                    txn_active=s.inflight["txn_active"], aborted=s.aborted)
                inflight = s.inflight
                if v.verdict == "TERMINATE":
                    if s.aborted:
                        # 上一次重连已裁决过：清掉在途标记，允许客户端完成 ROLLBACK
                        s.inflight = None
                    else:
                        # 事务内写丢失：物理事务进入 aborted，等客户端 ROLLBACK 收敛。
                        # 在途语句本就不在 WAL 中，重建只覆盖它之前的已确认前缀。
                        if s.txn_active:
                            s.aborted = True
                        raise RequestTerminated(
                            f"在途请求 {inflight['sql']!r} 不可重放：{v.reason}")
                else:
                    # 可重放：清除在途标记，客户端重发即可
                    s.inflight = None
            conn = FrontendConn(s, self)
            s.frontend = conn
            s.last_active = time.monotonic()
            self.wal.append(session_id, "CONNECT", note=f"reconnect/{s.mode}")
            return conn

    def disconnect(self, s: FrontendSession, graceful: bool = False) -> None:
        """前端连接掉线（会话本身保留）。"""
        with s.lock:
            s.frontend = None
            self.wal.append(s.id, "DISCONNECT", note="graceful" if graceful else "abrupt",
                            txn_active=s.txn_active)
            if graceful and s.stream is not None:
                self._close_stream(s)
            # REPLAY / PIN：能还就还；FIXED：连接一直钉到会话结束
            if s.mode != FIXED:
                self._release_backend(s)

    def close_session(self, s: FrontendSession) -> None:
        with s.lock:
            if s.closed:
                return
            s.closed = True
            self._close_stream(s)
            if s.backend is not None:
                b = s.backend
                b.discard_all()
                self.pool.release(b)
                s.backend = None
            self.wal.append(s.id, "CLOSE")
        with self._lock:
            self.sessions.pop(s.id, None)

    def reap_idle(self, now: float | None = None) -> list[str]:
        """回收超时且无前端连接的会话。返回被回收的会话 id。"""
        now = time.monotonic() if now is None else now
        reaped: list[str] = []
        with self._lock:
            targets = [s for s in self.sessions.values()
                       if s.frontend is None and not s.closed
                       and now - s.last_active > s.idle_timeout]
        for s in targets:
            reaped.append(s.id)
            self.close_session(s)
        return reaped

    # ============================================================ 借还状态机

    def _borrow_backend(self, s: FrontendSession, label: str) -> BackendSession:
        """借连接；若会话状态只在逻辑目录里，则按 WAL 前缀重建。"""
        if s.backend is not None and s.backend.alive:
            return s.backend
        if s.backend is not None and not s.backend.alive:
            s.backend = None
        b = self.pool.acquire(label=f"{label} {s.id}")
        # REPLAY/PIN 且会话有逻辑状态 => 在新连接上重放 WAL 前缀。
        # 注意：aborted 事务仍是打开事务，也必须触发重建。
        need_rebuild = (s.vars or s.temp_defs or s.txn_active or s.aborted
                        or (s.stream and not s.stream.closed))
        if need_rebuild:
            self._rebuild(s, b)
        s.backend = b
        return b

    def _release_backend(self, s: FrontendSession) -> None:
        """统一归还入口：先查锚点，再按模式决定清理与归还。

        判定基于会话的*逻辑*锚点（事务 / 临时表 / 打开的结果流），
        与后端物理锚点在连接健康时保持一致；REPLAY 模式下连接被回收、
        物理锚点清空后，逻辑锚点仍由 WAL 前缀承载。
        """
        b = s.backend
        if b is None:
            return
        if s.mode == FIXED:
            return  # 固定会话永不提前归还
        logical = s.logical_anchors()
        pinned = logical["txn_active"] or bool(logical["temp_tables"]) \
            or logical["open_stream"] is not None
        if s.mode == PIN and pinned:
            return  # 锚点未清零，继续钉住
        # REPLAY 即便锚点存在也可归还（状态在 WAL 中，重借时重建）；
        # PIN 走到这里说明锚点已清零。统一执行清理动作。
        b.discard_all()
        self.pool.release(b)
        s.backend = None

    def _rebuild(self, s: FrontendSession, b: BackendSession) -> None:
        """在新后端连接上重放会话的 WAL 前缀，重建变量/临时表/事务/流游标。

        重放边界：
          * 断裂时在途的尾部语句跳过（由重连路径单独裁决）；
          * 已结束事务（最后一个 COMMIT/ROLLBACK 之前）的前缀一律不重放——
            持久写的效果在共享存储里，临时表/变量的最终状态由后续语句体现；
          * 当前打开事务内的全部语句（含 BEGIN/SAVEPOINT 边界）重放；
          * 事务外的 SET、临时表 DDL/写始终重放；
          * 事务外的持久 DDL/DML 不重放（已落盘）。
        """
        all_entries = self.wal.read_all()
        stmt_entries = [e for e in all_entries
                        if e.session == s.id and e.etype == "STMT"]
        stream_sql = s.stream.sql if s.stream and not s.stream.closed else None
        stream_delivered = s.stream.delivered if stream_sql else 0
        # WAL 只记录已成功确认的语句；断裂时的在途语句尚未入日志，
        # 因此重建前缀天然不含在途语句，无需再按序号裁剪。

        # 当前打开事务的起点：最后一个 COMMIT/ROLLBACK 之后的第一条语句
        last_close_seq = 0
        for e in stmt_entries:
            if e.kind in (sp.COMMIT, sp.ROLLBACK):
                last_close_seq = e.seq
        # 会话持有打开事务（含 aborted：物理事务仍在，只允许 ROLLBACK 收敛）
        txn_open = s.txn_active or s.aborted

        for e in stmt_entries:
            kind = e.kind
            if kind == sp.SELECT:
                if e.sql == stream_sql:
                    res = b.execute(e.sql)
                    for _ in range(stream_delivered):
                        if not b.fetch(res.cursor_id, 1):
                            break
                    s.stream.cursor_id = res.cursor_id
                    s.stream.backend_id = b.id
                continue
            # 注意：BEGIN 本身在事务打开前写入 WAL（txn_active=False），
            # 因此边界语句只按"位于当前打开事务区域内"判定，不看 e.txn_active
            if kind in (sp.BEGIN, sp.SAVEPOINT, sp.RELEASE_SP, sp.ROLLBACK_TO):
                if e.seq > last_close_seq and txn_open:
                    b.execute(e.sql)
                continue
            if kind in (sp.COMMIT, sp.ROLLBACK):
                continue  # 已结束事务的边界，无需重放
            # SET 变量始终重建
            if kind == sp.SET_VAR:
                b.execute(e.sql)
                continue
            # 临时表 DDL：以会话当前逻辑目录为准——只重建仍存在的表，
            # 已 DROP 的不重放；这样历史上的 CREATE/DROP 往返不会冲突
            if kind == sp.CREATE_TABLE and (e.temp or e.note == "temp"):
                if e.table in s.temp_defs and e.table not in b.temp_defs:
                    b.execute(e.sql)
                continue
            if kind == sp.DROP_TABLE and e.table in s.temp_defs:
                # 目录里还在说明这个 DROP 属于已结束事务（被回滚），不重放
                continue
            # 临时表上的写：仅当该表在当前逻辑目录中才重放
            if e.note == "temp":
                if e.table in s.temp_defs and e.table in b.temp_defs:
                    b.execute(e.sql)
                continue
            # 以下都是持久对象：没有打开事务时一律不重放（效果已在共享存储）
            if not txn_open or e.seq <= last_close_seq:
                continue
            # 持久 DDL（CREATE/DROP TABLE）：只重放事务内执行的（带 undo，
            # ROLLBACK 可撤销）；事务外自动提交的 DDL 已在存储里，跳过。
            # 这里必须用 e.txn_active 区分，不能只看区域——BEGIN 之前的
            # 自动提交 DDL 也落在 last_close 之后，但不属于当前事务。
            if kind in (sp.CREATE_TABLE, sp.DROP_TABLE):
                if e.txn_active:
                    b.execute(e.sql)
                continue
            # 持久表上的写：事务内（未提交）才重放；自动提交写已落盘
            if kind in (sp.INSERT, sp.UPDATE, sp.DELETE):
                if e.txn_active:
                    b.execute(e.sql)

        # 同步逻辑目录
        s.vars = dict(b.vars)
        s.temp_defs = {k: list(v) for k, v in b.temp_defs.items()}
        s.txn_active = b.txn is not None
        # 会话级 aborted（断裂裁决产生）同步到物理连接：后端据此只接受 ROLLBACK
        if s.aborted and b.txn is not None:
            b.aborted = True

    # ============================================================ 执行路径

    def _next_idem_key(self, s: FrontendSession, parsed: sp.Parsed) -> str | None:
        """自动提交持久写需要幂等键；临时表写与事务内写不需要。"""
        if parsed.kind not in (sp.INSERT, sp.UPDATE, sp.DELETE):
            return None
        if s.txn_active:
            return None
        if parsed.table in s.temp_defs:
            return None
        self._idem_seq += 1
        return f"{s.id}:idem:{self._idem_seq}"

    def execute(self, s: FrontendSession, sql: str) -> Result | Stream:
        with s.lock:
            if s.closed:
                raise SessionGone("会话已关闭")
            s.last_active = time.monotonic()
            try:
                parsed = sp.parse(sql)
            except ValueError as e:
                raise QueryError(str(e)) from e

            idem = self._next_idem_key(s, parsed)
            # 在途标记独立于 WAL：语句发出到确认之间，断裂裁决靠它识别。
            # WAL 在语句*成功后*才追加，保证记录的 txn_active 是执行时真实状态。
            s.inflight = {"sql": sql, "kind": parsed.kind,
                          "txn_active": s.txn_active}

            # 先借连接（必要时按 WAL 重建事务/临时表，并同步 aborted），
            # 再做 aborted 守卫，保证守卫看到的是重建后的物理状态
            b = self._borrow_backend(s, label="execute")
            if s.aborted and parsed.kind not in (sp.ROLLBACK, sp.ROLLBACK_TO):
                from .errors import TransactionAborted
                s.inflight = None
                self._release_backend(s)
                raise TransactionAborted("事务已中止，请先 ROLLBACK")

            # 新语句开始：上一条语句遗留的取消标记到此为止
            s.cancel_pending = False
            b.clear_cancel()
            try:
                res = b.execute(sql, idem_key=idem)
            except BackendGone:
                return self._handle_backend_gone(s, parsed, sql)
            except QueryCancelled:
                # 取消只终止当前语句，标记清除后会话可继续使用
                s.cancel_pending = False
                b.clear_cancel()
                s.inflight = None
                # 事务内取消：物理事务进入 aborted，连接继续钉住等待 ROLLBACK
                if not s.txn_active:
                    self._release_backend(s)
                raise
            except QueryError:
                s.inflight = None
                if s.txn_active:
                    s.aborted = True
                else:
                    # 自动提交语句失败后连接上没有残留事务，可安全归还
                    self._release_backend(s)
                raise

            # 语句成功后才持久化；此时 b.txn 反映执行时的真实事务状态，
            # 重建过滤器据此区分事务内写与自动提交写
            touch_temp = parsed.table in s.temp_defs if parsed.table else False
            entry = self.wal.append(
                s.id, "STMT", sql=sql, kind=parsed.kind, idem_key=idem,
                temp=parsed.temp, table=parsed.table,
                columns=parsed.columns,
                txn_active=(b.txn is not None and parsed.kind != sp.BEGIN),
                note="temp" if touch_temp else "")
            s.inflight = None
            self._after_statement(s, parsed, res, b)
            return self._make_response(s, parsed, res, b)

    def _after_statement(self, s: FrontendSession, parsed: sp.Parsed,
                         res: Result, b: BackendSession) -> None:
        k = parsed.kind
        if k == sp.BEGIN:
            s.txn_active = True
            s.aborted = False
        elif k == sp.COMMIT:
            s.txn_active = False
            s.aborted = False
            self.wal.append(s.id, "COMMIT_DONE", txn_active=False)
            # 提交：临时表继续存在（PostgreSQL 默认 ON COMMIT PRESERVE ROWS）
            s.temp_defs = {t: cols for t, cols in s.temp_defs.items()
                           if t in b.temp_defs}
        elif k == sp.ROLLBACK:
            s.txn_active = False
            s.aborted = False
            self.wal.append(s.id, "ROLLBACK_DONE", txn_active=False)
            # 回滚：事务内创建的临时表随 undo 被撤销，逻辑目录同步删除
            s.temp_defs = {t: cols for t, cols in s.temp_defs.items()
                           if t in b.temp_defs}
        elif k == sp.SET_VAR:
            s.vars[parsed.var] = parsed.assignments[parsed.var]
        elif k == sp.CREATE_TABLE and parsed.temp:
            s.temp_defs[parsed.table] = list(parsed.columns)
        elif k == sp.DROP_TABLE and parsed.table in s.temp_defs:
            s.temp_defs.pop(parsed.table, None)
        # 保存点不改变会话级锚点集合（事务仍打开），无需额外处理

    def _make_response(self, s: FrontendSession, parsed: sp.Parsed,
                       res: Result, b: BackendSession) -> Result | Stream:
        if parsed.kind != sp.SELECT:
            # 非 SELECT：语句结束，按模式决定是否归还
            self._release_backend(s)
            return res
        # SELECT：登记逻辑流，物理游标留在当前连接上
        if s.stream is not None and not s.stream.closed:
            self._close_stream(s)
        st = Stream(stream_id=f"st_{uuid.uuid4().hex[:8]}", sql=parsed.text,
                    kind=parsed.kind, columns=res.columns,
                    total_rows=res.row_count, cursor_id=res.cursor_id,
                    backend_id=b.id)
        s.stream = st
        # REPLAY：语句即结束，连接可还（游标会随 discard 关闭，续读时重跑查询）
        # PIN/FIXED：游标是物理锚点，连接继续钉住
        self._release_backend(s)
        return st

    def _handle_backend_gone(self, s: FrontendSession, parsed: sp.Parsed,
                             sql: str) -> Result | Stream:
        """后端在语句执行中崩溃：判定请求可否重放，必要时重建连接。"""
        old = s.backend
        if old is not None:
            nb = self.pool.replace(old)
            s.backend = None
        verdict = classify_request(
            parsed.kind, inflight=True, txn_active=s.txn_active,
            aborted=s.aborted)
        s.inflight = None

        if verdict.verdict == "TERMINATE":
            # 重建连接以便会话继续（事务前缀可重放），但本请求终止
            if s.mode == FIXED:
                s.closed = True
                s.dead_reason = verdict.reason
                with self._lock:
                    self.sessions.pop(s.id, None)
                raise RequestTerminated(verdict.reason)
            b = self._borrow_backend(s, label="rebuild")
            if s.txn_active:
                s.aborted = True
            raise RequestTerminated(verdict.reason)

        # 可重放：重建后由调用语义决定下一步
        b = self._borrow_backend(s, label="replay")
        if parsed.kind == sp.SELECT:
            res = b.execute(sql)
            self._after_statement(s, parsed, res, b)
            return self._make_response(s, parsed, res, b)
        # 自动提交写：带幂等键重放
        idem = self._next_idem_key(s, parsed)
        # 复用首次的幂等键，保证后端去重生效
        prev = [e for e in self.wal.read_all()
                if e.session == s.id and e.etype == "STMT" and e.sql == sql]
        if prev and prev[-1].idem_key:
            idem = prev[-1].idem_key
        res = b.execute(sql, idem_key=idem)
        self._after_statement(s, parsed, res, b)
        return self._make_response(s, parsed, res, b)

    # ============================================================ 结果流

    def fetch(self, s: FrontendSession, limit: int = 1) -> list[dict]:
        with s.lock:
            if s.closed:
                raise SessionGone("会话已关闭")
            st = s.stream
            if st is None or st.closed:
                raise StreamClosed("没有打开的结果流")
            s.last_active = time.monotonic()
            # 取消意图挂在本次取数上；先记录，内部重建（重跑查询/跳过已读）不受影响
            cancel_wanted = s.cancel_pending
            b = self._borrow_backend(s, label="fetch")

            # 游标不在当前连接上（连接被回收/重启过）：重跑查询并跳到已读位置
            if st.cursor_id not in b.cursors:
                b.clear_cancel()  # 代理内部重建不响应取消
                res = b.execute(st.sql)
                st.cursor_id = res.cursor_id
                st.backend_id = b.id
                for _ in range(st.delivered):
                    if not b.fetch(st.cursor_id, 1):
                        break

            if cancel_wanted:
                b.request_cancel()  # 重建完成后，取消只作用于本次面向用户的取数
            try:
                rows = b.fetch(st.cursor_id, limit)
            except QueryCancelled:
                # 取消只终止当前这一次取数，标记清除后流仍可续读
                s.cancel_pending = False
                b.clear_cancel()
                raise
            except BackendGone:
                # 后端在取数途中崩溃：SELECT 只读可重放，重建后续读
                if s.backend is not None:
                    self.pool.replace(s.backend)
                    s.backend = None
                b2 = self._borrow_backend(s, label="fetch-replay")
                b2.clear_cancel()
                res = b2.execute(st.sql)
                st.cursor_id = res.cursor_id
                st.backend_id = b2.id
                for _ in range(st.delivered):
                    if not b2.fetch(st.cursor_id, 1):
                        break
                if cancel_wanted:
                    b2.request_cancel()
                rows = b2.fetch(st.cursor_id, limit)
            s.cancel_pending = False
            if s.backend is not None:
                s.backend.clear_cancel()
            st.delivered += len(rows)
            if st.delivered >= st.total_rows:
                self._close_stream(s)
                self._release_backend(s)
            elif s.mode == REPLAY:
                # 每次取数后连接都可回收
                self._release_backend(s)
            return rows

    def _close_stream(self, s: FrontendSession) -> None:
        if s.stream is None:
            return
        if s.backend is not None and s.stream.cursor_id in s.backend.cursors:
            s.backend.close_cursor(s.stream.cursor_id)
        s.stream.closed = True

    # ============================================================ 取消

    def client_cancel(self, s: FrontendSession) -> None:
        with s.lock:
            # 取消必须有目标：在途语句，或一个仍打开的结果流。
            # 没有目标时取消是空操作，绝不污染下一条新语句。
            target = s.inflight is not None or (
                s.stream is not None and not s.stream.closed)
            if not target:
                return
            # 会话级意图：即使连接已被回收，下次 fetch 借到连接后重新置位
            s.cancel_pending = True
            if s.backend is not None:
                s.backend.request_cancel()
            # 取消在途请求登记为已知终止，重连不再按在途请求裁决
            s.inflight = None

    # ============================================================ 故障注入

    def kill_backend(self, s: FrontendSession) -> str:
        """杀掉会话当前借用的后端连接（模拟后端进程崩溃/网络分区）。"""
        with s.lock:
            b = s.backend
            if b is None:
                raise ProxyError("该会话当前没有借用后端连接")
            bid = b.id
            b.kill()
            return bid

    # ============================================================ 代理重启

    def restart(self) -> dict:
        """模拟代理进程重启：池重建，按 WAL 恢复会话逻辑状态。

        FIXED 会话的绑定随进程消失而失效 => 会话清除（客户端报错重连）；
        PIN/REPLAY 会话的逻辑状态在 WAL 中 => 保留，重连后按需重建。
        """
        report = {"kept": [], "dropped": [], "reason": {}}
        with self._lock:
            old_sessions = list(self.sessions.values())
        kept: list[FrontendSession] = []
        for s in old_sessions:
            with s.lock:
                if s.mode == FIXED:
                    s.closed = True
                    s.dead_reason = "代理重启：固定会话的后端绑定丢失"
                    report["dropped"].append(s.id)
                    report["reason"][s.id] = s.dead_reason
                    self.wal.append(s.id, "CLOSE", note="restart-drop")
                    continue
                # 逻辑会话保留；物理连接与游标全部失效
                if s.backend is not None:
                    # 连接属于旧池，直接丢弃（旧池在下方 shutdown）
                    s.backend = None
                if s.stream is not None:
                    s.stream.cursor_id = None
                    s.stream.backend_id = None
                if s.inflight is not None:
                    # 在途请求留给重连时按判定表处理
                    pass
                s.frontend = None
                kept.append(s)
                report["kept"].append(s.id)

        # 重建池（模拟新进程重新建立后端连接；storage 为共享持久存储）
        self.pool.shutdown()
        self.pool = Pool(self.pool.size, self.storage,
                         op_latency=self.pool.op_latency,
                         acquire_timeout=self.pool.acquire_timeout)
        with self._lock:
            self.sessions = {s.id: s for s in kept}
        return report

    # ============================================================ 观测

    def session_state(self, session_id: str) -> dict:
        with self._lock:
            s = self.sessions.get(session_id)
        if s is None:
            raise SessionGone(f"会话 {session_id} 不存在")
        with s.lock:
            a = anchors_of(s.backend).as_dict() if s.backend else None
            return {
                "session": s.id,
                "mode": s.mode,
                "frontend_connected": s.frontend is not None and s.frontend.alive,
                "backend_id": s.backend.id if s.backend else None,
                "physical_anchors": a,
                "logical": s.logical_anchors(),
                "vars": dict(s.vars),
                "temp_defs": {k: list(v) for k, v in s.temp_defs.items()},
                "txn_active": s.txn_active,
                "aborted": s.aborted,
                "stream": (None if s.stream is None else
                           {"id": s.stream.stream_id, "sql": s.stream.sql,
                            "delivered": s.stream.delivered,
                            "total": s.stream.total_rows,
                            "remaining": s.stream.remaining,
                            "closed": s.stream.closed}),
                "inflight": None if s.inflight is None else dict(s.inflight),
                "pool": self.pool.snapshot(),
                "cleanup_preview": cleanup_actions(s.backend) if s.backend else [],
            }

    def storage_truth(self) -> dict:
        """持久存储里的真实表内容（演示中用于核对“已提交持久表”）。"""
        with self.storage.lock:
            return {
                "tables": {k: [dict(r) for r in v]
                           for k, v in self.storage.tables.items()},
                "idem_applied": sorted(self.storage.idem_applied),
            }

"""统一状态规则：物理锚点、连接释放条件、请求可重放性判定。

借还、事务结束、临时对象清理三条路径全部调用本模块的同一组函数，
保证“什么时候能还连接、什么时候必须清理、断裂后请求怎么办”只有一处事实来源。
"""

from __future__ import annotations

from dataclasses import dataclass

from . import sqlparser as sp
from .backend import BackendSession

# 池化模式
FIXED = "FIXED"      # 全程固定会话：连接从会话开始钉到会话结束
PIN = "PIN"          # 锚点钉住：有物理锚点期间不还，锚点清零即清理归还
REPLAY = "REPLAY"    # 状态重放：任何时刻都可还，重借时按 WAL 重建逻辑状态


@dataclass(frozen=True)
class AnchorState:
    open_txn: bool
    temp_tables: tuple[str, ...]
    open_cursors: tuple[str, ...]

    @property
    def pinned(self) -> bool:
        """存在任意物理锚点 => 连接不能归还。"""
        return self.open_txn or bool(self.temp_tables) or bool(self.open_cursors)

    def as_dict(self) -> dict:
        return {
            "open_txn": self.open_txn,
            "temp_tables": list(self.temp_tables),
            "open_cursors": list(self.open_cursors),
        }


def anchors_of(backend: BackendSession) -> AnchorState:
    a = backend.physical_anchors()
    return AnchorState(
        open_txn=bool(a["open_txn"]),
        temp_tables=tuple(a["temp_tables"]),
        open_cursors=tuple(a["open_cursors"]),
    )


# 可重放判定结果
REPLAYABLE = "REPLAYABLE"      # 幂等/只读/可重建，断裂后可重放
TERMINATE = "TERMINATE"        # 结果未知且不可安全重放，必须终止


@dataclass(frozen=True)
class ReplayVerdict:
    verdict: str
    reason: str


def classify_request(kind: str, inflight: bool, txn_active: bool,
                      aborted: bool = False) -> ReplayVerdict:
    """断裂/重启后，一条请求能否重放的统一判定表。

    参数
      kind:       sqlparser 语句类型
      inflight:   断裂发生时该语句是否正在后端执行（结果未知）
      txn_active: 会话是否处于打开的事务中
      aborted:    事务是否已进入 aborted 状态
    """
    # 事务控制语句
    if kind in (sp.BEGIN, sp.SAVEPOINT, sp.RELEASE_SP, sp.ROLLBACK_TO):
        return ReplayVerdict(REPLAYABLE, "事务边界/保存点可由 WAL 前缀无损重建")
    if kind == sp.ROLLBACK:
        return ReplayVerdict(REPLAYABLE, "回滚是幂等收敛操作，可安全重发")
    if kind == sp.COMMIT:
        if inflight:
            return ReplayVerdict(
                TERMINATE,
                "COMMIT 在途断裂：提交是否落盘未知，重放可能双提交，必须终止并人工核对")
        return ReplayVerdict(REPLAYABLE, "未发出的 COMMIT 可随事务前缀重放")

    # 会话变量
    if kind == sp.SET_VAR:
        return ReplayVerdict(REPLAYABLE, "SET 可由 WAL 前缀直接重放")

    # 临时对象 DDL：逻辑目录里有定义，重借连接时重建
    if kind == sp.CREATE_TABLE:
        return ReplayVerdict(REPLAYABLE, "临时表 DDL 记录在逻辑目录，换连接后可重建")
    if kind == sp.DROP_TABLE:
        return ReplayVerdict(REPLAYABLE, "DROP 按表名幂等，重放以目录为准")

    # 只读查询
    if kind == sp.SELECT:
        return ReplayVerdict(REPLAYABLE, "只读查询天然幂等，可整查询重跑（游标从头开始）")

    # 写操作（INSERT/UPDATE/DELETE）
    if kind in (sp.INSERT, sp.UPDATE, sp.DELETE):
        if not inflight:
            return ReplayVerdict(REPLAYABLE, "尚未发到后端的写可随前缀重放")
        if txn_active:
            return ReplayVerdict(
                TERMINATE,
                "事务内写在途断裂：无法确认写是否已生效，回滚事务并终止请求")
        # 自动提交写：靠幂等键去重后安全重放
        return ReplayVerdict(
            REPLAYABLE,
            "自动提交写带幂等键，后端去重后可安全重放")

    if aborted:
        return ReplayVerdict(TERMINATE, "事务已 aborted，除 ROLLBACK 外的请求一律终止")

    return ReplayVerdict(TERMINATE, f"未知语句类型 {kind}，保守终止")  # pragma: no cover


def cleanup_actions(backend: BackendSession) -> list[str]:
    """归还连接前必须执行的清理动作清单（与 discard_all 对应，便于演示/审计）。"""
    a = anchors_of(backend)
    actions: list[str] = []
    if a.open_txn:
        actions.append("回滚未结束事务并清空保存点")
    if a.temp_tables:
        actions.append(f"删除临时表 {list(a.temp_tables)}")
    if a.open_cursors:
        actions.append(f"关闭结果游标 {list(a.open_cursors)}")
    actions.append("复位会话变量与取消信号")
    return actions

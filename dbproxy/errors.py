"""代理对外抛出的异常层级。"""


class ProxyError(Exception):
    """所有代理错误的基类。"""


class PoolExhausted(ProxyError):
    """连接池已达借用上限，等待超时仍无空闲连接。"""


class SessionGone(ProxyError):
    """会话不存在、已关闭或空闲超时被回收。"""


class RequestTerminated(ProxyError):
    """断裂后请求不可重放，必须终止。reason 给出判定依据。"""

    def __init__(self, reason: str):
        super().__init__(reason)
        self.reason = reason


class QueryCancelled(ProxyError):
    """客户端主动取消当前语句。"""


class BackendGone(ProxyError):
    """后端连接在操作过程中被杀/丢失，语句结果未知。"""


class QueryError(ProxyError):
    """SQL 本身报错（语法、表不存在等）。"""


class TransactionAborted(QueryError):
    """事务已进入 aborted 状态，只允许 ROLLBACK / ROLLBACK TO SAVEPOINT。"""


class StreamClosed(ProxyError):
    """结果流已关闭或耗尽。"""

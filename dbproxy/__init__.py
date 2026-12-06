"""dbproxy —— 支持临时表与保存点的数据库连接代理（教学/仿真实现）。"""

from .proxy import Proxy, PoolMode
from .errors import (
    ProxyError,
    PoolExhausted,
    SessionGone,
    RequestTerminated,
    QueryCancelled,
    QueryError,
    TransactionAborted,
    BackendGone,
    StreamClosed,
)

__all__ = [
    "Proxy",
    "PoolMode",
    "ProxyError",
    "PoolExhausted",
    "SessionGone",
    "RequestTerminated",
    "QueryCancelled",
    "QueryError",
    "TransactionAborted",
    "BackendGone",
    "StreamClosed",
]

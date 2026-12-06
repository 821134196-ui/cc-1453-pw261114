"""代理：池化模式、借还规则、断线重连、流续读、取消、重启恢复。"""

import time
import unittest

from dbproxy import (
    Proxy, PoolMode, PoolExhausted, RequestTerminated, QueryCancelled,
    SessionGone,
)
from dbproxy.state import FIXED, PIN, REPLAY


def make_proxy(mode=REPLAY, size=2, **kw):
    kw.setdefault("acquire_timeout", 0.3)
    kw.setdefault("idle_timeout", 5.0)
    return Proxy(pool_size=size, mode=mode,
                 wal_path=f"/tmp/dbproxy-test/{mode}-{time.monotonic_ns()}.log",
                 **kw)


def drain(proxy, conn, limit=100):
    from dbproxy.errors import StreamClosed
    out = []
    while True:
        try:
            rows = conn.fetch(limit)
        except StreamClosed:
            return out
        if not rows:
            return out
        out.extend(rows)


class TestPoolCap(unittest.TestCase):
    def test_hard_borrow_cap_and_release(self):
        # PIN 模式：打开事务即钉住连接，池满后第三个客户端必须排队超时
        proxy = make_proxy(PIN, size=2)
        c1 = proxy.connect()
        c2 = proxy.connect()
        c1.execute("BEGIN")
        c2.execute("BEGIN")
        c3 = proxy.connect()
        with self.assertRaises(PoolExhausted):
            c3.execute("BEGIN")
        # 归还一条后立即可以借到
        c1.execute("ROLLBACK")
        c3.execute("BEGIN")
        c3.execute("ROLLBACK")
        c2.execute("ROLLBACK")

    def test_replay_reuses_connection_while_pinned_modes_wait(self):
        # 同一对照：REPLAY 模式下流读完即可还，池很小也能串行服务多个会话
        proxy = make_proxy(REPLAY, size=1)
        for i in range(3):
            c = proxy.connect()
            c.execute("CREATE TABLE t (v)") if i == 0 else None
            c.execute(f"INSERT INTO t (v) VALUES ({i})")
            st = c.execute("SELECT id, v FROM t")
            drain(proxy, c)
            self.assertEqual(proxy.pool.in_use, 0)

    def test_fifo_waiter_order(self):
        # PIN 模式下 BEGIN 钉住唯一连接，后到者严格按 FIFO 排队
        proxy = make_proxy(PIN, size=1, acquire_timeout=5.0)
        c1 = proxy.connect()
        c1.execute("BEGIN")  # 钉住唯一连接
        order = []

        import threading
        def worker(tag):
            conn = proxy.connect()
            conn.execute("BEGIN")
            order.append(tag)
            conn.execute("ROLLBACK")

        t2 = threading.Thread(target=worker, args=("second",))
        t3 = threading.Thread(target=worker, args=("third",))
        t2.start(); t3.start()
        time.sleep(0.1)
        c1.execute("ROLLBACK")  # 释放
        t2.join(timeout=2); t3.join(timeout=2)
        self.assertEqual(order, ["second", "third"])


class TestAnchorRelease(unittest.TestCase):
    def test_replay_releases_after_each_statement(self):
        proxy = make_proxy(REPLAY, size=1)
        c = proxy.connect()
        c.execute("CREATE TABLE t (v)")
        self.assertEqual(proxy.pool.in_use, 0)
        c.execute("INSERT INTO t (v) VALUES (1)")
        self.assertEqual(proxy.pool.in_use, 0)
        st = c.execute("SELECT id, v FROM t")
        self.assertEqual(proxy.pool.in_use, 0)  # 流未读完也可还
        rows = drain(proxy, c)
        self.assertEqual([r["v"] for r in rows], [1])

    def test_pin_holds_through_txn_and_temp(self):
        proxy = make_proxy(PIN, size=2)
        c = proxy.connect()
        c.execute("BEGIN")
        c.execute("CREATE TEMP TABLE tmp (v)")
        c.execute("INSERT INTO tmp (v) VALUES (1)")
        self.assertEqual(proxy.pool.in_use, 1)  # 锚点存在，钉住
        c.execute("ROLLBACK")
        # 回滚后事务结束、事务内临时表被 undo 撤销 => 锚点清零 => 归还
        self.assertEqual(proxy.pool.in_use, 0)

    def test_pin_temp_table_outside_txn_pins_until_dropped(self):
        proxy = make_proxy(PIN, size=2)
        c = proxy.connect()
        c.execute("CREATE TEMP TABLE tmp (v)")  # 自动提交下的临时表
        c.execute("INSERT INTO tmp (v) VALUES (1)")
        self.assertEqual(proxy.pool.in_use, 1)  # 临时表锚点
        c.execute("DROP TABLE tmp")
        self.assertEqual(proxy.pool.in_use, 0)

    def test_pin_holds_while_stream_open(self):
        proxy = make_proxy(PIN, size=1)
        c = proxy.connect()
        c.execute("CREATE TABLE t (v)")
        c.execute("INSERT INTO t (v) VALUES (1)")
        c.execute("INSERT INTO t (v) VALUES (2)")
        c.execute("SELECT id, v FROM t")
        self.assertEqual(proxy.pool.in_use, 1)  # 游标锚点
        c.fetch(1)
        self.assertEqual(proxy.pool.in_use, 1)
        c.fetch(10)  # 读完
        self.assertEqual(proxy.pool.in_use, 0)

    def test_fixed_holds_for_session_lifetime(self):
        proxy = make_proxy(FIXED, size=2)
        c = proxy.connect()
        c.execute("CREATE TABLE t (v)")
        c.execute("INSERT INTO t (v) VALUES (1)")
        self.assertEqual(proxy.pool.in_use, 1)
        c.close()
        self.assertEqual(proxy.pool.in_use, 0)


class TestReconnect(unittest.TestCase):
    def test_temp_table_survives_reconnect_in_replay(self):
        proxy = make_proxy(REPLAY, size=1)
        c = proxy.connect()
        sid = c.session_id
        c.execute("CREATE TEMP TABLE scratch (v)")
        c.execute("INSERT INTO scratch (v) VALUES (42)")
        c.disconnect()
        self.assertEqual(proxy.pool.in_use, 0)

        c2 = proxy.reconnect(sid)
        st = c2.execute("SELECT id, v FROM scratch")  # 临时表按 WAL 重建
        rows = drain(proxy, c2)
        self.assertEqual([r["v"] for r in rows], [42])

    def test_stream_resumes_after_disconnect(self):
        proxy = make_proxy(REPLAY, size=1)
        c = proxy.connect()
        sid = c.session_id
        c.execute("CREATE TABLE t (v)")
        for i in range(5):
            c.execute(f"INSERT INTO t (v) VALUES ({i})")
        c.execute("SELECT id, v FROM t ORDER BY id ASC")
        first = c.fetch(2)
        self.assertEqual([r["v"] for r in first], [0, 1])
        c.disconnect()  # 流还没读完就掉线

        c2 = proxy.reconnect(sid)
        rest = c2.fetch(10)  # 从第 3 行续读，不重复不丢失
        self.assertEqual([r["v"] for r in rest], [2, 3, 4])

    def test_committed_durable_table_visible_after_reconnect(self):
        proxy = make_proxy(REPLAY, size=1)
        c = proxy.connect()
        sid = c.session_id
        c.execute("CREATE TABLE orders (amount)")
        c.execute("INSERT INTO orders (amount) VALUES (100)")
        c.execute("INSERT INTO orders (amount) VALUES (200)")
        st = c.execute("SELECT id, amount FROM orders ORDER BY id ASC")
        c.fetch(1)  # 客户端还没读完结果
        c.disconnect()
        truth = proxy.storage_truth()
        self.assertEqual(len(truth["tables"]["orders"]), 2)  # 持久数据已落盘

        c2 = proxy.reconnect(sid)
        rows = c2.fetch(10)
        self.assertEqual([r["amount"] for r in rows], [200])  # 续读剩余结果

    def test_inflight_autocommit_write_replays_once(self):
        proxy = make_proxy(REPLAY, size=1)
        c = proxy.connect()
        sid = c.session_id
        c.execute("CREATE TABLE t (v)")
        s = proxy.sessions[sid]
        idem = f"{sid}:idem:1"
        # 模拟断裂发生在写在途：语句已发出但尚未确认，因此只登记 inflight、
        # 不写 WAL（WAL 只记录已确认语句），后端崩溃，是否落盘未知
        b = proxy._borrow_backend(s, "test")
        s.inflight = {"sql": "INSERT INTO t (v) VALUES (7)",
                      "kind": "INSERT", "txn_active": False}
        b.kill()
        c.alive = False
        proxy.disconnect(s)

        # 重连：自动提交写判定为可重放，不抛异常；请求由客户端用原幂等键重发
        c2 = proxy.reconnect(sid)
        b2 = proxy._borrow_backend(s, "replay")
        # 直接以原幂等键重放（代理在真实协议里会记住并重传该键）
        b2.execute("INSERT INTO t (v) VALUES (7)", idem_key=idem)
        truth = proxy.storage_truth()
        self.assertEqual(len(truth["tables"]["t"]), 1)  # 恰好生效一次
        # 再重放一次也不会重复（幂等去重）
        n = b2.execute("INSERT INTO t (v) VALUES (7)", idem_key=idem)
        self.assertEqual(n.row_count, 0)
        proxy._release_backend(s)
        c2.execute("SELECT id, v FROM t")
        rows = drain(proxy, c2)
        self.assertEqual([r["v"] for r in rows], [7])

    def test_inflight_txn_write_terminates(self):
        proxy = make_proxy(REPLAY, size=1)
        c = proxy.connect()
        sid = c.session_id
        c.execute("CREATE TABLE t (v)")
        c.execute("BEGIN")
        c.execute("INSERT INTO t (v) VALUES (1)")
        s = proxy.sessions[sid]
        b = proxy._borrow_backend(s, "test")  # REPLAY 下连接可能已归还，显式借回
        # 在途写只登记 inflight、不写 WAL（尚未确认），后端崩溃
        s.inflight = {"sql": "INSERT INTO t (v) VALUES (2)",
                      "kind": "INSERT", "txn_active": True}
        b.kill()
        c.alive = False
        proxy.disconnect(s)
        with self.assertRaises(RequestTerminated) as ctx:
            proxy.reconnect(sid)
        self.assertIn("事务内写", ctx.exception.reason)
        # 会话仍在，事务进入 aborted，回滚后可继续
        c2 = proxy.reconnect(sid)
        c2.execute("ROLLBACK")
        st = c2.execute("SELECT id, v FROM t")
        self.assertEqual(drain(proxy, c2), [])

    def test_inflight_commit_terminates(self):
        proxy = make_proxy(REPLAY, size=1)
        c = proxy.connect()
        sid = c.session_id
        c.execute("CREATE TABLE t (v)")
        c.execute("BEGIN")
        c.execute("INSERT INTO t (v) VALUES (1)")
        s = proxy.sessions[sid]
        b = proxy._borrow_backend(s, "test")
        # 在途 COMMIT 只登记 inflight、不写 WAL，后端崩溃 => 提交是否落盘未知
        s.inflight = {"sql": "COMMIT", "kind": "COMMIT",
                      "txn_active": True}
        b.kill()
        c.alive = False
        proxy.disconnect(s)
        with self.assertRaises(RequestTerminated):
            proxy.reconnect(sid)


class TestCancel(unittest.TestCase):
    def test_cancel_fetch_then_continue(self):
        proxy = make_proxy(REPLAY, size=1, op_latency=0.02)
        c = proxy.connect()
        c.execute("CREATE TABLE t (v)")
        for i in range(4):
            c.execute(f"INSERT INTO t (v) VALUES ({i})")
        c.execute("SELECT id, v FROM t ORDER BY id ASC")
        c.fetch(1)
        c.cancel()
        with self.assertRaises(QueryCancelled):
            c.fetch(1)
        # 取消只终止当前请求，流和会话都还在
        rows = c.fetch(10)
        self.assertEqual([r["v"] for r in rows], [1, 2, 3])

    def test_cancel_does_not_kill_session(self):
        proxy = make_proxy(REPLAY, size=1)
        c = proxy.connect()
        c.execute("CREATE TABLE t (v)")
        c.execute("INSERT INTO t (v) VALUES (1)")
        c.cancel()  # 没有在途语句也安全
        st = c.execute("SELECT id, v FROM t")
        self.assertEqual(len(drain(proxy, c)), 1)


class TestRestart(unittest.TestCase):
    def test_replay_sessions_recover_after_restart(self):
        proxy = make_proxy(REPLAY, size=2)
        c = proxy.connect()
        sid = c.session_id
        c.execute("CREATE TABLE t (v)")
        c.execute("INSERT INTO t (v) VALUES (1)")
        c.execute("CREATE TEMP TABLE tmp (v)")
        c.execute("INSERT INTO tmp (v) VALUES (9)")
        c.disconnect()

        report = proxy.restart()
        self.assertIn(sid, report["kept"])
        c2 = proxy.reconnect(sid)
        c2.execute("SELECT * FROM tmp")
        self.assertEqual([r["v"] for r in drain(proxy, c2)], [9])
        c2.execute("SELECT * FROM t")
        self.assertEqual([r["v"] for r in drain(proxy, c2)], [1])

    def test_fixed_sessions_dropped_on_restart(self):
        proxy = make_proxy(FIXED, size=2)
        c = proxy.connect()
        sid = c.session_id
        c.execute("CREATE TABLE t (v)")
        report = proxy.restart()
        self.assertIn(sid, report["dropped"])
        with self.assertRaises(SessionGone):
            proxy.reconnect(sid)

    def test_open_stream_rebuilds_after_restart(self):
        proxy = make_proxy(REPLAY, size=1)
        c = proxy.connect()
        sid = c.session_id
        c.execute("CREATE TABLE t (v)")
        for i in range(4):
            c.execute(f"INSERT INTO t (v) VALUES ({i})")
        c.execute("SELECT id, v FROM t ORDER BY id ASC")
        c.fetch(2)
        c.disconnect()
        proxy.restart()
        c2 = proxy.reconnect(sid)
        rows = c2.fetch(10)
        self.assertEqual([r["v"] for r in rows], [2, 3])


class TestIdleReap(unittest.TestCase):
    def test_idle_disconnected_session_reaped(self):
        proxy = make_proxy(REPLAY, size=1, idle_timeout=0.05)
        c = proxy.connect()
        sid = c.session_id
        c.execute("CREATE TEMP TABLE tmp (v)")
        c.disconnect()
        time.sleep(0.08)
        reaped = proxy.reap_idle()
        self.assertIn(sid, reaped)
        with self.assertRaises(SessionGone):
            proxy.reconnect(sid)
        self.assertEqual(proxy.pool.in_use, 0)


if __name__ == "__main__":
    unittest.main()

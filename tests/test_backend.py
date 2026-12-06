"""后端会话：事务、保存点、临时表、游标、取消、崩溃。"""

import unittest

from dbproxy.backend import BackendSession, Storage
from dbproxy.errors import QueryCancelled, QueryError, TransactionAborted
from dbproxy import sqlparser as sp


class TestBackend(unittest.TestCase):
    def setUp(self):
        self.storage = Storage()
        self.be = BackendSession("be-test", self.storage)

    def test_autocommit_persistent_rows(self):
        self.be.execute("CREATE TABLE users (name, age)")
        self.be.execute("INSERT INTO users (name, age) VALUES (alice, 30)")
        self.be.execute("INSERT INTO users (name, age) VALUES (bob, 25)")
        res = self.be.execute("SELECT * FROM users ORDER BY age ASC")
        rows = self.be.fetch(res.cursor_id, 10)
        self.assertEqual([r["name"] for r in rows], ["bob", "alice"])
        self.assertTrue(all("id" in r for r in rows))  # 每行带全局唯一 id
        self.assertEqual(len({r["id"] for r in rows}), 2)

    def test_temp_table_is_session_local(self):
        self.be.execute("CREATE TEMP TABLE scratch (v)")
        self.be.execute("INSERT INTO scratch (v) VALUES (1)")
        res = self.be.execute("SELECT id, v FROM scratch")
        self.assertEqual(len(self.be.fetch(res.cursor_id, 10)), 1)
        # 共享存储里看不到临时表
        self.assertNotIn("scratch", self.storage.tables)

    def test_txn_commit_and_rollback(self):
        self.be.execute("CREATE TABLE t (v)")
        self.be.execute("BEGIN")
        self.be.execute("INSERT INTO t (v) VALUES (1)")
        self.be.execute("ROLLBACK")
        self.assertEqual(self.storage.tables["t"], [])

        self.be.execute("BEGIN")
        self.be.execute("INSERT INTO t (v) VALUES (2)")
        self.be.execute("COMMIT")
        self.assertEqual([r["v"] for r in self.storage.tables["t"]], [2])

    def test_savepoint_partial_rollback(self):
        self.be.execute("CREATE TABLE t (v)")
        self.be.execute("BEGIN")
        self.be.execute("INSERT INTO t (v) VALUES (1)")
        self.be.execute("SAVEPOINT sp1")
        self.be.execute("INSERT INTO t (v) VALUES (2)")
        self.be.execute("UPDATE t SET v = 9 WHERE id = 1")
        self.be.execute("ROLLBACK TO SAVEPOINT sp1")
        self.be.execute("COMMIT")
        rows = self.storage.tables["t"]
        self.assertEqual([r["v"] for r in rows], [1])

    def test_savepoint_restores_ddl_and_vars(self):
        self.be.execute("BEGIN")
        self.be.execute("CREATE TEMP TABLE tmp (v)")
        self.be.execute("SAVEPOINT sp1")
        self.be.execute("INSERT INTO tmp (v) VALUES (1)")
        self.be.execute("SET app.user = alice")
        self.be.execute("ROLLBACK TO SAVEPOINT sp1")
        self.assertIn("tmp", self.be.temp_tables)       # 保存点之前的临时表还在
        self.assertEqual(self.be.temp_tables["tmp"], [])
        self.assertNotIn("app.user", self.be.vars)      # 保存点之后的 SET 被撤销
        self.be.execute("ROLLBACK")

    def test_error_aborts_txn(self):
        self.be.execute("CREATE TABLE t (v)")
        self.be.execute("BEGIN")
        with self.assertRaises(QueryError):
            self.be.execute("INSERT INTO nope (v) VALUES (1)")
        with self.assertRaises(TransactionAborted):
            self.be.execute("INSERT INTO t (v) VALUES (1)")
        self.be.execute("ROLLBACK")
        self.assertEqual(self.storage.tables["t"], [])

    def test_update_delete_undo(self):
        self.be.execute("CREATE TABLE t (v)")
        self.be.execute("INSERT INTO t (v) VALUES (1)")
        self.be.execute("INSERT INTO t (v) VALUES (2)")
        self.be.execute("BEGIN")
        self.be.execute("UPDATE t SET v = 9 WHERE id = 1")
        self.be.execute("DELETE FROM t WHERE id = 2")
        self.be.execute("ROLLBACK")
        vals = sorted(r["v"] for r in self.storage.tables["t"])
        self.assertEqual(vals, [1, 2])

    def test_cursor_fetch_lazy_and_cancel(self):
        be = BackendSession("be-slow", self.storage, op_latency=0.02)
        be.execute("CREATE TABLE t (v)")
        for i in range(3):
            be.execute(f"INSERT INTO t (v) VALUES ({i})")
        res = be.execute("SELECT id, v FROM t")
        self.assertEqual(len(be.fetch(res.cursor_id, 2)), 2)
        be.request_cancel()
        with self.assertRaises(QueryCancelled):
            be.fetch(res.cursor_id, 1)
        be.clear_cancel()
        # 游标位置不受取消影响，可继续读
        rows = be.fetch(res.cursor_id, 5)
        self.assertEqual([r["v"] for r in rows], [2])

    def test_kill_discards_temp_and_cursor(self):
        self.be.execute("CREATE TEMP TABLE tmp (v)")
        res = self.be.execute("SELECT id, v FROM tmp")
        self.be.kill()
        self.assertFalse(self.be.alive)
        self.assertEqual(self.be.temp_tables, {})
        self.assertNotIn(res.cursor_id, self.be.cursors)

    def test_discard_all_resets_session(self):
        self.be.execute("BEGIN")
        self.be.execute("CREATE TEMP TABLE tmp (v)")
        self.be.execute("SET app.user = alice")
        res = self.be.execute("SELECT id, v FROM tmp")
        self.be.discard_all()
        self.assertIsNone(self.be.txn)
        self.assertEqual(self.be.temp_tables, {})
        self.assertEqual(self.be.vars, {})
        self.assertNotIn(res.cursor_id, self.be.cursors)

    def test_idempotent_key_dedup(self):
        self.be.execute("CREATE TABLE t (v)")
        self.be.execute("INSERT INTO t (v) VALUES (1)", idem_key="k1")
        n = self.be.execute("INSERT INTO t (v) VALUES (1)", idem_key="k1")
        self.assertEqual(n.row_count, 0)  # 同幂等键重放 => 跳过
        self.assertEqual(len(self.storage.tables["t"]), 1)


if __name__ == "__main__":
    unittest.main()

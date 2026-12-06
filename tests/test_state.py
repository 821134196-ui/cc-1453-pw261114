"""统一状态规则：锚点与可重放性判定表。"""

import unittest

from dbproxy import sqlparser as sp
from dbproxy.state import (
    REPLAYABLE, TERMINATE, AnchorState, classify_request, anchors_of,
)
from dbproxy.backend import BackendSession, Storage


class TestStateRules(unittest.TestCase):
    def test_anchor_pin_logic(self):
        self.assertFalse(AnchorState(False, (), ()).pinned)
        self.assertTrue(AnchorState(True, (), ()).pinned)
        self.assertTrue(AnchorState(False, ("tmp",), ()).pinned)
        self.assertTrue(AnchorState(False, (), ("cur1",)).pinned)

    def test_anchors_of_backend(self):
        be = BackendSession("x", Storage())
        self.assertFalse(anchors_of(be).pinned)
        be.execute("BEGIN")
        self.assertTrue(anchors_of(be).open_txn)
        be.execute("CREATE TEMP TABLE tmp (v)")
        self.assertIn("tmp", anchors_of(be).temp_tables)
        be.execute("ROLLBACK")
        # 回滚后临时表随事务撤销，锚点清零
        self.assertFalse(anchors_of(be).pinned)

    def test_replay_table_readonly_and_boundary(self):
        self.assertEqual(classify_request(sp.SELECT, True, False).verdict, REPLAYABLE)
        self.assertEqual(classify_request(sp.BEGIN, True, False).verdict, REPLAYABLE)
        self.assertEqual(classify_request(sp.SET_VAR, True, False).verdict, REPLAYABLE)
        self.assertEqual(classify_request(sp.CREATE_TABLE, True, True).verdict, REPLAYABLE)
        self.assertEqual(classify_request(sp.ROLLBACK, True, True).verdict, REPLAYABLE)

    def test_replay_table_writes(self):
        # 自动提交写在途：幂等键 => 可重放
        v = classify_request(sp.INSERT, inflight=True, txn_active=False)
        self.assertEqual(v.verdict, REPLAYABLE)
        # 事务内写在途：终止
        v = classify_request(sp.INSERT, inflight=True, txn_active=True)
        self.assertEqual(v.verdict, TERMINATE)
        # 未发出的写：可重放
        self.assertEqual(classify_request(sp.INSERT, False, True).verdict, REPLAYABLE)

    def test_replay_table_commit(self):
        self.assertEqual(classify_request(sp.COMMIT, inflight=False,
                                          txn_active=True).verdict, REPLAYABLE)
        v = classify_request(sp.COMMIT, inflight=True, txn_active=True)
        self.assertEqual(v.verdict, TERMINATE)
        self.assertIn("COMMIT", v.reason)


if __name__ == "__main__":
    unittest.main()

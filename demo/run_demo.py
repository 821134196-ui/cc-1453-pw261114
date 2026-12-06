"""小连接池演示：结果流未读完、客户端取消、代理重启 + 三模式等待成本对比。

运行：python3 -m demo.run_demo
全程使用纯仿真后端（无外部依赖），池大小固定为 2。
"""

from __future__ import annotations

import time

from dbproxy import Proxy, PoolExhausted, QueryCancelled, RequestTerminated
from dbproxy.state import FIXED, PIN, REPLAY

POOL_SIZE = 2
WAL_DIR = "/tmp/dbproxy-demo"


def banner(title: str) -> None:
    print("\n" + "=" * 72)
    print(f"  {title}")
    print("=" * 72)


def show_state(proxy: Proxy, sid: str, note: str) -> None:
    st = proxy.session_state(sid)
    pa = st["physical_anchors"]
    pool = st["pool"]
    print(f"  [{note}] 后端={st['backend_id'] or '—':>4} "
          f"物理锚点 事务={bool(pa and pa['open_txn'])} "
          f"临时表={pa['temp_tables'] if pa else []} "
          f"游标={pa['open_cursors'] if pa else []} "
          f"| 池 在用={pool['in_use']}/{pool['size']} 空闲={pool['idle']}")


# ---------------------------------------------------------------- 场景一

def scenario_unread_stream() -> None:
    banner("场景一：结果流未读完 + 前端掉线重连（REPLAY 模式，池=2）")
    proxy = Proxy(pool_size=POOL_SIZE, mode=REPLAY,
                  wal_path=f"{WAL_DIR}/s1.log", acquire_timeout=2.0)
    c = proxy.connect()
    sid = c.session_id

    c.execute("CREATE TABLE orders (amount)")
    for i in range(6):
        c.execute(f"INSERT INTO orders (amount) VALUES ({100 * (i + 1)})")
    print("  已提交持久表 orders（6 行），随后开一个只读结果流")
    c.execute("SELECT id, amount FROM orders ORDER BY id ASC")
    first = c.fetch(2)
    print(f"  第 1 次 fetch 拿到 2 行: {[r['amount'] for r in first]}")
    show_state(proxy, sid, "流未读完")

    print("  --- 前端连接突然掉线（会话与逻辑流仍在代理侧存活）---")
    c.disconnect()
    show_state(proxy, sid, "掉线后")

    print("  --- 客户端凭 session_id 重连，继续读同一个流 ---")
    c2 = proxy.reconnect(sid)
    rest = c2.fetch(10)
    print(f"  重连后续读，拿到剩余 4 行: {[r['amount'] for r in rest]}")
    truth = proxy.storage_truth()
    print(f"  持久存储核对：orders 仍有 {len(truth['tables']['orders'])} 行"
          f"（已提交数据不受掉线影响）")
    c2.close()
    print("  结论：SELECT 只读天然可重放；流按 SQL 重跑并跳过已读位置，不重不漏。")


# ---------------------------------------------------------------- 场景二

def scenario_cancel() -> None:
    banner("场景二：客户端取消（REPLAY 模式，带后端处理延迟）")
    proxy = Proxy(pool_size=POOL_SIZE, mode=REPLAY,
                  wal_path=f"{WAL_DIR}/s2.log", op_latency=0.03,
                  acquire_timeout=2.0)
    c = proxy.connect()
    sid = c.session_id
    c.execute("CREATE TABLE big (v)")
    for i in range(8):
        c.execute(f"INSERT INTO big (v) VALUES ({i})")
    c.execute("SELECT id, v FROM big ORDER BY id ASC")
    print("  打开 8 行的结果流，先取 2 行:", [r["v"] for r in c.fetch(2)])

    print("  --- 客户端发出取消，下一次取数应被打断 ---")
    c.cancel()
    try:
        c.fetch(1)
    except QueryCancelled:
        print("  取数被 QueryCancelled 打断（取消只终止当前这一次请求）")

    print("  --- 取消后流和会话都还在，可继续续读 ---")
    rows = c.fetch(10)
    print(f"  续读拿到剩余行: {[r['v'] for r in rows]}（从第 3 行开始，无重复）")
    c.close()
    print("  结论：取消是请求级信号，不杀连接、不毁会话；标记在取数后立即清除。")


# ---------------------------------------------------------------- 场景三

def scenario_restart() -> None:
    banner("场景三：代理进程重启，按 WAL 恢复会话")
    for mode in (REPLAY, FIXED):
        proxy = Proxy(pool_size=POOL_SIZE, mode=mode,
                      wal_path=f"{WAL_DIR}/s3-{mode}.log", acquire_timeout=2.0)
        c = proxy.connect()
        sid = c.session_id
        c.execute("CREATE TABLE t (v)")
        c.execute("INSERT INTO t (v) VALUES (1)")
        c.execute("CREATE TEMP TABLE scratch (v)")
        c.execute("INSERT INTO scratch (v) VALUES (99)")
        c.disconnect()
        print(f"  [{mode}] 会话 {sid} 留有临时表 scratch，代理重启 …")
        report = proxy.restart()
        if sid in report["kept"]:
            c2 = proxy.reconnect(sid)
            c2.execute("SELECT id, v FROM scratch")
            tmp = c2.drain()
            c2.execute("SELECT id, v FROM t")
            dur = c2.drain()
            print(f"    会话保留并恢复：临时表={[r['v'] for r in tmp]} "
                  f"持久表={[r['v'] for r in dur]}")
            c2.close()
        else:
            print(f"    会话被清除（{report['reason'].get(sid)}），"
                  f"客户端只能报错后新建会话")
    print("  结论：REPLAY/PIN 的逻辑状态在 WAL 中可重建；FIXED 的物理绑定随进程消失。")


# ------------------------------------------------- 在途请求重放/终止裁决

def scenario_replay_verdict() -> None:
    banner("场景四：断裂后哪些请求可重放、哪些必须终止")
    proxy = Proxy(pool_size=POOL_SIZE, mode=REPLAY,
                  wal_path=f"{WAL_DIR}/s4.log", acquire_timeout=2.0)

    # 1) 自动提交持久写：幂等键 => 可重放
    c = proxy.connect()
    sid = c.session_id
    c.execute("CREATE TABLE t (v)")
    s = proxy.sessions[sid]
    idem = f"{sid}:idem:demo"
    b = proxy._borrow_backend(s, "demo")
    s.inflight = {"sql": "INSERT INTO t (v) VALUES (7)",
                  "kind": "INSERT", "txn_active": False}
    b.kill()
    c.alive = False
    proxy.disconnect(s)
    c2 = proxy.reconnect(sid)  # 不抛异常
    b2 = proxy._borrow_backend(s, "demo")
    b2.execute("INSERT INTO t (v) VALUES (7)", idem_key=idem)
    b2.execute("INSERT INTO t (v) VALUES (7)", idem_key=idem)  # 幂等去重
    print(f"  自动提交写在途断裂：可重放，幂等键去重后表行数="
          f"{len(proxy.storage_truth()['tables']['t'])}（恰好一次）")
    proxy._release_backend(s)
    c2.close()

    # 2) 事务内写在途：终止
    c = proxy.connect()
    sid = c.session_id
    c.execute("CREATE TABLE u (v)")
    c.execute("BEGIN")
    c.execute("INSERT INTO u (v) VALUES (1)")
    s = proxy.sessions[sid]
    b = proxy._borrow_backend(s, "demo")
    s.inflight = {"sql": "INSERT INTO u (v) VALUES (2)",
                  "kind": "INSERT", "txn_active": True}
    b.kill()
    c.alive = False
    proxy.disconnect(s)
    try:
        proxy.reconnect(sid)
    except RequestTerminated as e:
        print(f"  事务内写在途断裂：{type(e).__name__} —— {e.reason}")
    c3 = proxy.reconnect(sid)
    c3.execute("ROLLBACK")  # aborted 事务收敛
    print("  客户端 ROLLBACK 后会话可继续；该写不会在不知情下重复生效。")

    # 3) COMMIT 在途：终止
    c = proxy.connect()
    sid = c.session_id
    c.execute("CREATE TABLE w (v)")
    c.execute("BEGIN")
    c.execute("INSERT INTO w (v) VALUES (1)")
    s = proxy.sessions[sid]
    b = proxy._borrow_backend(s, "demo")
    s.inflight = {"sql": "COMMIT", "kind": "COMMIT", "txn_active": True}
    b.kill()
    c.alive = False
    proxy.disconnect(s)
    try:
        proxy.reconnect(sid)
    except RequestTerminated as e:
        print(f"  COMMIT 在途断裂：{type(e).__name__} —— {e.reason}")
    print("  结论：只读/事务边界/临时 DDL/自动提交幂等写可重放；"
          "事务内写与在途 COMMIT 结果未知，必须终止并人工核对。")


# ------------------------------------------------------- 等待成本对比

def scenario_wait_cost() -> None:
    banner("场景五：三种池化模式的等待成本对比（池=2，4 个并发会话，含思考时间）")
    import threading

    N_SESSIONS = 4
    THINK = 0.05  # 客户端每两条语句之间的"思考时间"，期间连接是否被白占是关键

    def worker(c, idx, bucket, lock):
        """一个会话跑 3 个工作单元；记录请求延迟与失败数。"""
        for rnd in range(3):
            tname = f"tmp_{idx}_{rnd}"
            try:
                for sql in (
                    "BEGIN",
                    f"CREATE TEMP TABLE {tname} (v)",
                    f"INSERT INTO {tname} (v) VALUES ({idx})",
                    f"SELECT id, v FROM {tname}",
                ):
                    t = time.monotonic()
                    r = c.execute(sql)
                    if sql.startswith("SELECT"):
                        c.fetch(10)
                    with lock:
                        bucket["latency"].append(time.monotonic() - t)
                time.sleep(THINK)  # 客户端思考：钉住模式下连接在此期间被白占
                c.execute("COMMIT")
                c.execute(f"DROP TABLE {tname}")
            except PoolExhausted:
                with lock:
                    bucket["failed"] += 1
                return

    results = {}
    for mode in (FIXED, PIN, REPLAY):
        proxy = Proxy(pool_size=POOL_SIZE, mode=mode,
                      wal_path=f"{WAL_DIR}/wait-{mode}.log",
                      acquire_timeout=3.0)
        # FIXED 在 connect 时就钉连接，池满直接失败——这本身就是其代价
        conns, connect_failed = [], 0
        for _ in range(N_SESSIONS):
            try:
                conns.append(proxy.connect())
            except PoolExhausted:
                connect_failed += 1

        bucket = {"latency": [], "failed": connect_failed}
        lock = threading.Lock()
        threads = [threading.Thread(target=worker, args=(c, i, bucket, lock))
                   for i, c in enumerate(conns)]
        t0 = time.monotonic()
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=30)
        elapsed = time.monotonic() - t0
        st = proxy.pool.stats
        lat = bucket["latency"]
        results[mode] = {
            "elapsed": elapsed,
            "acquires": st.acquires,
            "contended": st.contended,
            "wait_total": st.wait_time_total,
            "wait_max": st.wait_time_max,
            "failed": bucket["failed"],
            "avg_latency": (sum(lat) / len(lat)) if lat else 0.0,
        }
        for c in conns:
            c.close()

    print(f"  {'模式':<8}{'墙钟(s)':>9}{'借用':>6}{'排队次数':>9}"
          f"{'累计等待(s)':>11}{'最大等待(s)':>11}{'均请求(ms)':>11}{'失败':>5}")
    for mode, r in results.items():
        print(f"  {mode:<8}{r['elapsed']:>9.3f}{r['acquires']:>6}"
              f"{r['contended']:>9}{r['wait_total']:>11.3f}"
              f"{r['wait_max']:>11.3f}{r['avg_latency'] * 1000:>11.2f}"
              f"{r['failed']:>5}")
    print("\n  解读（思考时间内连接是否被白占，是三种模式的本质差别）：")
    print("  • FIXED：连接从 connect 钉到 close。4 会话争 2 连接，后两个会话")
    print("    连 connect() 都失败；成功的会话在整段思考时间里白占连接，")
    print("    池的有效容量被'空闲持有'吃掉，扩展性最差。")
    print("  • PIN：事务/临时表/游标期间钉住，思考时间若落在锚点期内仍占连接；")
    print("    锚点清零（COMMIT/DROP/流读完）立即归还，排队比 FIXED 少。")
    print("  • REPLAY：每条语句结束就还，思考时间完全不占连接，因此几乎不排队、")
    print("    墙钟最短；代价是借用次数最高（每次重借都按 WAL 重放前缀），")
    print("    均请求延迟里含重建成本——用 CPU/日志换连接利用率和零等待。")


def main() -> None:
    scenario_unread_stream()
    scenario_cancel()
    scenario_restart()
    scenario_replay_verdict()
    scenario_wait_cost()
    banner("演示结束")


if __name__ == "__main__":
    main()

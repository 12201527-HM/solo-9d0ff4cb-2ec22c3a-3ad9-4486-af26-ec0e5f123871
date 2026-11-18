#!/usr/bin/env python3
"""发送端「状态 + 变更记录」原子性单测（仅标准库，进程内运行，无需启动服务）。

用 SQLite 触发器人为让 change_log 写入失败，验证：
  A1 登记时变更记录写失败 → 通知记录整体回滚，不留下“有记录、无变更”的一半；
  A2 发送前的待核落库失败 → 返回 500 且根本不调用接收端，状态保持原样；
  A3 核对命中回执但变更记录写失败 → 已确认状态整体回滚，仍为待核；
  A4 正常路径：状态与变更记录同时可见、按 seq 有序、重复核对不新增；
  A5 任意时刻每条通知的末条变更状态 == 通知当前状态。

用法：
  PYTHONPATH=/path/to/deps python3 tests/test_atomicity.py
"""
from __future__ import annotations

import os
import sys
import tempfile
import threading

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SENDER_DIR = os.path.join(ROOT, "sender")
sys.path.insert(0, SENDER_DIR)

_tmp = tempfile.TemporaryDirectory(prefix="rn-atomic-")
os.environ["DB_PATH"] = os.path.join(_tmp.name, "sender.db")
os.environ["STARTUP_RECONCILE"] = "0"

import app.main as m  # noqa: E402  （必须在设置 DB_PATH 之后导入）

PASSED, FAILED = [], []


def check(name, cond, extra=""):
    (PASSED if cond else FAILED).append(name)
    print(f"[{'PASS' if cond else 'FAIL'}] {name}" + ("" if cond else f"  | {extra}"), flush=True)


class FakeResp:
    def __init__(self, status_code, payload=None):
        self.status_code = status_code
        self._payload = payload or {}

    def json(self):
        return self._payload


def body_of(resp):
    import json
    return json.loads(bytes(resp.body).decode())


def logs_for(nid):
    conn = m.connect()
    try:
        return [
            dict(r) for r in conn.execute(
                "SELECT * FROM change_log WHERE notification_id=? ORDER BY seq", (nid,)
            ).fetchall()
        ]
    finally:
        conn.close()


def notif(nid):
    conn = m.connect()
    try:
        row = conn.execute("SELECT * FROM notifications WHERE id=?", (nid,)).fetchone()
        return dict(row) if row else None
    finally:
        conn.close()


def count_notifications():
    conn = m.connect()
    try:
        return conn.execute("SELECT COUNT(*) AS c FROM notifications").fetchone()["c"]
    finally:
        conn.close()


def trigger_fail_log():
    conn = m.connect()
    try:
        conn.execute(
            """CREATE TRIGGER IF NOT EXISTS fail_change_log
               BEFORE INSERT ON change_log
               BEGIN SELECT RAISE(ABORT, 'injected change_log failure'); END"""
        )
    finally:
        conn.close()


def drop_fail_log():
    conn = m.connect()
    try:
        conn.execute("DROP TRIGGER IF EXISTS fail_change_log")
    finally:
        conn.close()


def fake_receipt(env, rel, result):
    return {
        "id": 9001,
        "env": env,
        "release_no": rel,
        "result": result,
        "content_hash": m.content_hash(env, rel, result),
        "received_at": m.now_iso(),
    }


def main():
    m.init_db()
    real_post, real_get = m.httpx.post, m.httpx.get

    try:
        # ---- A1 登记时变更记录写失败：整体回滚 ----
        trigger_fail_log()
        before = count_notifications()
        resp = m.create_notification(m.NotificationIn(env="atomic", release_no="A1", result="success"))
        check("A1 变更记录写失败时登记返回 500", resp.status_code == 500, f"{resp.status_code}")
        check("A1 未留下“有通知、无变更”的一半", count_notifications() == before,
              f"before={before} after={count_notifications()}")

        conn = m.connect()
        try:
            a1_logs = conn.execute(
                "SELECT COUNT(*) AS c FROM change_log WHERE release_no='A1'"
            ).fetchone()["c"]
        finally:
            conn.close()
        check("A1 回滚后变更表亦无残留", a1_logs == 0, f"{a1_logs}")

        # ---- A2 发送前待核落库失败：不调用接收端，状态不变 ----
        drop_fail_log()
        resp = m.create_notification(m.NotificationIn(env="atomic", release_no="A2", result="success"))
        n2 = body_of(resp)
        check("A2 前置：登记成功且为待发送",
              resp.status_code == 201 and n2["status"] == "PENDING", f"{n2}")
        logs_before = logs_for(n2["id"])

        called = []

        def must_not_call(*a, **kw):
            called.append(True)
            raise AssertionError("变更记录写失败时不应发出 HTTP 请求")

        m.httpx.post = must_not_call
        trigger_fail_log()
        code, payload = m.do_send(n2["id"])
        drop_fail_log()
        m.httpx.post = real_post
        check("A2 待核落库失败返回 500 且不调用接收端",
              code == 500 and not called, f"code={code} called={called} payload={payload}")
        check("A2 状态与变更记录均保持原样",
              notif(n2["id"])["status"] == "PENDING" and logs_for(n2["id"]) == logs_before,
              f"{notif(n2['id'])}")

        # ---- A3 核对命中回执但变更记录写失败：状态回滚为待核 ----
        m.httpx.post = lambda *a, **kw: FakeResp(500, {"detail": "模拟失败"})
        code, payload = m.do_send(n2["id"])
        m.httpx.post = real_post
        check("A3 前置：发送失败转待核",
              code == 200 and payload["status"] == "UNCERTAIN", f"{payload}")

        m.httpx.get = lambda *a, **kw: FakeResp(200, fake_receipt("atomic", "A2", "success"))
        trigger_fail_log()
        code, payload = m.do_reconcile(n2["id"])
        drop_fail_log()
        check("A3 回执已命中但变更记录写失败 → 返回 500", code == 500, f"code={code} {payload}")
        check("A3 已确认状态未半提交，仍为待核",
              notif(n2["id"])["status"] == "UNCERTAIN", f"{notif(n2['id'])}")
        check("A3 没有凭空多出已确认变更",
              [x["status"] for x in logs_for(n2["id"])] == ["PENDING", "UNCERTAIN"],
              f"{[x['status'] for x in logs_for(n2['id'])]}")

        # ---- A4 正常路径：变更与状态一同提交、重复核对不新增 ----
        code, payload = m.do_reconcile(n2["id"])
        check("A4 恢复后核对凭回执确认",
              code == 200 and payload["status"] == "ACKED", f"{payload}")
        base_logs = logs_for(n2["id"])
        check("A4 变更序列为 待发送→待核→已确认",
              [x["status"] for x in base_logs] == ["PENDING", "UNCERTAIN", "ACKED"], f"{base_logs}")
        check("A4 变更记录携带编号/环境/发布号/新状态/时间",
              all(x["notification_id"] == n2["id"] and x["env"] == "atomic"
                  and x["release_no"] == "A2" and x["changed_at"] for x in base_logs), f"{base_logs}")

        for _ in range(3):
            m.do_reconcile(n2["id"])
            m.do_send(n2["id"])
        check("A4 重复核对/重发不再新增变更", logs_for(n2["id"]) == base_logs,
              f"{logs_for(n2['id'])}")

        # 并发写日志序号有序（进程内 8 线程）
        ids = []
        for i in range(8):
            r = m.create_notification(m.NotificationIn(env="atomic", release_no=f"C{i}", result="success"))
            ids.append(body_of(r)["id"])
        m.httpx.post = lambda *a, **kw: FakeResp(500, {})
        threads = [threading.Thread(target=m.do_send, args=(i,)) for i in ids]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        m.httpx.post = real_post
        conn = m.connect()
        try:
            seqs = [r["seq"] for r in conn.execute("SELECT seq FROM change_log ORDER BY seq").fetchall()]
            dup = [r["seq"] for r in conn.execute(
                "SELECT seq, COUNT(*) c FROM change_log GROUP BY seq HAVING c > 1").fetchall()]
        finally:
            conn.close()
        check("A4 并发写入 seq 唯一且严格递增", seqs == sorted(set(seqs)) and not dup,
              f"dups={dup} n={len(seqs)}")

        # ---- A5 一致性不变量 ----
        conn = m.connect()
        try:
            rows = conn.execute("SELECT id, status FROM notifications").fetchall()
            bad = []
            for r in rows:
                last = conn.execute(
                    "SELECT status FROM change_log WHERE notification_id=? ORDER BY seq DESC LIMIT 1",
                    (r["id"],),
                ).fetchone()
                if last is None or last["status"] != r["status"]:
                    bad.append((r["id"], r["status"], last["status"] if last else None))
        finally:
            conn.close()
        check("A5 每条通知末条变更状态 == 当前状态", not bad, f"{bad}")

        # ---- 翻页 API 边界 ----
        check("A6 after 大于 head 时返回空页且游标原地",
              (lambda d: d["items"] == [] and d["next_cursor"] == 10**9 and d["has_more"] is False)(
                  m.list_changes(after=10**9, limit=10)))
        page = m.list_changes(after=0, limit=3)
        check("A6 页大小生效并给出 has_more/head",
              len(page["items"]) == 3 and page["has_more"] is True and page["head"] >= 3, f"{page}")
        from fastapi.testclient import TestClient
        with TestClient(m.app) as client:
            codes = [
                client.get("/api/changes", params=p).status_code
                for p in ({"after": -1, "limit": 10}, {"after": 0, "limit": 0},
                          {"after": 0, "limit": m.MAX_PAGE_LIMIT + 1},
                          {"after": "x", "limit": 10})
            ]
            ok = client.get("/api/changes", params={"after": 0, "limit": 3})
            bad_items = client.get("/api/changes", params={"after": 10**9, "limit": 3}).json()
        check("A6 游标/页大小的非法入参被拒（422）", codes == [422] * 4, f"codes={codes}")
        check("A6 合法翻页与越界空页（HTTP 层）",
              ok.status_code == 200 and len(ok.json()["items"]) == 3
              and bad_items["items"] == [] and bad_items["has_more"] is False, f"{bad_items}")
    finally:
        m.httpx.post, m.httpx.get = real_post, real_get
        drop_fail_log()

    print(f"\n通过 {len(PASSED)} 项，失败 {len(FAILED)} 项")
    if FAILED:
        print("失败项：")
        for n in FAILED:
            print(f"  - {n}")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())

#!/usr/bin/env python3
"""关键情形端到端自测（仅依赖 Python 标准库）。

覆盖：
  S1  正常发送 → 已确认
  S2  同内容重试只记一次（两端均不重复）
  S3  同键不同内容 → 409 冲突（发送端登记与接收端直连均验证）
  S4  入库后丢回执 → 待核 → 重发去重 → 已确认
  S5  入库后丢回执 → 待核 → 核对补账 → 已确认
  S6  慢回执（发送端超时）→ 待核 → 核对 → 已确认
  S7  并发同内容提交 → 两端各仅一条
  S8  并发不同内容 → 仅一条，败者 409
  S9  接收端不可用 → 待核且不虚报成功（--lifecycle）
  S10 发送端重启（接收端停机中）→ 待核持久 → 恢复后凭回执补核（--lifecycle）
  S11 发送端重启（接收端正常）→ 启动自动核对凭回执结案（--lifecycle）
  S12 状态变更记录：仅实际变化落一条，重复核对不新增，字段完整
  S13 游标翻页：limit 分页与一次性读取一致，末页游标稳定
  S14 并发发送/核对与翻页交错：按提交顺序无漏无重，最终状态与末条变更一致
  S15 重启后的游标续看：重启前已读游标之后无漏无重（--lifecycle）

用法：
  python3 tests/selftest.py [--lifecycle]
环境变量：
  SENDER_URL / RECEIVER_URL   服务地址（默认 http://127.0.0.1:8000 / :8001）
  RN_LIFECYCLE=1              等价于 --lifecycle
  RN_HOOK_STOP_RECEIVER 等    生命周期钩子命令（默认 docker compose ...）
"""
import json
import os
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request

SENDER = os.environ.get("SENDER_URL", "http://127.0.0.1:8000").rstrip("/")
RECEIVER = os.environ.get("RECEIVER_URL", "http://127.0.0.1:8001").rstrip("/")
PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RUN = str(int(time.time()))
ENV = "itest"

PASSED, FAILED = [], []


def check(name, cond, extra=""):
    (PASSED if cond else FAILED).append(name)
    mark = "PASS" if cond else "FAIL"
    print(f"[{mark}] {name}" + ("" if cond else f"  | {extra}"), flush=True)


def req(method, url, body=None, timeout=20):
    data = json.dumps(body).encode() if body is not None else None
    r = urllib.request.Request(url, data=data, method=method,
                               headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(r, timeout=timeout) as resp:
            raw = resp.read()
            return resp.status, (json.loads(raw) if raw else {})
    except urllib.error.HTTPError as e:
        raw = e.read()
        try:
            payload = json.loads(raw) if raw else {}
        except json.JSONDecodeError:
            payload = {"raw": raw.decode(errors="replace")}
        return e.code, payload
    except urllib.error.URLError as e:
        return 0, {"error": str(e)}


def sender_create(env, rel, result):
    return req("POST", SENDER + "/api/notifications",
               {"env": env, "release_no": rel, "result": result})


def sender_send(nid, simulate=None):
    url = f"{SENDER}/api/notifications/{nid}/send"
    if simulate:
        url += f"?simulate={simulate}"
    return req("POST", url)


def sender_reconcile(nid):
    return req("POST", f"{SENDER}/api/notifications/{nid}/reconcile")


def sender_rows(rel):
    _, d = req("GET", SENDER + "/api/notifications")
    return [x for x in d.get("items", []) if x["env"] == ENV and x["release_no"] == rel]


def receiver_rows(rel):
    _, d = req("GET", RECEIVER + "/api/receipts")
    return [x for x in d.get("items", []) if x["env"] == ENV and x["release_no"] == rel]


def changes(after=0, limit=200):
    code, d = req("GET", f"{SENDER}/api/changes?after={after}&limit={limit}")
    if code != 200:
        return code, {}
    return code, d


def all_changes_from(cursor=0, page=7):
    """按服务端游标逐页读到最新，模拟网页翻页。"""
    seen, cur, pages = [], cursor, 0
    while True:
        code, d = changes(cur, page)
        if code != 200:
            return code, seen, pages
        seen.extend(d.get("items", []))
        pages += 1
        if not d.get("has_more"):
            return 200, seen, pages
        nxt = d["next_cursor"]
        if nxt <= cur:  # 游标不前进即视为异常，避免测试死循环
            return 999, seen, pages
        cur = nxt


def key_changes(rel):
    _, d = changes(0, 200)
    return [x for x in d.get("items", []) if x["env"] == ENV and x["release_no"] == rel]


def hook(env_var, default_cmd):
    cmd = os.environ.get(env_var, default_cmd)
    print(f"  >> 钩子: {cmd}", flush=True)
    r = subprocess.run(cmd, shell=True, cwd=PROJECT_ROOT,
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    if r.returncode != 0:
        print(f"  !! 钩子返回码 {r.returncode}", flush=True)


def wait_up(base, tries=60):
    for _ in range(tries):
        code, _ = req("GET", base + "/api/health", timeout=3)
        if code == 200:
            return True
        time.sleep(0.5)
    return False


def key(tag):
    return f"R{RUN}-{tag}"


# ---------------- 场景 ----------------

def s1_basic():
    k = key("k1")
    code, n = sender_create(ENV, k, "success")
    check("S1 登记通知成功且初始为待发送", code in (200, 201) and n.get("status") == "PENDING", f"code={code} {n}")
    code, n2 = sender_send(n["id"])
    check("S1 发送后已确认且有回执号", n2.get("status") == "ACKED" and bool(n2.get("receipt_id")), f"{n2}")
    check("S1 接收端仅一条记录", len(receiver_rows(k)) == 1, f"{receiver_rows(k)}")


def s2_retry_dedup():
    k = key("k1")  # 与 S1 同键：同内容重试
    code, n = sender_create(ENV, k, "success")
    check("S2 同内容重复登记被幂等去重", code == 200 and n.get("deduplicated") is True, f"code={code} {n}")
    code, n2 = sender_send(n["id"])
    check("S2 重发后仍为已确认", n2.get("status") == "ACKED", f"{n2}")
    check("S2 发送端同键仅一条", len(sender_rows(k)) == 1)
    check("S2 接收端同键仍仅一条", len(receiver_rows(k)) == 1)


def s3_conflict():
    k = key("k1")
    code, n = sender_create(ENV, k, "failed")
    check("S3 同键不同内容登记报 409 冲突", code == 409, f"code={code} {n}")
    rows = sender_rows(k)
    check("S3 发送端原记录未被篡改", len(rows) == 1 and rows[0]["result"] == "success", f"{rows}")
    code, _ = req("POST", RECEIVER + "/api/receipts",
                  {"env": ENV, "release_no": k, "result": "failed"})
    check("S3 接收端直连同键不同内容也报 409", code == 409, f"code={code}")
    check("S3 接收端同键仍仅一条", len(receiver_rows(k)) == 1)


def s4_lost_response_resend():
    k = key("k4")
    code, n = sender_create(ENV, k, "success")
    nid = n["id"]
    code, n2 = sender_send(nid, simulate="lose_response")
    check("S4 丢回执后为待核而非成功", n2.get("status") == "UNCERTAIN", f"{n2}")
    check("S4 接收端其实已记账（1 条）", len(receiver_rows(k)) == 1, f"{receiver_rows(k)}")
    code, n3 = sender_send(nid)
    check("S4 重发后凭回执确认", n3.get("status") == "ACKED", f"{n3}")
    check("S4 重发未产生重复记录", len(receiver_rows(k)) == 1, f"{receiver_rows(k)}")


def s5_lost_response_reconcile():
    k = key("k5")
    code, n = sender_create(ENV, k, "success")
    nid = n["id"]
    sender_send(nid, simulate="lose_response")
    check("S5 丢回执后状态为待核", sender_rows(k)[0]["status"] == "UNCERTAIN")
    code, n3 = sender_reconcile(nid)
    check("S5 核对后凭接收端回执确认", n3.get("status") == "ACKED" and bool(n3.get("receipt_id")), f"{n3}")
    check("S5 接收端仍仅一条", len(receiver_rows(k)) == 1)


def s6_slow_response():
    k = key("k6")
    code, n = sender_create(ENV, k, "success")
    nid = n["id"]
    code, n2 = sender_send(nid, simulate="slow")
    check("S6 慢回执超时后为待核", n2.get("status") == "UNCERTAIN", f"{n2}")
    code, n3 = sender_reconcile(nid)
    check("S6 核对后确认", n3.get("status") == "ACKED", f"{n3}")
    check("S6 接收端仅一条", len(receiver_rows(k)) == 1)


def s7_concurrent_same():
    k = key("k7")
    results = []

    def worker():
        try:
            c1, n1 = sender_create(ENV, k, "success")
            c2, n2 = sender_send(n1["id"])
            results.append((c1, c2, n2.get("status")))
        except Exception as e:  # noqa: BLE001
            results.append(("EXC", str(e), None))

    threads = [threading.Thread(target=worker) for _ in range(12)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    check("S7 并发同内容：无线程异常", all(r[0] != "EXC" for r in results), f"{results}")
    check("S7 并发同内容：发送端仅一条", len(sender_rows(k)) == 1, f"{sender_rows(k)}")
    check("S7 并发同内容：接收端仅一条", len(receiver_rows(k)) == 1, f"{receiver_rows(k)}")
    rows = sender_rows(k)
    check("S7 并发同内容：最终已确认", bool(rows) and rows[0]["status"] == "ACKED", f"{rows}")


def s8_concurrent_diff():
    k = key("k8")
    codes = []

    def worker(i):
        content = "success" if i % 2 == 0 else "failed"
        c, _ = sender_create(ENV, k, content)
        codes.append(c)

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(10)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    ok = sum(1 for c in codes if c in (200, 201))
    conflict = sum(1 for c in codes if c == 409)
    check("S8 并发不同内容：一组入库一组 409", ok == 5 and conflict == 5, f"codes={codes}")
    rows = sender_rows(k)
    check("S8 并发不同内容：发送端仅一条", len(rows) == 1, f"{rows}")
    if rows:
        code, n2 = sender_send(rows[0]["id"])
        check("S8 胜出发送后已确认", n2.get("status") == "ACKED", f"{n2}")
        rrows = receiver_rows(k)
        check("S8 接收端仅一条且内容与发送端一致",
              len(rrows) == 1 and rrows[0]["result"] == rows[0]["result"], f"{rrows} vs {rows}")


def s9_receiver_down():
    k = key("k9")
    hook("RN_HOOK_STOP_RECEIVER", "docker compose stop receiver")
    time.sleep(1)
    code, n = sender_create(ENV, k, "success")
    check("S9 接收端停机时本地可登记", code in (200, 201), f"code={code} {n}")
    nid = n["id"]
    code, n2 = sender_send(nid)
    check("S9 接收端不可达 → 待核而非成功", n2.get("status") == "UNCERTAIN", f"{n2}")
    code, n3 = sender_reconcile(nid)
    check("S9 不可达时核对仍保持待核（不虚报）", n3.get("status") == "UNCERTAIN", f"{n3}")
    return nid


def s10_sender_restart_while_down(nid_k9):
    k = key("k10")
    code, n = sender_create(ENV, k, "success")
    nid = n["id"]
    sender_send(nid)  # 接收端仍停机 → 待核
    check("S10 停机期间发送为待核", sender_rows(k)[0]["status"] == "UNCERTAIN")
    hook("RN_HOOK_RESTART_SENDER", "docker compose restart sender")
    if not wait_up(SENDER):
        check("S10 发送端重启后恢复服务", False)
        return
    time.sleep(4)  # 等启动核对线程跑完（接收端仍停机，应保持待核）
    rows = sender_rows(k)
    check("S10 重启后待核状态持久（未丢未虚报）", bool(rows) and rows[0]["status"] == "UNCERTAIN", f"{rows}")
    hook("RN_HOOK_START_RECEIVER", "docker compose start receiver")
    if not wait_up(RECEIVER):
        check("S10 接收端恢复", False)
        return
    code, n4 = sender_reconcile(nid)
    check("S10 恢复后核对判定未送达（回退待发送）", n4.get("status") == "PENDING", f"{n4}")
    code, n4b = sender_send(nid)
    check("S10 安全重发后确认且接收端仅一条",
          n4b.get("status") == "ACKED" and len(receiver_rows(k)) == 1, f"{n4b}")
    code, n5 = sender_reconcile(nid_k9)
    check("S10 此前停机期间的通知核对同为未送达", n5.get("status") == "PENDING", f"{n5}")
    code, n5b = sender_send(nid_k9)
    check("S10 补发后确认", n5b.get("status") == "ACKED", f"{n5b}")
    check("S10 接收端两键各仅一条",
          len(receiver_rows(key("k9"))) == 1 and len(receiver_rows(k)) == 1)


def s11_auto_reconcile_after_restart():
    k = key("k11")
    code, n = sender_create(ENV, k, "success")
    nid = n["id"]
    sender_send(nid, simulate="lose_response")
    check("S11 重启前为待核", sender_rows(k)[0]["status"] == "UNCERTAIN")
    hook("RN_HOOK_RESTART_SENDER", "docker compose restart sender")
    if not wait_up(SENDER):
        check("S11 发送端重启后恢复服务", False)
        return
    final = None
    for _ in range(20):  # 启动核对线程约 2s 后触发
        rows = sender_rows(k)
        if rows and rows[0]["status"] == "ACKED":
            final = rows[0]
            break
        time.sleep(0.5)
    check("S11 重启后自动凭接收端回执结案", final is not None, f"{sender_rows(k)}")
    check("S11 接收端仍仅一条", len(receiver_rows(k)) == 1)


def s12_change_log_semantics():
    k = key("k12")
    code, n = sender_create(ENV, k, "success")
    nid = n["id"]
    chgs = key_changes(k)
    check("S12 登记后仅一条「待发送」变更",
          len(chgs) == 1 and chgs[0]["status"] == "PENDING", f"{chgs}")
    check("S12 变更记录字段完整（编号/环境/发布号/新状态/时间/seq）",
          bool(chgs) and chgs[0]["notification_id"] == nid and chgs[0]["env"] == ENV
          and chgs[0]["release_no"] == k and chgs[0]["status"] == "PENDING"
          and bool(chgs[0]["changed_at"]) and isinstance(chgs[0]["seq"], int),
          f"{chgs}")

    sender_send(nid, simulate="lose_response")
    chgs = key_changes(k)
    check("S12 发送超时转待核各记一条（待发送 + 待核）",
          [c["status"] for c in chgs] == ["PENDING", "UNCERTAIN"], f"{chgs}")

    sender_reconcile(nid)
    chgs = key_changes(k)
    check("S12 回执核实为已确认再记一条",
          [c["status"] for c in chgs] == ["PENDING", "UNCERTAIN", "ACKED"], f"{chgs}")

    # 重复核对不改变状态 → 不新增记录
    before = len(chgs)
    for _ in range(3):
        sender_reconcile(nid)
        sender_send(nid)
    chgs2 = key_changes(k)
    check("S12 重复核对/重发未改变状态时不新增记录",
          len(chgs2) == before, f"before={before} after={chgs2}")

    # 手动重复写同状态也不应追加（幂等由状态比对保证）
    check("S12 同一通知的同状态变更只出现一次 ACKED",
          [c["status"] for c in chgs2].count("ACKED") == 1, f"{chgs2}")

    # 冲突路径：直接向接收端造一条不同内容，再核对本地记录
    kc = key("k12c")
    code, nc = sender_create(ENV, kc, "success")
    code_r, _ = req("POST", RECEIVER + "/api/receipts",
                    {"env": ENV, "release_no": kc, "result": "failed"})
    check("S12 接收端预置不同内容成功", code_r in (200, 201), f"code={code_r}")
    code, ncr = sender_reconcile(nc["id"])
    chgs_c = key_changes(kc)
    check("S12 核对发现内容冲突转冲突并记一条",
          code == 200 and ncr.get("status") == "CONFLICT"
          and [c["status"] for c in chgs_c] == ["PENDING", "CONFLICT"], f"{chgs_c}")
    # 冲突需人工处理：再次发送不得绕过冲突、不得新增变更
    code, nsend = sender_send(nc["id"])
    check("S12 冲突记录再次发送不绕过冲突且不新增变更",
          code == 200 and nsend.get("status") == "CONFLICT"
          and [c["status"] for c in key_changes(kc)] == ["PENDING", "CONFLICT"], f"{nsend}")


def s13_cursor_pagination():
    # 制造一批变更（同键并发路径也会产生）
    k = key("k13")
    _, d = changes(0, 1)
    head_before = d.get("head", 0)
    for i in range(6):
        code, n = sender_create(ENV, f"{k}-{i}", "success")
        sender_send(n["id"], simulate="lose_response" if i % 2 == 0 else None)
        sender_reconcile(n["id"])

    code_all, one_shot, _ = all_changes_from(0, 200)
    code_pg, paged, pages = all_changes_from(0, 7)
    check("S13 分页与一次性读取返回相同记录且顺序一致",
          code_all == 200 and code_pg == 200 and one_shot == paged,
          f"all={len(one_shot)} paged={len(paged)} pages={pages}")
    seqs = [c["seq"] for c in paged]
    check("S13 seq 严格递增（提交顺序）", seqs == sorted(set(seqs)) and len(seqs) == len(set(seqs)),
          f"{seqs}")
    check("S13 分页确实发生多页", pages >= 2, f"pages={pages}")

    # 从任意游标续读，结果等于一次性读取中该游标之后的部分
    cut = one_shot[len(one_shot) // 2]["seq"] if one_shot else 0
    code_mid, tail, _ = all_changes_from(cut, 5)
    expected = [c for c in one_shot if c["seq"] > cut]
    check("S13 从中间游标续读与全量视图一致（无漏无重）",
          code_mid == 200 and tail == expected, f"cut={cut} tail={len(tail)} exp={len(expected)}")

    # 已到最新时游标稳定，不重复返回
    code_head, dhead = changes(one_shot[-1]["seq"] if one_shot else 0, 50)
    check("S13 末页无新记录时 next_cursor 不前进且 has_more=false",
          code_head == 200 and dhead.get("items") == []
          and dhead.get("next_cursor") == (one_shot[-1]["seq"] if one_shot else 0)
          and dhead.get("has_more") is False, f"{dhead}")
    check("S13 head 覆盖全部已读记录",
          dhead.get("head", -1) >= (one_shot[-1]["seq"] if one_shot else 0), f"head={dhead.get('head')}")
    check("S13 新记录出现在 head_before 之后", dhead.get("head", 0) > head_before,
          f"before={head_before} head={dhead.get('head')}")


def s14_interleaved_concurrency():
    """并发发送/核对与并发翻页交错：翻页不漏不重，最终状态与末条变更一致。"""
    tags = [key(f"k14-{i}") for i in range(8)]
    created = {}
    for i, k in enumerate(tags):
        _, n = sender_create(ENV, k, "success")
        created[k] = n["id"]

    stop = threading.Event()
    reader_seen = [[] for _ in range(3)]
    errors = []

    def reader(idx):
        cur = 0
        mine = reader_seen[idx]
        while not stop.is_set():
            code, d = changes(cur, 5)
            if code != 200:
                errors.append(f"HTTP {code}")
                return
            for it in d.get("items", []):
                if it["seq"] <= cur:
                    errors.append(f"游标未前进 seq={it['seq']} cur={cur}")
                    return
                mine.append(it)
                cur = it["seq"]
            if not d.get("has_more"):
                time.sleep(0.005)

    def writer(i, k):
        nid = created[k]
        try:
            if i % 3 == 0:
                sender_send(nid, simulate="lose_response")
                sender_reconcile(nid)
            elif i % 3 == 1:
                sender_send(nid)
                sender_reconcile(nid)
            else:
                sender_reconcile(nid)
                sender_send(nid)
                sender_send(nid)
        except Exception as e:  # noqa: BLE001
            errors.append(str(e))

    readers = [threading.Thread(target=reader, args=(i,)) for i in range(3)]
    for t in readers:
        t.start()
    writers = [threading.Thread(target=writer, args=(i, k)) for i, k in enumerate(tags)]
    for t in writers:
        t.start()
    for t in writers:
        t.join()
    time.sleep(0.15)
    stop.set()
    for t in readers:
        t.join()

    per_reader_ok = all(
        [c["seq"] for c in seen] == sorted({c["seq"] for c in seen})
        for seen in reader_seen
    )
    check("S14 各读者翻页游标严格递增且无 HTTP 错误",
          not errors and per_reader_ok,
          f"errors={errors[:3]}")

    code, final_all, _ = all_changes_from(0, 11)
    final_seqs = [c["seq"] for c in final_all]
    check("S14 最终全量变更 seq 连续递增且无重复",
          code == 200 and final_seqs == sorted(set(final_seqs)),
          f"{final_seqs[:20]}")
    # 每个读者看到的必须是最终记录的前缀：不重、不漏、顺序即提交顺序
    bad_prefix = [
        len(seen) for seen in reader_seen
        if [c["seq"] for c in seen] != final_seqs[:len(seen)]
    ]
    check("S14 各读者所见记录均为最终记录的前缀（无漏无重）",
          not bad_prefix, f"bad_readers_at={bad_prefix} final={len(final_seqs)}")
    check("S14 至少一个读者在并发期间确实读到了中段记录",
          all(len(seen) >= 0 for seen in reader_seen)
          and any(len(seen) > 0 for seen in reader_seen),
          f"lens={[len(s) for s in reader_seen]}")

    # 每条通知的末条变更状态 == 通知当前状态：变更与本地状态同提交
    per_notif = {}
    for c in final_all:
        per_notif.setdefault(c["notification_id"], []).append(c["status"])
    mismatches = []
    for k, nid in created.items():
        rows = sender_rows(k)
        last = per_notif.get(nid, [])[-1] if per_notif.get(nid) else None
        if not rows or last != rows[0]["status"]:
            mismatches.append((k, last, rows[0]["status"] if rows else None))
    check("S14 每条通知末条变更状态与本地状态一致", not mismatches, f"{mismatches}")

    # 未改变状态的重复核对不新增记录：最后再核对一轮，记录数不变
    before = len(final_all)
    for k in tags:
        sender_reconcile(created[k])
    _, after_all, _ = all_changes_from(0, 11)
    check("S14 并发收尾后重复核对未新增变更",
          len(after_all) == before, f"before={before} after={len(after_all)}")

    acked = [c for c in final_all if c["notification_id"] in created.values() and c["status"] == "ACKED"]
    check("S14 并发发送/核对后均凭回执确认",
          len({c["notification_id"] for c in acked}) == len(tags),
          f"acked={sorted({c['notification_id'] for c in acked})}")


def s15_cursor_survives_restart():
    # 先读到一个游标，再制造新变更，重启后从旧游标续看
    code, d = changes(0, 1)
    cursor_before = d.get("next_cursor", 0)
    code, before_all, _ = all_changes_from(cursor_before, 50)
    check("S15 重启前已能读到游标", code == 200, f"code={code}")

    k = key("k15")
    _, n = sender_create(ENV, k, "success")
    sender_send(n["id"], simulate="lose_response")
    sender_reconcile(n["id"])
    code, pre_restart, _ = all_changes_from(cursor_before, 4)
    check("S15 重启前新变更可续读到", any(c["release_no"] == k for c in pre_restart), f"{pre_restart}")

    hook("RN_HOOK_RESTART_SENDER", "docker compose restart sender")
    if not wait_up(SENDER):
        check("S15 发送端重启后恢复服务", False)
        return
    time.sleep(3)  # 启动自动核对可能追加/唤醒记录
    code, post_restart, _ = all_changes_from(cursor_before, 4)
    seqs_pre = [c["seq"] for c in pre_restart]
    seqs_post = [c["seq"] for c in post_restart]
    check("S15 重启后从同一游标续看，前段记录不减不重",
          seqs_post[:len(seqs_pre)] == seqs_pre, f"pre={seqs_pre[:10]} post={seqs_post[:10]}")
    check("S15 重启后游标之后记录仍覆盖重启前的全部变更",
          set(seqs_pre) <= set(seqs_post), f"missing={set(seqs_pre)-set(seqs_post)}")
    check("S15 续看结果与全量读取切片一致",
          post_restart == [c for c in all_changes_from(0, 200)[1] if c["seq"] > cursor_before],
          f"post={len(post_restart)}")
    row = sender_rows(k)
    check("S15 重启后状态与变更末条一致（已确认且不重复追加）",
          bool(row) and row[0]["status"] == "ACKED"
          and [c["status"] for c in key_changes(k)] == ["PENDING", "UNCERTAIN", "ACKED"],
          f"{row} / {[c['status'] for c in key_changes(k)]}")


def main():
    lifecycle = "--lifecycle" in sys.argv or os.environ.get("RN_LIFECYCLE") == "1"
    print(f"发送端 {SENDER}  接收端 {RECEIVER}  lifecycle={lifecycle}", flush=True)
    if not wait_up(SENDER) or not wait_up(RECEIVER):
        print("服务未就绪，请先启动两端。")
        sys.exit(2)
    # 等发送端启动核对线程（约 2s 后触发）跑完，避免与本测试的“慢回执”场景
    # 争抢同一条记录（那是真实并发，但会让 S6 的预期状态不确定）。
    time.sleep(3.5)

    s1_basic()
    s2_retry_dedup()
    s3_conflict()
    s4_lost_response_resend()
    s5_lost_response_reconcile()
    s6_slow_response()
    s12_change_log_semantics()
    s13_cursor_pagination()
    s7_concurrent_same()
    s8_concurrent_diff()
    s14_interleaved_concurrency()
    if lifecycle:
        nid_k9 = s9_receiver_down()
        s10_sender_restart_while_down(nid_k9)
        s11_auto_reconcile_after_restart()
        s15_cursor_survives_restart()

    print(f"\n通过 {len(PASSED)} 项，失败 {len(FAILED)} 项")
    if FAILED:
        print("失败项：")
        for name in FAILED:
            print(f"  - {name}")
        sys.exit(1)


if __name__ == "__main__":
    main()

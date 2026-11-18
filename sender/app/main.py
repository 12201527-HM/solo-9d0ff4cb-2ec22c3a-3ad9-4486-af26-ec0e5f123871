"""发布值班发送端。

职责：登记“部署完成通知”，调用审计接收端接口，并仅凭接收端回执确认送达。

原则：
- 发送前先把“已发出、结果未知（待核）”落库，进程崩溃也不会丢失该事实；
- 只有拿到接收端内容一致的回执才置为“已确认”，绝不虚报成功；
- 丢回执 / 接收端不可达 / 发送端重启后，均可凭接收端回执核对补账；
- 每次状态实际变化都在同一 SQLite 事务内写入 change_log（交班续看用），
  状态与变更记录同提交、同回滚，不会只留下其中一半。

交班游标语义：
- change_log.seq 由 SQLite 自增分配，所有写路径都使用 BEGIN IMMEDIATE，
  单个库同一时刻只有一个写事务，因此 **提交顺序 == seq 顺序**；
- 翻页一律 ``seq > cursor ORDER BY seq``，读者在 WAL 快照中不会先看到
  后提交的记录，所以并发发送/核对以及重启后续看都不会漏记或重记。
"""
from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import threading
import time
from contextlib import asynccontextmanager, contextmanager
from datetime import datetime, timezone

import httpx
from fastapi import FastAPI, Query
from fastapi.responses import FileResponse, JSONResponse
from pydantic import BaseModel

DB_PATH = os.environ.get("DB_PATH", "/data/sender.db")
RECEIVER_URL = os.environ.get("RECEIVER_URL", "http://localhost:8001").rstrip("/")
HTTP_TIMEOUT = float(os.environ.get("HTTP_TIMEOUT", "3"))
STARTUP_RECONCILE = os.environ.get("STARTUP_RECONCILE", "1") == "1"
STATIC_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "static")

STATUS_PENDING = "PENDING"        # 待发送：已登记，尚未发送或已确认对方未记账
STATUS_UNCERTAIN = "UNCERTAIN"    # 待核：已发出但回执缺失/对方不可达，是否送达未知
STATUS_ACKED = "ACKED"            # 已确认：收到接收端内容一致的回执
STATUS_CONFLICT = "CONFLICT"      # 冲突：同环境同发布号在接收端已存在不同内容

VALID_SIMULATE = {"lose_response", "slow"}
DEFAULT_PAGE_LIMIT = 50
MAX_PAGE_LIMIT = 200


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def content_hash(env: str, release_no: str, result: str) -> str:
    canonical = json.dumps(
        {"env": env, "release_no": release_no, "result": result},
        ensure_ascii=False,
        sort_keys=True,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def connect() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, isolation_level=None, timeout=10)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA busy_timeout=5000")
    return conn


def init_db() -> None:
    os.makedirs(os.path.dirname(DB_PATH) or ".", exist_ok=True)
    conn = connect()
    try:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS notifications (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                env TEXT NOT NULL,
                release_no TEXT NOT NULL,
                result TEXT NOT NULL,
                content_hash TEXT NOT NULL,
                status TEXT NOT NULL,
                attempt_count INTEGER NOT NULL DEFAULT 0,
                receipt_id INTEGER,
                receipt_at TEXT,
                last_error TEXT,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                UNIQUE(env, release_no)
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS change_log (
                seq INTEGER PRIMARY KEY AUTOINCREMENT,
                notification_id INTEGER NOT NULL,
                env TEXT NOT NULL,
                release_no TEXT NOT NULL,
                status TEXT NOT NULL,
                changed_at TEXT NOT NULL
            )
            """
        )
    finally:
        conn.close()


def row_to_dict(row: sqlite3.Row) -> dict:
    return {k: row[k] for k in row.keys()}


def fetch_dict(conn: sqlite3.Connection, nid: int) -> dict:
    row = conn.execute("SELECT * FROM notifications WHERE id=?", (nid,)).fetchone()
    return row_to_dict(row)


def set_fields(
    conn: sqlite3.Connection, nid: int, *, ts: str | None = None, **fields
) -> None:
    cols = ", ".join(f"{k}=?" for k in fields)
    conn.execute(
        f"UPDATE notifications SET {cols}, updated_at=? WHERE id=?",
        (*fields.values(), ts or now_iso(), nid),
    )


@contextmanager
def write_tx(conn: sqlite3.Connection):
    """BEGIN IMMEDIATE 写事务：状态更新与变更记录同提交、同回滚。"""
    conn.execute("BEGIN IMMEDIATE")
    try:
        yield
        conn.execute("COMMIT")
    except BaseException:
        try:
            conn.execute("ROLLBACK")
        except sqlite3.Error:
            pass
        raise


def log_change(
    conn: sqlite3.Connection,
    nid: int,
    env: str,
    release_no: str,
    status: str,
    ts: str | None = None,
) -> None:
    """在调用方事务内追加一条状态变更记录。"""
    conn.execute(
        """INSERT INTO change_log (notification_id, env, release_no, status, changed_at)
           VALUES (?,?,?,?,?)""",
        (nid, env, release_no, status, ts or now_iso()),
    )


def apply_state(conn: sqlite3.Connection, nid: int, new_status: str, **fields) -> sqlite3.Row:
    """在调用方事务内推进状态；仅当状态确实改变时才追加变更记录。

    读取最新状态、更新状态、写变更记录三步处于同一 BEGIN IMMEDIATE 事务，
    即使 trigger/磁盘故障导致变更记录写入失败，状态更新也会一并回滚。

    已确认（ACKED）视为终态：并发下迟到的失败/404 结果不得把它降级，
    否则会出现“曾收到回执却回退待核”的错误历史。
    """
    row = conn.execute("SELECT * FROM notifications WHERE id=?", (nid,)).fetchone()
    if row is None:
        raise LookupError(f"通知 {nid} 不存在")
    old_status = row["status"]
    if old_status == STATUS_ACKED and new_status != STATUS_ACKED:
        return row
    ts = now_iso()
    set_fields(conn, nid, ts=ts, status=new_status, **fields)
    if old_status != new_status:
        log_change(conn, nid, row["env"], row["release_no"], new_status, ts)
    return conn.execute("SELECT * FROM notifications WHERE id=?", (nid,)).fetchone()


# ---------------- 核心动作 ----------------

def do_send(nid: int, simulate: str | None = None) -> tuple[int, dict]:
    """发送（或重发）一条通知。只有拿到接收端内容一致的回执才置为已确认。"""
    conn = connect()
    try:
        row = conn.execute("SELECT * FROM notifications WHERE id=?", (nid,)).fetchone()
        if row is None:
            return 404, {"detail": "通知不存在"}
        if row["status"] == STATUS_ACKED:
            out = row_to_dict(row)
            out["note"] = "已确认，无需重复发送"
            return 200, out

        # 1) 先把“已发出、结果未知”落库：即使此刻进程崩溃，
        #    重启后也知道必须核对，而不是误以为未发或误报成功。
        #    状态与对应变更记录在同一事务中提交。
        already_acked = False
        skip_conflict = False
        try:
            with write_tx(conn):
                cur = conn.execute(
                    "SELECT * FROM notifications WHERE id=?", (nid,)
                ).fetchone()
                if cur is None:
                    raise LookupError(f"通知 {nid} 不存在")
                if cur["status"] == STATUS_ACKED:
                    already_acked = True
                elif cur["status"] == STATUS_CONFLICT:
                    # 冲突需人工处理：不自动重发，避免把冲突内容发到接收端。
                    skip_conflict = True
                else:
                    ts = now_iso()
                    conn.execute(
                        """UPDATE notifications
                           SET status=?, attempt_count=attempt_count+1, updated_at=?
                           WHERE id=?""",
                        (STATUS_UNCERTAIN, ts, nid),
                    )
                    if cur["status"] != STATUS_UNCERTAIN:
                        log_change(
                            conn, nid, cur["env"], cur["release_no"], STATUS_UNCERTAIN, ts
                        )
        except sqlite3.Error as exc:
            return 500, {"detail": f"发送前本地落库失败，未发送：{exc}"}
        except LookupError as exc:
            return 404, {"detail": str(exc)}
        if already_acked:
            out = fetch_dict(conn, nid)
            out["note"] = "已确认，无需重复发送"
            return 200, out
        if skip_conflict:
            out = fetch_dict(conn, nid)
            out["note"] = "处于冲突状态，需人工处理后再发送"
            return 200, out

        # 2) 调用接收端
        payload = {"env": row["env"], "release_no": row["release_no"], "result": row["result"]}
        if simulate:
            payload["simulate"] = simulate
        try:
            resp = httpx.post(f"{RECEIVER_URL}/api/receipts", json=payload, timeout=HTTP_TIMEOUT)
        except httpx.HTTPError as exc:
            try:
                with write_tx(conn):
                    apply_state(
                        conn, nid, STATUS_UNCERTAIN,
                        last_error=f"接收端不可达或回执丢失（{exc.__class__.__name__}）",
                    )
            except sqlite3.Error as db_exc:
                return 500, {"detail": f"本地落库失败：{db_exc}"}
            return 200, fetch_dict(conn, nid)

        # 3) 只有接收端 2xx 回执且内容一致才算送达；状态与变更记录同事务提交。
        try:
            with write_tx(conn):
                if resp.status_code in (200, 201):
                    receipt = resp.json()
                    if receipt.get("content_hash") == row["content_hash"]:
                        apply_state(
                            conn, nid, STATUS_ACKED, last_error=None,
                            receipt_id=receipt.get("id"), receipt_at=receipt.get("received_at"),
                        )
                    else:
                        apply_state(
                            conn, nid, STATUS_CONFLICT,
                            last_error="回执内容与本地登记不一致",
                        )
                elif resp.status_code == 409:
                    detail = resp.json().get("detail", "接收端已存在不同内容")
                    apply_state(conn, nid, STATUS_CONFLICT, last_error=detail)
                else:
                    apply_state(
                        conn, nid, STATUS_UNCERTAIN,
                        last_error=f"接收端返回 {resp.status_code}，回执缺失",
                    )
        except sqlite3.Error as db_exc:
            # 回执已到但本地状态/变更记录写失败：事务已整体回滚，保持原状态可核对。
            return 500, {"detail": f"回执已到达但本地落库失败，状态未推进：{db_exc}"}
        return 200, fetch_dict(conn, nid)
    finally:
        conn.close()


def do_reconcile(nid: int) -> tuple[int, dict]:
    """凭接收端回执核对一条通知的真实状态。"""
    conn = connect()
    try:
        row = conn.execute("SELECT * FROM notifications WHERE id=?", (nid,)).fetchone()
        if row is None:
            return 404, {"detail": "通知不存在"}
        try:
            resp = httpx.get(
                f"{RECEIVER_URL}/api/receipts",
                params={"env": row["env"], "release_no": row["release_no"]},
                timeout=HTTP_TIMEOUT,
            )
        except httpx.HTTPError:
            # 接收端暂不可查：保持现状（待核仍为待核），绝不虚报成功
            try:
                with write_tx(conn):
                    set_fields(conn, nid, last_error="核对待定：接收端暂不可达")
            except sqlite3.Error as db_exc:
                return 500, {"detail": f"本地落库失败：{db_exc}"}
            out = fetch_dict(conn, nid)
            out["note"] = "接收端暂不可达，状态保持不变"
            return 200, out

        try:
            with write_tx(conn):
                if resp.status_code == 404:
                    # 接收端明确无此记录：未送达，可安全重发。
                    # 已确认（ACKED）不回退，避免迟到的“无记录”误伤已结案记录。
                    cur = conn.execute(
                        "SELECT * FROM notifications WHERE id=?", (nid,)
                    ).fetchone()
                    if cur is not None and cur["status"] == STATUS_UNCERTAIN:
                        apply_state(conn, nid, STATUS_PENDING, last_error=None)
                elif resp.status_code == 200:
                    receipt = resp.json()
                    if receipt.get("content_hash") == row["content_hash"]:
                        apply_state(
                            conn, nid, STATUS_ACKED, last_error=None,
                            receipt_id=receipt.get("id"), receipt_at=receipt.get("received_at"),
                        )
                    else:
                        apply_state(
                            conn, nid, STATUS_CONFLICT,
                            last_error="接收端已存在同环境同发布号的不同内容",
                        )
                else:
                    set_fields(
                        conn, nid,
                        last_error=f"核对失败：接收端返回 {resp.status_code}",
                    )
        except sqlite3.Error as db_exc:
            return 500, {"detail": f"核对结果本地落库失败，状态未推进：{db_exc}"}

        out = fetch_dict(conn, nid)
        if resp.status_code == 404:
            out["note"] = "接收端无此记录，可安全重发"
        return 200, out
    finally:
        conn.close()


def reconcile_all_open() -> int:
    """核对所有未结案（待核/待发送）记录，返回处理条数。"""
    conn = connect()
    try:
        rows = conn.execute(
            "SELECT id FROM notifications WHERE status IN (?, ?)",
            (STATUS_UNCERTAIN, STATUS_PENDING),
        ).fetchall()
    finally:
        conn.close()
    for r in rows:
        do_reconcile(r["id"])
    return len(rows)


def _startup_reconcile() -> None:
    """发送端重启后主动核对所有待核记录：只凭接收端回执定案。"""
    time.sleep(2)  # 等待接收端就绪
    try:
        n = reconcile_all_open()
        print(f"[startup] 重启核对完成，共处理 {n} 条待核/待发送记录", flush=True)
    except Exception as exc:  # noqa: BLE001 - 启动核对失败不致命，可稍后手动核对
        print(f"[startup] 重启核对失败（可稍后手动核对）: {exc}", flush=True)


@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    if STARTUP_RECONCILE:
        threading.Thread(target=_startup_reconcile, daemon=True).start()
    yield


app = FastAPI(title="发布值班发送端", lifespan=lifespan)


class NotificationIn(BaseModel):
    env: str
    release_no: str
    result: str


@app.get("/api/health")
def health():
    return {"ok": True}


@app.post("/api/notifications")
def create_notification(body: NotificationIn):
    """登记通知。同 (env, release_no) 同内容幂等去重，内容不同报 409 冲突。

    新建记录与首条 PENDING 变更记录在同一事务内提交。
    """
    env, release_no, result = body.env.strip(), body.release_no.strip(), body.result.strip()
    if not env or not release_no or not result:
        return JSONResponse(status_code=400, content={"detail": "env / release_no / result 均不能为空"})
    if len(env) > 64 or len(release_no) > 64 or len(result) > 64:
        return JSONResponse(status_code=400, content={"detail": "字段长度不能超过 64 字符"})

    ch = content_hash(env, release_no, result)
    conn = connect()
    try:
        created_id: int | None = None
        existing: dict | None = None
        conflict: dict | None = None
        try:
            with write_tx(conn):
                row = conn.execute(
                    "SELECT * FROM notifications WHERE env=? AND release_no=?",
                    (env, release_no),
                ).fetchone()
                if row is not None:
                    if row["content_hash"] == ch:
                        existing = row_to_dict(row)
                        existing["deduplicated"] = True
                    else:
                        conflict = row_to_dict(row)
                else:
                    ts = now_iso()
                    cur = conn.execute(
                        """INSERT INTO notifications
                           (env, release_no, result, content_hash, status,
                            attempt_count, created_at, updated_at)
                           VALUES (?,?,?,?,?,0,?,?)""",
                        (env, release_no, result, ch, STATUS_PENDING, ts, ts),
                    )
                    created_id = cur.lastrowid
                    # 首次登记也是一次实际状态变化，与通知记录同事务提交。
                    log_change(conn, created_id, env, release_no, STATUS_PENDING, ts)
        except sqlite3.Error as exc:
            return JSONResponse(status_code=500, content={"detail": f"本地写入失败：{exc}"})

        if conflict is not None:
            return JSONResponse(status_code=409, content={
                "detail": "相同环境与发布号已存在不同内容",
                "existing": conflict,
            })
        if existing is not None:
            return JSONResponse(status_code=200, content=existing)
        return JSONResponse(status_code=201, content=fetch_dict(conn, created_id))
    finally:
        conn.close()


@app.get("/api/notifications")
def list_notifications():
    conn = connect()
    try:
        rows = conn.execute("SELECT * FROM notifications ORDER BY id DESC").fetchall()
        return {"items": [row_to_dict(r) for r in rows]}
    finally:
        conn.close()


@app.get("/api/changes")
def list_changes(
    after: int = Query(default=0, ge=0, description="上次看到的游标 seq，返回其后提交的变更"),
    limit: int = Query(default=DEFAULT_PAGE_LIMIT, ge=1, le=MAX_PAGE_LIMIT),
):
    """按提交顺序翻页读取状态变更记录。

    起点 ``after`` 为上一页的 ``next_cursor``（初次为 0）。返回：
    - items：seq 升序的变更记录；
    - next_cursor：下一页起点（本页最后一条 seq，空页则为 after）；
    - has_more：是否还有下一页；
    - head：当前库内最大 seq，供页面提示“最新游标”。
    由于写事务串行且 commit 顺序与 seq 顺序一致，按 seq > cursor 翻页不漏不重。
    """
    conn = connect()
    try:
        # 同一读快照内取 head 与本页，避免 head 与本页不一致。
        conn.execute("BEGIN")
        try:
            head = conn.execute(
                "SELECT COALESCE(MAX(seq), 0) AS h FROM change_log"
            ).fetchone()["h"]
            rows = conn.execute(
                """SELECT seq, notification_id, env, release_no, status, changed_at
                   FROM change_log WHERE seq > ? ORDER BY seq ASC LIMIT ?""",
                (after, limit + 1),
            ).fetchall()
        finally:
            conn.execute("COMMIT")
    finally:
        conn.close()
    has_more = len(rows) > limit
    items = [row_to_dict(r) for r in rows[:limit]]
    next_cursor = items[-1]["seq"] if items else after
    return {
        "items": items,
        "next_cursor": next_cursor,
        "has_more": has_more,
        "head": head,
    }


@app.post("/api/notifications/{nid}/send")
def send_notification(nid: int, simulate: str | None = Query(default=None)):
    if simulate is not None and simulate not in VALID_SIMULATE:
        return JSONResponse(status_code=400, content={"detail": f"simulate 仅支持：{sorted(VALID_SIMULATE)}"})
    code, payload = do_send(nid, simulate)
    return JSONResponse(status_code=code, content=payload)


@app.post("/api/notifications/{nid}/reconcile")
def reconcile_notification(nid: int):
    code, payload = do_reconcile(nid)
    return JSONResponse(status_code=code, content=payload)


@app.post("/api/reconcile-all")
def reconcile_all_endpoint():
    n = reconcile_all_open()
    return {"reconciled": n}


@app.get("/")
def index():
    return FileResponse(os.path.join(STATIC_DIR, "index.html"))

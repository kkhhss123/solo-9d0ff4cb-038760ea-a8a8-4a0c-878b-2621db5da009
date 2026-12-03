#!/usr/bin/env python3
"""冷存录波包调阅平台（演示版，含加急调度）。

检修员复核振动异常时反复调阅冷存录波包：
- 冷盘保留原件，内置若干带 SHA-256 校验值的样例冷包；
- 申请调阅 → 从冷盘恢复（拷贝）到热卷并校验，校验通过后共用热副本下载；
- 同包并发调阅合用一次恢复 / 一份热副本，恢复中可把本次恢复提为加急，
  加急单仍共用这份副本与热卷预留；
- 冷盘同一时刻只读一块，由唯一的恢复调度线程串行授权：
  * 块与块之间优先安排急包；
  * 只要有未暂停的普通包在等，急包合计最多连续读四块，随后必须让一个
    普通包读一块；普通包/急包内部轮转，保证每个未暂停的普通包都有进展；
  * 暂停的包让出读盘机会（文件句柄保留，再次轮到时接着拷）；
  * 读/写/校验失败即清理残件与预留，等这份副本的调阅单报错，其余包照常恢复；
- 热卷按字节限额，恢复中的副本同样计入占用；
- 空间不足时自动回收闲置副本（有未归还调阅单的副本必须保留），腾不出空间则拒绝申请；
- 整包通过原有 SHA-256 校验后才开放下载。
"""
import hashlib
import json
import os
import random
import shutil
import threading
import time
import uuid
from collections import deque
from datetime import datetime

from flask import (Flask, abort, flash, jsonify, redirect, render_template,
                   request, send_file, url_for)

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
COLD_DIR = os.environ.get("COLD_DIR", os.path.join(BASE_DIR, "data", "cold"))
HOT_DIR = os.environ.get("HOT_DIR", os.path.join(BASE_DIR, "data", "hot"))
HOT_QUOTA_BYTES = int(os.environ.get("HOT_QUOTA_BYTES", str(64 * 1024 * 1024)))
CHUNK_BYTES = int(os.environ.get("RESTORE_CHUNK_BYTES", str(1024 * 1024)))
CHUNK_DELAY = float(os.environ.get("RESTORE_CHUNK_DELAY", "0.1"))
# 有未暂停普通包在等时，急包合计最多连续读的块数
URGENT_MAX_BLOCKS = int(os.environ.get("URGENT_MAX_BLOCKS", "4"))
SCHEDULER_POLL = float(os.environ.get("SCHEDULER_POLL_INTERVAL", "0.05"))
READ_LOG_SIZE = 600          # 冷盘读盘日志环（页面与实测共用）
READ_LOG_API_TAIL = 30       # /api/status 返回最近 N 条

# 内置样例冷包：(包号, 名称, 大小 MiB)
SAMPLE_PACKAGES = [
    ("VIB-2026-0001", "1号机组轴承座振动录波", 8),
    ("VIB-2026-0002", "2号机组汽轮机振动录波", 16),
    ("VIB-2026-0003", "3号给水泵振动录波", 24),
    ("VIB-2026-0004", "4号磨煤机振动录波", 32),
    ("VIB-2026-0005", "5号送风机振动录波", 40),
]

ORDER_STATE_LABELS = {
    "RESTORING": "恢复中",
    "READY": "可下载",
    "FAILED": "失败",
    "RETURNED": "已归还",
}
COPY_STATE_LABELS = {"RESTORING": "恢复中", "READY": "就绪"}
ACTIVE_ORDER_STATES = ("RESTORING", "READY")  # 未归还（仍占用副本）的调阅单状态

app = Flask(__name__)
app.secret_key = os.environ.get("SECRET_KEY", "cold-archive-demo")

lock = threading.RLock()
packages = {}  # 包号   -> {id,title,size,sha256,path,corrupted}
copies = {}    # 副本id -> {id,package_id,state,urgent,reserved,progress,paused,
               #           blocks_read,path,created_at,last_used}
orders = {}    # 单号   -> {id,package_id,copy_id,state,urgent,error,created_at,downloads}
# 恢复上下文（打开的冷/热文件句柄等）：副本id -> {gen,src,out,hasher,tmp_path}
contexts = {}
generation = 0  # 复位代次：复位后旧上下文全部作废


def now_str():
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def sha256_file(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def seed_cold_storage():
    """在冷盘生成内置样例冷包和校验清单（已存在则直接加载）。"""
    os.makedirs(COLD_DIR, exist_ok=True)
    manifest_path = os.path.join(COLD_DIR, "manifest.json")
    if not os.path.exists(manifest_path):
        manifest = {}
        for pid, title, mib in SAMPLE_PACKAGES:
            size = mib * 1024 * 1024
            fname = f"{pid}.bin"
            rng = random.Random(pid)  # 内容确定性生成，便于重建
            with open(os.path.join(COLD_DIR, fname), "wb") as f:
                remaining = size
                while remaining > 0:
                    n = min(1024 * 1024, remaining)
                    f.write(rng.randbytes(n))
                    remaining -= n
            manifest[pid] = {
                "id": pid,
                "title": title,
                "size": size,
                "sha256": sha256_file(os.path.join(COLD_DIR, fname)),
                "file": fname,
            }
        with open(manifest_path, "w", encoding="utf-8") as f:
            json.dump(manifest, f, ensure_ascii=False, indent=2)
    with open(manifest_path, encoding="utf-8") as f:
        manifest = json.load(f)
    with lock:
        packages.clear()
        for pid, meta in manifest.items():
            packages[pid] = {
                "id": pid,
                "title": meta["title"],
                "size": meta["size"],
                "sha256": meta["sha256"],
                "path": os.path.join(COLD_DIR, meta["file"]),
                "corrupted": False,
            }


def used_bytes_locked():
    """热卷已占用字节：就绪副本 + 恢复中的副本（按申请时预留的整包大小计）。"""
    return sum(c["reserved"] for c in copies.values())


def active_order_count_locked(copy_id):
    return sum(1 for o in orders.values()
               if o["copy_id"] == copy_id and o["state"] in ACTIVE_ORDER_STATES)


def evict_copy_locked(copy):
    """回收（删除）一份闲置热副本，释放其占用。"""
    try:
        os.remove(copy["path"])
    except OSError:
        pass
    copies.pop(copy["id"], None)


def close_context_locked(copy_id):
    """关闭并丢弃一份恢复上下文（复位/失败时用），残件由调用方删除。"""
    ctx = contexts.pop(copy_id, None)
    if ctx is None:
        return
    for key in ("src", "out"):
        try:
            ctx[key].close()
        except OSError:
            pass


def fail_copy(copy_id, error):
    """恢复失败：关闭句柄、删除 .part 残件、释放预留、调阅单置失败。"""
    with lock:
        copy = copies.get(copy_id)
        tmp_path = contexts.get(copy_id, {}).get("tmp_path")
        close_context_locked(copy_id)
        copies.pop(copy_id, None)
        for o in orders.values():
            if o["copy_id"] == copy_id and o["state"] == "RESTORING":
                o["state"] = "FAILED"
                o["error"] = error
    if tmp_path is not None:
        try:
            os.remove(tmp_path)
        except OSError:
            pass
    if copy is not None:
        scheduler.log_event("fail", copy, 0)


class RestoreScheduler:
    """唯一的冷盘读盘调度器：同一时刻只授权一块读取。

    调度规则（每块重新决策）：
    - 只在 state=RESTORING 且未暂停的副本中选择；暂停的包让出读盘机会；
    - 块与块之间优先急包；
    - 有未暂停普通包在等时，急包合计最多连续读 URGENT_MAX_BLOCKS 块，
      之后必须选一个普通包；普通包/急包各自按副本轮转，保证个个有进展。
    """

    def __init__(self):
        self._thread = None
        self.urgent_streak = 0          # 急包当前连续读块计数
        self._rr = {"urgent": None, "normal": None}  # 各组上次服务的副本
        self.read_log = deque(maxlen=READ_LOG_SIZE)

    def start(self):
        if self._thread is None:
            self._thread = threading.Thread(
                target=self._run, name="restore-scheduler", daemon=True)
            self._thread.start()

    def log_event(self, kind, copy, nbytes):
        self.read_log.append({
            "time": now_str(),
            "kind": kind,                                  # read / fail
            "copy_id": copy["id"],
            "package_id": copy["package_id"],
            "urgent": bool(copy["urgent"]),
            "block_no": copy["blocks_read"],
            "bytes": nbytes,
        })

    def _rotate_pick(self, pool, key):
        """组内轮转：从上次服务的副本之后开始选，保证组内每个副本都轮到。"""
        if not pool:
            return None
        pool = sorted(pool, key=lambda c: c["id"])
        ids = [c["id"] for c in pool]
        last = self._rr[key]
        idx = ids.index(last) + 1 if last in ids else 0
        chosen = pool[idx % len(pool)]
        self._rr[key] = chosen["id"]
        return chosen

    def _select_locked(self):
        """返回本轮应读一块的副本；没有可调度的副本则返回 None。"""
        waiting = [c for c in copies.values()
                   if c["state"] == "RESTORING" and not c["paused"]]
        if not waiting:
            self.urgent_streak = 0
            return None
        urgents = [c for c in waiting if c["urgent"]]
        normals = [c for c in waiting if not c["urgent"]]
        if not normals:
            # 没有普通包在等：急包不受连续块数限制
            self.urgent_streak = 0
            return self._rotate_pick(urgents, "urgent")
        if urgents and self.urgent_streak < URGENT_MAX_BLOCKS:
            chosen = self._rotate_pick(urgents, "urgent")
            if chosen is not None:
                self.urgent_streak += 1
                return chosen
        # 急包连续额度用尽（或没有急包）：让一个普通包读一块
        chosen = self._rotate_pick(normals, "normal")
        self.urgent_streak = 0
        return chosen

    def _run(self):
        global generation
        while True:
            with lock:
                # 清理复位后作废的上下文（关闭句柄，残件由 reset 删除）
                for cid in list(contexts):
                    if cid not in copies or contexts[cid]["gen"] != generation:
                        close_context_locked(cid)
                copy = self._select_locked()
                gen = generation
            if copy is None:
                time.sleep(SCHEDULER_POLL)
                continue
            self._read_one_block(copy["id"], gen)

    def _read_one_block(self, copy_id, gen):
        """给指定副本读一块（全平台同时只有这一个线程在做冷盘 I/O）。"""
        with lock:
            copy = copies.get(copy_id)
            if copy is None or copy["state"] != "RESTORING" or copy["paused"]:
                return
            pkg = packages[copy["package_id"]]
            expected = pkg["sha256"]
            corrupt_pkg = pkg["corrupted"]
            ctx = contexts.get(copy_id)
            if ctx is None or ctx["gen"] != gen:
                tmp_path = copy["path"] + f".{copy_id}.part"
                try:
                    ctx = {
                        "gen": gen,
                        "src": open(pkg["path"], "rb"),
                        "out": open(tmp_path, "wb"),
                        "hasher": hashlib.sha256(),
                        "tmp_path": tmp_path,
                    }
                except OSError as exc:
                    fail_copy(copy_id, f"恢复异常：{exc}")
                    return
                contexts[copy_id] = ctx
            # 模拟冷包损坏：冷原件不动，仅首块读出数据注入坏块
            inject_bad_block = corrupt_pkg and copy["progress"] == 0

        try:
            data = ctx["src"].read(CHUNK_BYTES)
            if not data:
                self._finalize(copy_id, gen, expected)
                return
            if inject_bad_block:
                data = bytes([data[0] ^ 0xFF]) + data[1:]
            ctx["out"].write(data)
            ctx["hasher"].update(data)
        except OSError as exc:
            fail_copy(copy_id, f"恢复异常：{exc}")
            return

        with lock:
            copy = copies.get(copy_id)
            if copy is None or contexts.get(copy_id) is not ctx:
                return  # 已被复位/失败清理
            copy["progress"] += len(data)
            copy["blocks_read"] += 1
            self.log_event("read", copy, len(data))
        time.sleep(CHUNK_DELAY)  # 模拟冷盘慢速恢复

    def _finalize(self, copy_id, gen, expected_sha):
        """读到文件尾：关句柄、校验、通过才原子改名开放下载。"""
        with lock:
            copy = copies.get(copy_id)
            ctx = contexts.get(copy_id)
            if copy is None or ctx is None or ctx["gen"] != gen:
                return
            digest = ctx["hasher"].hexdigest()
            tmp_path = ctx["tmp_path"]
            final_path = copy["path"]
            close_context_locked(copy_id)
        if digest != expected_sha:
            error = (f"校验失败：期望 sha256 {expected_sha[:16]}…，"
                     f"实际 {digest[:16]}…")
            try:
                os.remove(tmp_path)
            except OSError:
                pass
            with lock:
                copies.pop(copy_id, None)
                for o in orders.values():
                    if o["copy_id"] == copy_id and o["state"] == "RESTORING":
                        o["state"] = "FAILED"
                        o["error"] = error
                if copy is not None:
                    scheduler.log_event("fail", copy, 0)
            return
        try:
            os.replace(tmp_path, final_path)
        except OSError as exc:
            fail_copy(copy_id, f"恢复异常：{exc}")
            return
        with lock:
            copy = copies.get(copy_id)
            if copy is None:  # 恢复期间被复位
                try:
                    os.remove(final_path)
                except OSError:
                    pass
                return
            copy["state"] = "READY"
            copy["progress"] = copy["reserved"]
            copy["last_used"] = time.time()
            for o in orders.values():
                if o["copy_id"] == copy_id and o["state"] == "RESTORING":
                    o["state"] = "READY"


scheduler = RestoreScheduler()


def create_order(package_id, urgent=False):
    """受理调阅申请。返回 (order, error)；error 非空表示申请被拒绝。

    urgent=True 为故障复核加急申请：同包已有恢复时把该恢复提为加急，
    调阅单挂到同一份副本上，共用热卷预留，不另占空间。
    """
    with lock:
        pkg = packages.get(package_id)
        if pkg is None:
            return None, "冷包不存在"
        # 同包并发调阅：合用一次恢复；已就绪的共用热副本
        for c in copies.values():
            if c["package_id"] == package_id and c["state"] in ("RESTORING", "READY"):
                if urgent:
                    c["urgent"] = True  # 恢复中的副本提为加急；已就绪则仅打标记
                order = {
                    "id": uuid.uuid4().hex[:8],
                    "package_id": package_id,
                    "copy_id": c["id"],
                    "state": "READY" if c["state"] == "READY" else "RESTORING",
                    "urgent": bool(urgent),
                    "error": "",
                    "created_at": now_str(),
                    "downloads": 0,
                }
                orders[order["id"]] = order
                if urgent and c["state"] == "RESTORING":
                    for o in orders.values():
                        if o["copy_id"] == c["id"] and o["state"] == "RESTORING":
                            o["urgent"] = True
                c["last_used"] = time.time()
                return order, None
        # 需要新恢复：空间不足时先回收闲置副本（有未归还调阅单的副本保留）
        need = pkg["size"]
        while used_bytes_locked() + need > HOT_QUOTA_BYTES:
            idle = sorted(
                (c for c in copies.values()
                 if c["state"] == "READY" and active_order_count_locked(c["id"]) == 0),
                key=lambda c: c["last_used"],
            )
            if not idle:
                break
            evict_copy_locked(idle[0])
        if used_bytes_locked() + need > HOT_QUOTA_BYTES:
            return None, (
                f"热卷空间不足：需 {need} 字节，"
                f"仅剩 {HOT_QUOTA_BYTES - used_bytes_locked()} 字节，"
                "且无可回收的闲置副本（有未归还调阅单的副本必须保留），申请被拒绝"
            )
        copy = {
            "id": uuid.uuid4().hex[:8],
            "package_id": package_id,
            "state": "RESTORING",
            "urgent": bool(urgent),  # 恢复开始即按急包参与调度
            "reserved": need,       # 恢复中即按整包大小计入热卷占用
            "progress": 0,
            "paused": False,
            "blocks_read": 0,
            "path": os.path.join(HOT_DIR, f"{package_id}.bin"),
            "created_at": now_str(),
            "last_used": time.time(),
        }
        copies[copy["id"]] = copy
        order = {
            "id": uuid.uuid4().hex[:8],
            "package_id": package_id,
            "copy_id": copy["id"],
            "state": "RESTORING",
            "urgent": bool(urgent),
            "error": "",
            "created_at": now_str(),
            "downloads": 0,
        }
        orders[order["id"]] = order
        # 恢复由唯一的调度线程统一安排，不再每副本开线程
        return order, None


def escalate_copy(copy_id):
    """把一次进行中的恢复提为加急（幂等）。"""
    with lock:
        copy = copies.get(copy_id)
        if copy is None:
            return False, "副本不存在"
        if copy["state"] != "RESTORING":
            return False, "副本不在恢复中，无需加急"
        copy["urgent"] = True
        for o in orders.values():
            if o["copy_id"] == copy_id and o["state"] == "RESTORING":
                o["urgent"] = True
        return True, f"副本 {copy_id} 的恢复已提为加急，同包调阅单共用该副本与热卷预留"


def return_order(order_id):
    with lock:
        order = orders.get(order_id)
        if order is None:
            return False, "调阅单不存在"
        if order["state"] != "READY":
            return False, f"当前状态（{ORDER_STATE_LABELS.get(order['state'], order['state'])}）不能归还"
        order["state"] = "RETURNED"
        return True, f"调阅单 {order_id} 已归还，副本转为闲置（空间不足时自动回收）"


# ---------------- 页面 ----------------

@app.get("/")
def index():
    with lock:
        return render_template(
            "index.html",
            packages=sorted(packages.values(), key=lambda p: p["id"]),
            copies=sorted(copies.values(), key=lambda c: c["created_at"]),
            orders=sorted(orders.values(), key=lambda o: o["created_at"], reverse=True),
            used=used_bytes_locked(),
            quota=HOT_QUOTA_BYTES,
            active_counts={c["id"]: active_order_count_locked(c["id"])
                           for c in copies.values()},
            order_labels=ORDER_STATE_LABELS,
            copy_labels=COPY_STATE_LABELS,
            scheduler_info=_scheduler_info_locked(),
        )


def _scheduler_info_locked(full_log=False):
    waiting = [c for c in copies.values()
               if c["state"] == "RESTORING" and not c["paused"]]
    log = list(scheduler.read_log)  # 时间正序
    if not full_log:
        log = list(reversed(log))[:READ_LOG_API_TAIL]
    return {
        "urgent_streak": scheduler.urgent_streak,
        "urgent_max_blocks": URGENT_MAX_BLOCKS,
        "waiting_urgent": sum(1 for c in waiting if c["urgent"]),
        "waiting_normal": sum(1 for c in waiting if not c["urgent"]),
        "read_log": log,
    }


@app.post("/orders")
def create_order_form():
    pid = request.form.get("package_id", "")
    urgent = request.form.get("urgent") == "1"
    order, error = create_order(pid, urgent=urgent)
    if error:
        flash(error, "error")
    else:
        kind = "加急" if urgent else ""
        flash(f"调阅单 {order['id']} 已受理（{kind}{ORDER_STATE_LABELS[order['state']]}）", "ok")
    return redirect(url_for("index"))


@app.post("/orders/<order_id>/return")
def return_order_form(order_id):
    ok, msg = return_order(order_id)
    flash(msg, "ok" if ok else "error")
    return redirect(url_for("index"))


@app.get("/orders/<order_id>/download")
def download_order(order_id):
    with lock:
        order = orders.get(order_id)
        if order is None:
            abort(404)
        if order["state"] != "READY":
            abort(409)
        copy = copies.get(order["copy_id"])
        if copy is None or copy["state"] != "READY":
            abort(410)
        path = copy["path"]
        download_name = f"{order['package_id']}.bin"
        copy["last_used"] = time.time()
        order["downloads"] += 1
    return send_file(path, as_attachment=True, download_name=download_name)


@app.post("/packages/<package_id>/corrupt")
def toggle_corrupt(package_id):
    with lock:
        pkg = packages.get(package_id)
        if pkg is None:
            abort(404)
        pkg["corrupted"] = not pkg["corrupted"]
        corrupted = pkg["corrupted"]
    flash(f"冷包 {package_id} " + ("已标记损坏，下次恢复将校验失败"
                                  if corrupted else "已恢复完好"), "ok")
    return redirect(url_for("index"))


@app.post("/copies/<copy_id>/pause")
def toggle_pause(copy_id):
    with lock:
        copy = copies.get(copy_id)
        if copy is None or copy["state"] != "RESTORING":
            abort(409)
        copy["paused"] = not copy["paused"]
        paused = copy["paused"]
    flash(f"副本 {copy_id} 已{'暂停（让出读盘机会，进度与占用保留）' if paused else '继续'}恢复", "ok")
    return redirect(url_for("index"))


@app.post("/copies/<copy_id>/urgent")
def escalate_copy_form(copy_id):
    ok, msg = escalate_copy(copy_id)
    flash(msg, "ok" if ok else "error")
    return redirect(url_for("index"))


@app.post("/copies/<copy_id>/evict")
def evict_copy(copy_id):
    with lock:
        copy = copies.get(copy_id)
        if copy is None:
            abort(404)
        if copy["state"] != "READY" or active_order_count_locked(copy_id) > 0:
            abort(409)
        evict_copy_locked(copy)
    flash(f"闲置副本 {copy_id} 已回收", "ok")
    return redirect(url_for("index"))


# ---------------- JSON API（页面与自动化实测共用） ----------------

@app.get("/api/status")
def api_status():
    with lock:
        return jsonify({
            "quota_bytes": HOT_QUOTA_BYTES,
            "used_bytes": used_bytes_locked(),
            "packages": [{
                "id": p["id"], "title": p["title"], "size_bytes": p["size"],
                "sha256": p["sha256"], "corrupted": p["corrupted"],
            } for p in sorted(packages.values(), key=lambda p: p["id"])],
            "copies": [{
                "id": c["id"], "package_id": c["package_id"], "state": c["state"],
                "urgent": c["urgent"],
                "reserved_bytes": c["reserved"], "progress_bytes": c["progress"],
                "blocks_read": c["blocks_read"], "paused": c["paused"],
                "active_orders": active_order_count_locked(c["id"]),
            } for c in copies.values()],
            "orders": [{
                "id": o["id"], "package_id": o["package_id"],
                "copy_id": o["copy_id"], "state": o["state"], "urgent": o["urgent"],
                "error": o["error"],
                "created_at": o["created_at"], "downloads": o["downloads"],
            } for o in orders.values()],
            "scheduler": _scheduler_info_locked(
                full_log=bool(request.args.get("full_log"))),
        })


@app.post("/api/orders")
def api_create_order():
    data = request.get_json(silent=True) or {}
    order, error = create_order(
        data.get("package_id", ""), urgent=bool(data.get("urgent", False)))
    if error:
        return jsonify({"error": error}), 409
    return jsonify(order), 201


@app.post("/api/orders/<order_id>/return")
def api_return_order(order_id):
    ok, msg = return_order(order_id)
    if ok:
        return jsonify({"message": msg})
    return jsonify({"error": msg}), 409


@app.post("/api/packages/<package_id>/corrupt")
def api_toggle_corrupt(package_id):
    with lock:
        pkg = packages.get(package_id)
        if pkg is None:
            return jsonify({"error": "冷包不存在"}), 404
        pkg["corrupted"] = not pkg["corrupted"]
        return jsonify({"id": package_id, "corrupted": pkg["corrupted"]})


@app.post("/api/copies/<copy_id>/pause")
def api_toggle_pause(copy_id):
    with lock:
        copy = copies.get(copy_id)
        if copy is None or copy["state"] != "RESTORING":
            return jsonify({"error": "副本不在恢复中"}), 409
        copy["paused"] = not copy["paused"]
        return jsonify({"id": copy_id, "paused": copy["paused"]})


@app.post("/api/copies/<copy_id>/urgent")
def api_escalate_copy(copy_id):
    ok, msg = escalate_copy(copy_id)
    if not ok:
        return jsonify({"error": msg}), 409
    with lock:
        copy = copies.get(copy_id)
        return jsonify({"id": copy_id, "urgent": copy["urgent"]})


@app.post("/api/reset")
def api_reset():
    """清空全部调阅单/热副本/损坏标记并擦除热卷（演示与实测用）。"""
    global generation
    with lock:
        for cid in list(contexts):
            close_context_locked(cid)
        generation += 1
        copies.clear()
        orders.clear()
        scheduler.urgent_streak = 0
        scheduler._rr = {"urgent": None, "normal": None}
        scheduler.read_log.clear()
        for p in packages.values():
            p["corrupted"] = False
    shutil.rmtree(HOT_DIR, ignore_errors=True)
    os.makedirs(HOT_DIR, exist_ok=True)
    return jsonify({"ok": True})


# 模块加载即初始化（gunicorn 单 worker 多线程运行，状态在进程内存中）
seed_cold_storage()
shutil.rmtree(HOT_DIR, ignore_errors=True)
os.makedirs(HOT_DIR, exist_ok=True)
scheduler.start()

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", "8000")),
            threaded=True)

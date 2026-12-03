#!/usr/bin/env python3
"""冷存录波包调阅平台（演示版）。

检修员复核振动异常时反复调阅冷存录波包：
- 冷盘保留原件，内置若干带 SHA-256 校验值的样例冷包；
- 申请调阅 → 从冷盘恢复（拷贝）到热卷并校验，校验通过后共用热副本下载；
- 同包并发调阅合用一次恢复 / 一份热副本；
- 热卷按字节限额，恢复中的副本同样计入占用；
- 空间不足时自动回收闲置副本（有未归还调阅单的副本必须保留），腾不出空间则拒绝申请；
- 恢复失败（如冷包损坏校验不过）清掉残件和本次占用，等这份副本的调阅单报错，
  其他已可下载的调阅单不受影响；
- 支持暂停/继续恢复、模拟冷包损坏、查看调阅单状态与热卷用量。
"""
import hashlib
import json
import os
import random
import shutil
import threading
import time
import uuid
from datetime import datetime

from flask import (Flask, abort, flash, jsonify, redirect, render_template,
                   request, send_file, url_for)

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
COLD_DIR = os.environ.get("COLD_DIR", os.path.join(BASE_DIR, "data", "cold"))
HOT_DIR = os.environ.get("HOT_DIR", os.path.join(BASE_DIR, "data", "hot"))
HOT_QUOTA_BYTES = int(os.environ.get("HOT_QUOTA_BYTES", str(64 * 1024 * 1024)))
CHUNK_BYTES = int(os.environ.get("RESTORE_CHUNK_BYTES", str(1024 * 1024)))
CHUNK_DELAY = float(os.environ.get("RESTORE_CHUNK_DELAY", "0.1"))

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
copies = {}    # 副本id -> {id,package_id,state,reserved,progress,paused,path,created_at,last_used}
orders = {}    # 单号   -> {id,package_id,copy_id,state,error,created_at,downloads}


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


def create_order(package_id):
    """受理调阅申请。返回 (order, error)；error 非空表示申请被拒绝。"""
    with lock:
        pkg = packages.get(package_id)
        if pkg is None:
            return None, "冷包不存在"
        # 同包并发调阅：合用一次恢复；已就绪的共用热副本
        for c in copies.values():
            if c["package_id"] == package_id and c["state"] in ("RESTORING", "READY"):
                order = {
                    "id": uuid.uuid4().hex[:8],
                    "package_id": package_id,
                    "copy_id": c["id"],
                    "state": "READY" if c["state"] == "READY" else "RESTORING",
                    "error": "",
                    "created_at": now_str(),
                    "downloads": 0,
                }
                orders[order["id"]] = order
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
            "reserved": need,  # 恢复中即按整包大小计入热卷占用
            "progress": 0,
            "paused": False,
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
            "error": "",
            "created_at": now_str(),
            "downloads": 0,
        }
        orders[order["id"]] = order
        threading.Thread(target=restore_worker, args=(copy["id"],),
                         daemon=True).start()
        return order, None


def restore_worker(copy_id):
    """后台恢复：分块从冷盘拷贝到热卷（可暂停），完成后校验 SHA-256。"""
    with lock:
        copy = copies.get(copy_id)
        if copy is None:
            return
        pkg = packages[copy["package_id"]]
        src_path = pkg["path"]
        corrupted = pkg["corrupted"]
        expected = pkg["sha256"]
        tmp_path = copy["path"] + f".{copy_id}.part"
    error = None
    h = hashlib.sha256()
    first = True
    try:
        with open(src_path, "rb") as src, open(tmp_path, "wb") as out:
            while True:
                with lock:
                    copy = copies.get(copy_id)
                if copy is None:  # 复位等情况，恢复被取消
                    error = "恢复已取消"
                    break
                if copy["paused"]:
                    time.sleep(0.1)
                    continue
                data = src.read(CHUNK_BYTES)
                if not data:
                    break
                if corrupted and first:  # 模拟冷包损坏：冷原件不动，读出的数据有坏块
                    data = bytes([data[0] ^ 0xFF]) + data[1:]
                first = False
                out.write(data)
                h.update(data)
                with lock:
                    copy = copies.get(copy_id)
                    if copy is not None:
                        copy["progress"] += len(data)
                time.sleep(CHUNK_DELAY)  # 模拟冷盘恢复耗时
    except OSError as exc:
        error = f"恢复异常：{exc}"

    if error is None and h.hexdigest() != expected:
        error = (f"校验失败：期望 sha256 {expected[:16]}…，"
                 f"实际 {h.hexdigest()[:16]}…")

    if error is not None:
        # 恢复失败：清掉残件和本次占用；等这份副本的调阅单报错
        try:
            os.remove(tmp_path)
        except OSError:
            pass
        with lock:
            if copies.pop(copy_id, None) is not None:
                for o in orders.values():
                    if o["copy_id"] == copy_id and o["state"] == "RESTORING":
                        o["state"] = "FAILED"
                        o["error"] = error
        return

    with lock:
        copy = copies.get(copy_id)
        if copy is None:  # 恢复期间被复位
            try:
                os.remove(tmp_path)
            except OSError:
                pass
            return
        os.replace(tmp_path, copy["path"])
        copy["state"] = "READY"
        copy["progress"] = copy["reserved"]
        copy["last_used"] = time.time()
        for o in orders.values():
            if o["copy_id"] == copy_id and o["state"] == "RESTORING":
                o["state"] = "READY"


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
        )


@app.post("/orders")
def create_order_form():
    order, error = create_order(request.form.get("package_id", ""))
    if error:
        flash(error, "error")
    else:
        flash(f"调阅单 {order['id']} 已受理（{ORDER_STATE_LABELS[order['state']]}）", "ok")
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
    flash(f"副本 {copy_id} 已{'暂停' if paused else '继续'}恢复", "ok")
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
                "reserved_bytes": c["reserved"], "progress_bytes": c["progress"],
                "paused": c["paused"],
                "active_orders": active_order_count_locked(c["id"]),
            } for c in copies.values()],
            "orders": [{
                "id": o["id"], "package_id": o["package_id"],
                "copy_id": o["copy_id"], "state": o["state"], "error": o["error"],
                "created_at": o["created_at"], "downloads": o["downloads"],
            } for o in orders.values()],
        })


@app.post("/api/orders")
def api_create_order():
    data = request.get_json(silent=True) or {}
    order, error = create_order(data.get("package_id", ""))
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


@app.post("/api/reset")
def api_reset():
    """清空全部调阅单/热副本/损坏标记并擦除热卷（演示与实测用）。"""
    with lock:
        copies.clear()
        orders.clear()
        for p in packages.values():
            p["corrupted"] = False
    shutil.rmtree(HOT_DIR, ignore_errors=True)
    os.makedirs(HOT_DIR, exist_ok=True)
    return jsonify({"ok": True})


# 模块加载即初始化（gunicorn 单 worker 多线程运行，状态在进程内存中）
seed_cold_storage()
shutil.rmtree(HOT_DIR, ignore_errors=True)
os.makedirs(HOT_DIR, exist_ok=True)

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", "8000")),
            threaded=True)

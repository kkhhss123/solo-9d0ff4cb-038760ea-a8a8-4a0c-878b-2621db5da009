#!/usr/bin/env python3
"""端到端实测脚本（对运行中的服务执行）：

场景A 同包并发调阅：合用一次恢复、共用热副本下载、归还未清前副本保留
场景B 恢复失败：清残件与占用、等该副本的单报错、其他已可下载的单照常用、修复后可再调阅
场景C 热卷限额：限额内直接恢复、腾不出空间拒绝、回收闲置后放行、有未归还单的副本保留
场景D 暂停/继续恢复：暂停期间进度停滞、恢复中的副本计入热卷占用、继续后完成

用法：BASE_URL=http://localhost:8080 python3 tests/test_flow.py
"""
import hashlib
import os
import sys
import time

import requests

BASE = os.environ.get("BASE_URL", "http://localhost:8080")
MIB = 1024 * 1024
PKG = {
    "VIB-2026-0001": 8 * MIB,
    "VIB-2026-0002": 16 * MIB,
    "VIB-2026-0003": 24 * MIB,
    "VIB-2026-0004": 32 * MIB,
    "VIB-2026-0005": 40 * MIB,
}

failures = []


def check(name, cond, detail=""):
    print(f"[{'PASS' if cond else 'FAIL'}] {name}" + (f" — {detail}" if detail else ""))
    if not cond:
        failures.append(name)


def status():
    return requests.get(f"{BASE}/api/status", timeout=10).json()


def reset():
    requests.post(f"{BASE}/api/reset", timeout=30).raise_for_status()


def create_order(pid, expect=201):
    r = requests.post(f"{BASE}/api/orders", json={"package_id": pid}, timeout=10)
    if expect is not None:
        assert r.status_code == expect, f"申请 {pid}: {r.status_code} {r.text}"
    return r


def wait_order(oid, want, timeout=90):
    deadline = time.time() + timeout
    while time.time() < deadline:
        for o in status()["orders"]:
            if o["id"] == oid and o["state"] == want:
                return o
        time.sleep(0.3)
    raise TimeoutError(f"调阅单 {oid} 未在 {timeout}s 内变为 {want}")


def wait_copy_ready(pid, timeout=120):
    deadline = time.time() + timeout
    while time.time() < deadline:
        for c in status()["copies"]:
            if c["package_id"] == pid and c["state"] == "READY":
                return c
        time.sleep(0.3)
    raise TimeoutError(f"{pid} 的热副本未在 {timeout}s 内就绪")


def download(oid):
    r = requests.get(f"{BASE}/orders/{oid}/download", timeout=60)
    r.raise_for_status()
    return hashlib.sha256(r.content).hexdigest()


def pkg_sha(pid):
    for p in status()["packages"]:
        if p["id"] == pid:
            return p["sha256"]
    raise KeyError(pid)


def used():
    return status()["used_bytes"]


def scenario_concurrent():
    print("\n== 场景A：同包并发调阅 ==")
    reset()
    pid = "VIB-2026-0002"  # 16 MiB
    o1 = create_order(pid).json()
    o2 = create_order(pid).json()  # 恢复进行中再次申请
    check("两张调阅单均受理", True, f"{o1['id']}, {o2['id']}")
    check("并发调阅合用同一副本", o1["copy_id"] == o2["copy_id"],
          f"{o1['copy_id']} vs {o2['copy_id']}")
    n = len([c for c in status()["copies"] if c["package_id"] == pid])
    check("同包只发起一次恢复", n == 1, f"副本数={n}")
    wait_copy_ready(pid)
    wait_order(o1["id"], "READY")
    wait_order(o2["id"], "READY")
    check("两单均转为可下载", True)
    check("热卷只计一份占用", used() == PKG[pid], f"used={used()}")
    same = download(o1["id"]) == pkg_sha(pid) == download(o2["id"])
    check("两单共用热副本下载且 SHA-256 与清单一致", same)
    requests.post(f"{BASE}/api/orders/{o2['id']}/return", timeout=10).raise_for_status()
    cs = [c for c in status()["copies"] if c["package_id"] == pid]
    check("归还一单后副本仍保留（另一单未归还）",
          len(cs) == 1 and cs[0]["active_orders"] == 1)
    return o1["id"]  # 保持未归还，供场景B/C 验证


def scenario_failure(keep_oid):
    print("\n== 场景B：恢复失败 ==")
    pid = "VIB-2026-0001"  # 8 MiB
    before = used()
    r = requests.post(f"{BASE}/api/packages/{pid}/corrupt", timeout=10)
    check("模拟冷包损坏", r.json().get("corrupted") is True)
    o = wait_order(create_order(pid).json()["id"], "FAILED")
    check("等这份副本的调阅单报错", "校验失败" in o["error"], o["error"])
    time.sleep(0.5)
    check("残件与本次占用已清理", used() == before, f"used={used()}，失败前={before}")
    check("该包无残留热副本", all(c["package_id"] != pid for c in status()["copies"]))
    check("其他已可下载的单照常用", download(keep_oid) == pkg_sha("VIB-2026-0002"))
    requests.post(f"{BASE}/api/packages/{pid}/corrupt", timeout=10)  # 恢复完好
    o2 = wait_order(create_order(pid).json()["id"], "READY")
    check("冷包恢复完好后可重新调阅并下载", download(o2["id"]) == pkg_sha(pid))
    return o2["id"]  # 保持未归还，供场景C 验证


def scenario_quota(keep_oid_a, keep_oid_b):
    print("\n== 场景C：热卷限额、闲置回收与拒绝 ==")
    check("场景A/B 遗留占用累计正确", used() == 24 * MIB, f"used={used()}")
    o5 = create_order("VIB-2026-0004").json()  # 32 MiB → 56 MiB
    wait_order(o5["id"], "READY")
    check("限额内可直接恢复", used() == 56 * MIB, f"used={used()}")
    r = create_order("VIB-2026-0003", expect=None)  # 56+24=80 > 64，且均有未归还单
    check("腾不出空间时拒绝申请", r.status_code == 409, f"{r.status_code} {r.json().get('error', '')[:40]}…")
    requests.post(f"{BASE}/api/orders/{keep_oid_b}/return", timeout=10)  # 释放 8 MiB 为闲置
    r = create_order("VIB-2026-0003", expect=None)  # 回收 8 后 48+24=72 > 64，仍拒绝
    check("只回收 8MiB 闲置仍不够则继续拒绝", r.status_code == 409)
    requests.post(f"{BASE}/api/orders/{o5['id']}/return", timeout=10)  # 再释放 32 MiB 为闲置
    o6 = create_order("VIB-2026-0003").json()       # 回收 8+32 后 16+24=40 ≤ 64
    wait_order(o6["id"], "READY")
    st = status()
    check("自动回收闲置副本后恢复成功", st["used_bytes"] == 40 * MIB,
          f"used={st['used_bytes']}")
    have = {c["package_id"] for c in st["copies"]}
    check("闲置副本（8MiB/32MiB）已被回收",
          "VIB-2026-0001" not in have and "VIB-2026-0004" not in have)
    check("有未归还调阅单的副本被保留", "VIB-2026-0002" in have)
    check("被保留副本上的调阅单仍可下载", download(keep_oid_a) == pkg_sha("VIB-2026-0002"))


def scenario_pause():
    print("\n== 场景D：暂停/继续恢复 ==")
    reset()
    pid = "VIB-2026-0005"  # 40 MiB
    o = create_order(pid).json()
    copy = None
    deadline = time.time() + 30
    while time.time() < deadline:  # 等恢复启动
        cs = [c for c in status()["copies"] if c["package_id"] == pid]
        if cs and cs[0]["state"] == "RESTORING":
            copy = cs[0]
            break
        time.sleep(0.1)
    check("恢复任务已启动", copy is not None)
    r = requests.post(f"{BASE}/api/copies/{copy['id']}/pause", timeout=10).json()
    check("暂停恢复", r.get("paused") is True)
    p1 = [c for c in status()["copies"] if c["id"] == copy["id"]][0]["progress_bytes"]
    time.sleep(2.0)
    c2 = [c for c in status()["copies"] if c["id"] == copy["id"]][0]
    check("暂停期间进度停滞", c2["progress_bytes"] == p1,
          f"{p1} -> {c2['progress_bytes']}")
    check("恢复中的副本计入热卷占用",
          used() == PKG[pid] and c2["progress_bytes"] < PKG[pid],
          f"used={used()}，进度={c2['progress_bytes']}")
    r = requests.post(f"{BASE}/api/copies/{copy['id']}/pause", timeout=10).json()
    check("继续恢复", r.get("paused") is False)
    wait_order(o["id"], "READY", timeout=180)
    check("继续后恢复完成且下载校验一致", download(o["id"]) == pkg_sha(pid))


def wait_ready():
    deadline = time.time() + 60
    while time.time() < deadline:
        try:
            if status()["packages"]:
                return
        except Exception:
            pass
        time.sleep(1)
    raise SystemExit("服务未就绪")


def main():
    print(f"目标服务：{BASE}")
    wait_ready()
    keep_a = scenario_concurrent()
    keep_b = scenario_failure(keep_a)
    scenario_quota(keep_a, keep_b)
    scenario_pause()
    print()
    if failures:
        print(f"共 {len(failures)} 项未通过：{failures}")
        sys.exit(1)
    print("全部实测通过 ✅")


if __name__ == "__main__":
    main()

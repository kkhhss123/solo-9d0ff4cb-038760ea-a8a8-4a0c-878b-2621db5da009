#!/usr/bin/env python3
"""端到端实测脚本（对运行中的服务执行）：

场景A 同包并发调阅：合用一次恢复、共用热副本下载、归还未清前副本保留
场景B 恢复失败：清残件与占用、等该副本的单报错、其他已可下载的单照常用、修复后可再调阅
场景C 热卷限额：限额内直接恢复、腾不出空间拒绝、回收闲置后放行、有未归还单的副本保留
场景D 暂停/继续恢复：暂停期间进度停滞、恢复中的副本计入热卷占用、继续后完成
场景E 中途加急：恢复中提交加急申请，同包共用副本与热卷预留，恢复提为加急
场景F 连续急读：有未暂停普通包在等时急包最多连读四块即让出一块；普通包轮转有进展；
                急单与普通单同包时挂同一副本
场景G 暂停让出与失败清理：暂停包不读盘、其余包照常恢复；读写/校验失败清残件释放占用

用法：BASE_URL=http://localhost:8080 python3 tests/test_flow.py
"""
import hashlib
import os
import sys
import time

import requests

BASE = os.environ.get("BASE_URL", "http://localhost:8080")
MIB = 1024 * 1024
URGENT_LIMIT = int(os.environ.get("URGENT_MAX_BLOCKS", "4"))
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


def create_order(pid, urgent=False, expect=201):
    r = requests.post(f"{BASE}/api/orders",
                      json={"package_id": pid, "urgent": urgent}, timeout=10)
    if expect is not None:
        assert r.status_code == expect, f"申请 {pid}: {r.status_code} {r.text}"
    return r


def wait_order(oid, want, timeout=120):
    deadline = time.time() + timeout
    while time.time() < deadline:
        for o in status()["orders"]:
            if o["id"] == oid and o["state"] == want:
                return o
        time.sleep(0.3)
    raise TimeoutError(f"调阅单 {oid} 未在 {timeout}s 内变为 {want}")


def wait_copy_ready(pid, timeout=180):
    deadline = time.time() + timeout
    while time.time() < deadline:
        for c in status()["copies"]:
            if c["package_id"] == pid and c["state"] == "READY":
                return c
        time.sleep(0.3)
    raise TimeoutError(f"{pid} 的热副本未在 {timeout}s 内就绪")


def get_copy(cid):
    for c in status()["copies"]:
        if c["id"] == cid:
            return c
    return None


def get_copy_for(pid):
    for c in status()["copies"]:
        if c["package_id"] == pid:
            return c
    return None


def wait_restoring(pid, timeout=30):
    deadline = time.time() + timeout
    while time.time() < deadline:
        c = get_copy_for(pid)
        if c is not None and c["state"] == "RESTORING":
            return c
        time.sleep(0.1)
    raise TimeoutError(f"{pid} 的恢复未启动")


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
    copy = wait_restoring(pid)
    check("恢复任务已启动", copy is not None)
    r = requests.post(f"{BASE}/api/copies/{copy['id']}/pause", timeout=10).json()
    check("暂停恢复", r.get("paused") is True)
    p1 = get_copy(copy["id"])["progress_bytes"]
    time.sleep(2.0)
    c2 = get_copy(copy["id"])
    check("暂停期间进度停滞", c2["progress_bytes"] == p1,
          f"{p1} -> {c2['progress_bytes']}")
    check("恢复中的副本计入热卷占用",
          used() == PKG[pid] and c2["progress_bytes"] < PKG[pid],
          f"used={used()}，进度={c2['progress_bytes']}")
    r = requests.post(f"{BASE}/api/copies/{copy['id']}/pause", timeout=10).json()
    check("继续恢复", r.get("paused") is False)
    wait_order(o["id"], "READY", timeout=180)
    check("继续后恢复完成且下载校验一致", download(o["id"]) == pkg_sha(pid))


def scenario_urgent_midflight():
    print("\n== 场景E：恢复中途加急（同包共用副本与预留）==")
    reset()
    pid = "VIB-2026-0004"  # 32 MiB
    o_normal = create_order(pid).json()
    copy = wait_restoring(pid)
    check("普通调阅先进入恢复", get_copy(copy["id"])["urgent"] is False)
    before = used()
    # 恢复进行中提交加急申请
    o_urg = create_order(pid, urgent=True).json()
    check("加急单挂到同一副本", o_urg["copy_id"] == copy["id"],
          f"{o_urg['copy_id']} vs {copy['id']}")
    c2 = get_copy(copy["id"])
    check("本次恢复已提为加急", c2["urgent"] is True)
    check("加急不另占热卷（共用预留）", used() == before, f"used {before} -> {used()}")
    st = status()
    o1 = next(o for o in st["orders"] if o["id"] == o_normal["id"])
    o2 = next(o for o in st["orders"] if o["id"] == o_urg["id"])
    check("加急单带加急标记", o2["urgent"] is True and o1["urgent"] is True)
    wait_order(o_normal["id"], "READY", timeout=180)
    wait_order(o_urg["id"], "READY", timeout=30)
    check("加急后整包仍经原 SHA-256 校验才开放下载",
          download(o_urg["id"]) == pkg_sha(pid) == download(o_normal["id"]))
    # 直接调“提为加急”接口（幂等）
    reset()
    o3 = create_order("VIB-2026-0003").json()
    c3 = wait_restoring("VIB-2026-0003")
    r = requests.post(f"{BASE}/api/copies/{c3['id']}/urgent", timeout=10)
    check("加急接口返回成功", r.status_code == 200 and r.json().get("urgent") is True)
    r = requests.post(f"{BASE}/api/copies/{c3['id']}/urgent", timeout=10)
    check("加急接口幂等", r.status_code == 200 and r.json().get("urgent") is True)
    wait_order(o3["id"], "READY", timeout=180)


def scenario_urgent_streak():
    print("\n== 场景F：连续急读限制与普通包轮转进展 ==")
    reset()
    # 两个普通包先排队，再提一个加急包；都未暂停（8+16+24=48MiB，在 64MiB 限额内）
    o_n1 = create_order("VIB-2026-0002").json()   # 16 MiB 普通
    o_n2 = create_order("VIB-2026-0001").json()   # 8 MiB 普通
    o_u = create_order("VIB-2026-0003", urgent=True).json()  # 24 MiB 加急
    c_n1, c_n2 = wait_restoring("VIB-2026-0002"), wait_restoring("VIB-2026-0001")
    c_u = wait_restoring("VIB-2026-0003")
    check("加急副本参与调度且带标记", get_copy(c_u["id"])["urgent"] is True)
    check("三个恢复任务并存",
          {c["package_id"] for c in status()["copies"]} ==
          {"VIB-2026-0001", "VIB-2026-0002", "VIB-2026-0003"})

    # 采样一段时间，记录每个副本被授权读块的顺序（服务器串行，日志即授权顺序）
    # full_log=1 返回时间正序的完整读盘日志；按 (副本,块序) 累积去重
    deadline = time.time() + 25
    seen = {}
    while time.time() < deadline:
        st = requests.get(f"{BASE}/api/status?full_log=1", timeout=10).json()
        if all(c["state"] == "READY" for c in st["copies"]):
            break
        for e in st["scheduler"]["read_log"]:
            seen.setdefault((e["copy_id"], e["block_no"]), e["urgent"])
        time.sleep(0.2)
    # 读盘日志为全局时间序；去重后保持首次出现的顺序
    seen_seq = [(cid, blk, is_urgent) for (cid, blk), is_urgent in seen.items()]
    check("采集到足量读盘记录", len(seen_seq) >= 12, f"记录数={len(seen_seq)}")

    # 规则1：有普通包在等时，急包连读不超过四块
    max_run = run = 0
    for _, _, is_urgent in seen_seq:
        run = run + 1 if is_urgent else 0
        max_run = max(max_run, run)
    check(f"急包连读不超过 {URGENT_LIMIT} 块", max_run <= URGENT_LIMIT,
          f"实测最大连读={max_run}")

    # 规则2：每个未暂停普通包都有进展（采样期内均读过块，且最终都完成）
    blocks = {c_n1["id"]: 0, c_n2["id"]: 0, c_u["id"]: 0}
    for cid, _, _ in seen_seq:
        if cid in blocks:
            blocks[cid] += 1
    check("普通包1 在加急压力下仍有读盘进展", blocks[c_n1["id"]] > 0,
          f"读块 {blocks[c_n1['id']]}")
    check("普通包2 在加急压力下仍有读盘进展", blocks[c_n2["id"]] > 0,
          f"读块 {blocks[c_n2['id']]}")
    for oid in (o_n1["id"], o_n2["id"], o_u["id"]):
        wait_order(oid, "READY", timeout=180)
    final = {c["package_id"]: c["blocks_read"] for c in status()["copies"]}
    check("三个包全部恢复完成（急包不饿死普通包）",
          final == {"VIB-2026-0001": 8, "VIB-2026-0002": 16, "VIB-2026-0003": 24},
          str(final))

    # 规则4：同包加急单与普通单共用一份副本
    reset()
    base = create_order("VIB-2026-0002").json()
    wait_restoring("VIB-2026-0002")
    urg = create_order("VIB-2026-0002", urgent=True).json()
    check("同包普通单与加急单共用副本", urg["copy_id"] == base["copy_id"])
    check("热卷仍只计一份占用", used() == PKG["VIB-2026-0002"])
    wait_order(base["id"], "READY", timeout=120)


def scenario_pause_yield_and_failure():
    print("\n== 场景G：暂停让出读盘机会 / 恢复失败清理 ==")
    reset()
    # 暂停一个普通包，另一个普通包 + 一个加急包照常恢复（24+16+8=48MiB，限额内）
    o_paused = create_order("VIB-2026-0003").json()  # 24 MiB 将暂停
    c_paused = wait_restoring("VIB-2026-0003")
    requests.post(f"{BASE}/api/copies/{c_paused['id']}/pause", timeout=10).raise_for_status()
    progress_at_pause = get_copy(c_paused["id"])["progress_bytes"]
    o_other = create_order("VIB-2026-0002").json()    # 16 MiB 普通
    o_urg = create_order("VIB-2026-0001", urgent=True).json()  # 8 MiB 加急
    c_urg = wait_restoring("VIB-2026-0001")
    # 让其它两个恢复推进约 6 秒
    time.sleep(6.0)
    st = status()
    cp = next(c for c in st["copies"] if c["id"] == c_paused["id"])
    co = next(c for c in st["copies"] if c["id"] == c_urg["id"])
    check("暂停的包让出读盘机会（进度停滞）",
          cp["progress_bytes"] == progress_at_pause,
          f"{progress_at_pause} -> {cp['progress_bytes']}")
    check("其余包照常恢复（加急包有进展）", co["progress_bytes"] > 0,
          f"加急进度={co['progress_bytes']}")
    read_during_pause = [
        e for e in st["scheduler"]["read_log"] if e["copy_id"] == c_paused["id"]
        and e["block_no"] > cp["blocks_read"]]
    check("读盘日志中暂停包无新增读块", read_during_pause == [])
    # 继续后能恢复完成（接着拷，不重头）
    requests.post(f"{BASE}/api/copies/{c_paused['id']}/pause", timeout=10).raise_for_status()
    wait_order(o_paused["id"], "READY", timeout=180)
    check("暂停包继续后完成且校验通过", download(o_paused["id"]) == pkg_sha("VIB-2026-0003"))
    wait_order(o_other["id"], "READY", timeout=180)
    wait_order(o_urg["id"], "READY", timeout=180)

    # 恢复失败：损坏一个新包，失败后残件/占用清理，其他就绪单不受影响
    reset()
    ok_order = create_order("VIB-2026-0002").json()
    wait_order(ok_order["id"], "READY")
    before = used()
    pid_bad = "VIB-2026-0001"
    requests.post(f"{BASE}/api/packages/{pid_bad}/corrupt", timeout=10).raise_for_status()
    bad_order = wait_order(create_order(pid_bad).json()["id"], "FAILED")
    check("失败调阅单带校验错误", "校验失败" in bad_order["error"])
    time.sleep(0.5)
    st = status()
    check("失败后残件与预留已清理", st["used_bytes"] == before,
          f"{before} -> {st['used_bytes']}")
    check("失败包无残留副本", all(c["package_id"] != pid_bad for c in st["copies"]))
    check("其余包照常可下载", download(ok_order["id"]) == pkg_sha("VIB-2026-0002"))
    requests.post(f"{BASE}/api/packages/{pid_bad}/corrupt", timeout=10)  # 恢复完好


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
    scenario_urgent_midflight()
    scenario_urgent_streak()
    scenario_pause_yield_and_failure()
    print()
    if failures:
        print(f"共 {len(failures)} 项未通过：{failures}")
        sys.exit(1)
    print("全部实测通过 ✅")


if __name__ == "__main__":
    main()

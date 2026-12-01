"""真实服务器冒烟：运行中插加急 / 撤加急 / 重排 / 下载，打印实际开工顺序。

用法：python scripts/smoke.py http://127.0.0.1:8011
"""
import io
import os
import sys
import time

import httpx
from PIL import Image

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8000"
c = httpx.Client(base_url=BASE, timeout=10)


def wait(predicate, desc, timeout=20):
    end = time.monotonic() + timeout
    last = None
    while time.monotonic() < end:
        last = c.get("/api/state").json()
        if predicate(last):
            return last
        time.sleep(0.05)
    raise AssertionError(f"等待超时：{desc}")


def submit(region, kind, priority):
    r = c.post("/api/jobs", json={"region_id": region, "kind": kind,
                                  "priority": priority})
    r.raise_for_status()
    return r.json()


def start_order(s, job_id):
    op = next(o for o in s["ops"] if o["job_id"] == job_id)
    return op["start_order"]


def wait_idle(timeout=20):
    return wait(lambda s: s["running_op_id"] is None, "工作器空闲", timeout)


def reset_clean():
    wait_idle()
    r = c.post("/api/reset")
    r.raise_for_status()


def sample_bytes(sid):
    r = c.get(f"/api/shards/{sid}/sample")
    r.raise_for_status()
    return r.content


def upload(sid, data):
    return c.put(f"/api/shards/{sid}", content=data,
                 headers={"Content-Type": "image/jpeg"})


def shard(s, sid):
    return next(x for x in s["shards"] if x["id"] == sid)


def main():
    reset_clean()
    # 分片模式：先把上、下半幅样片都传上去，原有调度场景才能跑通
    for sid in ("top", "bottom"):
        r = upload(sid, sample_bytes(sid))
        r.raise_for_status()
    print("== 0) 已上传上、下半幅，分片齐备 ==")

    print("== 1) 连开两张普通单（r1 预览、r2 缩略） ==")
    j1 = submit("r1", "preview", "normal")
    j2 = submit("r2", "thumbnail", "normal")

    # 等第一道工序开工，证明“运行时仍可接单”
    wait(lambda s: s["running_op_id"] is not None, "首道工序开工")
    print("   工序运行中，插入 r3 加急缩略图单")
    ju = submit("r3", "thumbnail", "urgent")

    s = wait(lambda s: s["running_op_id"] is None and not any(
        o["status"] in ("pending", "ready") for o in s["ops"]), "全部完工")

    print("\n== 实际开工顺序 ==")
    for o in sorted(s["ops"], key=lambda x: x["start_order"] or 999):
        tag = "加急" if o["urgent"] else "普通"
        print(f"  #{o['start_order']}: {o['id']} [{tag}] "
              f"{o['region_id']}/{o['kind']} -> {o['status']}")

    assert start_order(s, ju["id"]) < start_order(s, j2["id"]), "加急未插队"
    print("\n✅ 加急单出图序号", start_order(s, ju["id"]),
          "早于 r2 普通单", start_order(s, j2["id"]))

    print("\n== 2) 新一轮：加急单运行中撤回 ==")
    reset_clean()
    for sid in ("top", "bottom"):
        upload(sid, sample_bytes(sid)).raise_for_status()
    ju2 = submit("r4", "preview", "urgent")
    jn = submit("r2", "preview", "normal")
    wait(lambda s: any(o["status"] == "running"
                       for o in s["ops"] if o["region_id"] == "r4"),
         "r4 加急链开工")
    r = c.post(f"/api/jobs/{ju2['id']}/cancel")
    assert r.status_code == 200, r.text
    print("   已撤回", ju2["id"])

    s = wait(lambda s: next(j for j in s["jobs"]
                            if j["id"] == jn["id"])["status"] == "done",
             "普通单交图")
    r4 = [o for o in s["ops"] if o["region_id"] == "r4"]
    print("   r4 加急链终态:",
          {o["kind"]: o["status"] for o in r4})
    assert all(o["status"] in ("skipped", "done") for o in r4)
    assert any(o["status"] == "skipped" for o in r4), "未开工工序应跳过"
    assert c.get(f"/api/download/{ju2['id']}").status_code == 409
    print("   ✅ 撤单不可下载；已开工工序照常完工，未开工的跳过")

    print("\n== 3) 下载普通单成图并校验 ==")
    r = c.get(f"/api/download/{jn['id']}")
    r.raise_for_status()
    im = Image.open(io.BytesIO(r.content))
    print(f"   ✅ {jn['id']} 成图 {im.format} {im.size}，"
          f"{len(r.content)} 字节")
    assert im.format == "JPEG" and max(im.size) <= 960

    print("\n== 4) 同区域共享：r1 两单只做一次裁切/校色 ==")
    reset_clean()
    for sid in ("top", "bottom"):
        upload(sid, sample_bytes(sid)).raise_for_status()
    a = submit("r1", "thumbnail", "normal")
    b = submit("r1", "preview", "normal")
    s = wait(lambda s: all(j["status"] == "done"
                           for j in s["jobs"]), "r1 两单交图")
    r1 = [o for o in s["ops"] if o["region_id"] == "r1"]
    counts = {k: sum(o["kind"] == k for o in r1)
              for k in ("crop", "color", "deliver")}
    print("   工序计数:", counts)
    assert counts == {"crop": 1, "color": 1, "deliver": 2}
    print("   ✅ 裁切/校色各一次，出图两次")

    print("\n== 5) 分片场景：缺一片时该区域不派工，补齐后自动跑通 ==")
    reset_clean()
    for sid in ("top", "bottom"):
        upload(sid, sample_bytes(sid)).raise_for_status()
    # 撤掉下半幅：r4（只需上半幅）可派，r3（只需下半幅）必须等
    c.delete("/api/shards/bottom").raise_for_status()
    j_go = submit("r4", "preview", "normal")
    j_wait = submit("r3", "thumbnail", "normal")
    time.sleep(0.6)
    s = c.get("/api/state").json()
    wait_crop = next(o for o in s["ops"]
                     if o["region_id"] == "r3" and o["kind"] == "crop")
    print("   r3 裁切状态（缺下半幅）:", wait_crop["status"],
          "-", wait_crop["message"])
    assert wait_crop["status"] == "pending"
    assert shard(s, "bottom")["received"] is False
    # r4 分片已齐，照常交图
    s = wait(lambda s: next(j for j in s["jobs"]
                            if j["id"] == j_go["id"])["status"] == "done",
             "r4 齐片交图")
    print("   ✅ r4 仅凭上半幅完成交图；r3 仍在等下半幅")

    # 补齐下半幅：r3 无需重新下单即自动派工
    upload("bottom", sample_bytes("bottom")).raise_for_status()
    s = wait(lambda s: next(j for j in s["jobs"]
                            if j["id"] == j_wait["id"])["status"] == "done",
             "r3 补片后交图")
    dl = c.get(f"/api/download/{j_wait['id']}")
    assert dl.status_code == 200
    print("   ✅ 下半幅补齐后 r3 自动派工并交图",
          Image.open(io.BytesIO(dl.content)).size)

    print("\n== 6) 分片场景：换片碰上开工——开工后即使撤单也不能换 ==")
    reset_clean()
    upload("top", sample_bytes("top")).raise_for_status()
    jx = submit("r4", "thumbnail", "normal")
    # 等裁切真正开工（锁片）
    wait(lambda s: s["running_op_id"] is not None, "裁切开工锁片")
    s = c.get("/api/state").json()
    top = shard(s, "top")
    print("   上半幅锁定状态:", top["locked"], "锁定工序:",
          top["locked_by_op"])
    assert top["locked"] is True

    c.post(f"/api/jobs/{jx['id']}/cancel")
    r = upload("top", sample_bytes("top"))
    print("   撤单后换片返回:", r.status_code, r.json().get("detail"))
    assert r.status_code == 409
    # 已收的图保留；未锁定的下半幅不受影响
    assert c.get("/api/shards/top/content").status_code == 200
    assert upload("bottom", sample_bytes("bottom")).status_code == 200
    print("   ✅ 开工锁片后换片 409（撤单也不行），已收分片保留")

    print("\n全部冒烟断言通过 🎉")


if __name__ == "__main__":
    main()

"""分片模式端到端：缺一片不派工、补齐后派工、开工后换片 409、跨接缝成图。"""
import io
import time

from PIL import Image


def _wait(predicate, desc, timeout=15):
    end = time.monotonic() + timeout
    last = None
    while time.monotonic() < end:
        last = predicate()
        if last:
            return last
        time.sleep(0.05)
    raise AssertionError(f"等待超时：{desc}")


def _state(client):
    return client.get("/api/state").json()


def _reset_clean(client):
    """等工作器空闲后再重置，避免 reset 撞上运行中工序返回 409。"""
    end = time.monotonic() + 15
    while time.monotonic() < end:
        if _state(client)["running_op_id"] is None:
            break
        time.sleep(0.03)
    r = client.post("/api/reset")
    assert r.status_code == 200, r.text


def _upload(client, sid, data):
    return client.put(f"/api/shards/{sid}", content=data,
                      headers={"Content-Type": "image/jpeg"})


def test_missing_shard_blocks_dispatch_then_runs_after_upload(
        client, shard_bytes):
    # client fixture 已传齐两片；撤掉上半幅制造缺片（锁定前可撤）
    r = client.delete("/api/shards/top")
    assert r.status_code == 200 and r.json()["received"] is False

    # r4 只需要上半幅：接单后缺片，无任何可派工序
    j = client.post("/api/jobs", json={
        "region_id": "r4", "kind": "thumbnail", "priority": "normal"})
    assert j.status_code == 201
    time.sleep(0.4)
    s = _state(client)
    crop = next(o for o in s["ops"] if o["kind"] == "crop")
    assert crop["status"] == "pending"
    assert "等待半幅" in crop["message"]
    assert s["running_op_id"] is None

    # 传齐上半幅后自动派工并交图（无需重新下单）
    r = _upload(client, "top", shard_bytes("top"))
    assert r.status_code == 200 and r.json()["received"] is True
    _wait(lambda: next(jj for jj in _state(client)["jobs"]
                       if jj["id"] == j.json()["id"])["status"] == "done",
          "r4 交图")
    s = _state(client)
    job = next(jj for jj in s["jobs"] if jj["id"] == j.json()["id"])
    assert job["status"] == "done"
    dl = client.get(f"/api/download/{job['id']}")
    assert dl.status_code == 200
    im = Image.open(io.BytesIO(dl.content))
    assert im.format == "JPEG" and max(im.size) <= 320
    # 上半幅已被开工锁定
    assert next(sh for sh in s["shards"] if sh["id"] == "top")["locked"]


def test_cross_seam_region_needs_both_shards_and_produces_image(
        client, shard_bytes):
    # 撤掉下半幅：r2 跨接缝，两片都要，缺一片即等待
    assert client.delete("/api/shards/bottom").status_code == 200

    j = client.post("/api/jobs", json={
        "region_id": "r2", "kind": "preview", "priority": "normal"})
    time.sleep(0.4)
    s = _state(client)
    crop = next(o for o in s["ops"] if o["kind"] == "crop")
    assert crop["status"] == "pending"          # 还缺下半幅
    region = next(r for r in s["regions"] if r["id"] == "r2")
    assert region["missing_shards"] == ["bottom"]

    _upload(client, "bottom", shard_bytes("bottom"))
    _wait(lambda: next(jj for jj in _state(client)["jobs"]
                       if jj["id"] == j.json()["id"])["status"] == "done",
          "r2 跨接缝交图")
    dl = client.get(f"/api/download/{j.json()['id']}")
    assert dl.status_code == 200
    im = Image.open(io.BytesIO(dl.content))
    assert max(im.size) <= 960


def test_replacement_after_crop_start_conflicts_even_if_cancelled(
        client, shard_bytes):
    j = client.post("/api/jobs", json={
        "region_id": "r4", "kind": "thumbnail", "priority": "normal"})

    # 等到裁切开工（锁片）
    _wait(lambda: _state(client)["running_op_id"] is not None, "裁切开工")
    s = _state(client)
    top = next(sh for sh in s["shards"] if sh["id"] == "top")
    assert top["locked"] is True

    # 立刻撤单：锁不解除
    cr = client.post(f"/api/jobs/{j.json()['id']}/cancel")
    assert cr.status_code == 200
    # 换片被 409 拒绝，已收的图仍在
    r = _upload(client, "top", shard_bytes("top"))
    assert r.status_code == 409
    assert "锁定" in r.json()["detail"]
    # 撤片同样被 409 拒绝
    rd = client.delete("/api/shards/top")
    assert rd.status_code == 409
    s = _state(client)
    assert next(sh for sh in s["shards"] if sh["id"] == "top")["received"]

    # 未锁定的下半幅仍可正常上传/撤片
    r2 = _upload(client, "bottom", shard_bytes("bottom"))
    assert r2.status_code == 200


def test_invalid_upload_keeps_existing_shard(client, shard_bytes):
    # client fixture 已传齐两片；直接对已收的下半幅做非法换片
    # 非 JPEG / 错误尺寸：400，且已收的图保留
    r = client.put("/api/shards/bottom", content=b"garbage",
                   headers={"Content-Type": "image/jpeg"})
    assert r.status_code == 400
    buf = io.BytesIO()
    Image.new("RGB", (12, 34)).save(buf, "JPEG")
    r2 = client.put("/api/shards/bottom", content=buf.getvalue(),
                    headers={"Content-Type": "image/jpeg"})
    assert r2.status_code == 400 and "尺寸" in r2.json()["detail"]

    s = _state(client)
    bottom = next(sh for sh in s["shards"] if sh["id"] == "bottom")
    assert bottom["received"] is True
    # 已收内容仍可预览下载
    assert client.get("/api/shards/bottom/content").status_code == 200


def test_other_region_keeps_dispatching_while_one_region_missing_shard(
        client, shard_bytes):
    """缺片的区域继续等，输入已齐的区域照常派工。"""
    # 撤掉下半幅（r3 必需）；上半幅保留（r4 够用）
    assert client.delete("/api/shards/bottom").status_code == 200

    j_wait = client.post("/api/jobs", json={
        "region_id": "r3", "kind": "thumbnail", "priority": "normal"})
    assert j_wait.status_code == 201               # r3 需下半幅，继续等
    j_go = client.post("/api/jobs", json={
        "region_id": "r4", "kind": "preview", "priority": "normal"})

    _wait(lambda: next(jj for jj in _state(client)["jobs"]
                       if jj["id"] == j_go.json()["id"])["status"] == "done",
          "r4 分片已齐照常交图")
    s = _state(client)
    waiting = next(jj for jj in s["jobs"]
                   if jj["id"] == j_wait.json()["id"])
    assert waiting["status"] == "queued"
    wait_crop = next(o for o in s["ops"]
                     if o["region_id"] == "r3" and o["kind"] == "crop")
    assert wait_crop["status"] == "pending"

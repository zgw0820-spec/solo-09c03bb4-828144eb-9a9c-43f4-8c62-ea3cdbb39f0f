"""分片模式单元测试：切分几何、缺片门控、锁片/换片、重置解锁。"""
import pytest

from app import config, imaging
from app.models import OpKind, OpStatus, Priority
from app.scheduler import Scheduler, StateStore
from app.shards import ShardService


@pytest.fixture()
def sch():
    state = StateStore()
    s = Scheduler(state)
    s.init_regions()
    return state, s


def _shard_bytes(sid):
    """直接用样片字节作为上传内容（尺寸必然正确）。"""
    with open(config.SHARD_SAMPLE_PATHS[sid], "rb") as f:
        return f.read()


def test_shard_geometry_splits_at_height_midpoint(sch):
    state, _ = sch
    geom = imaging.shard_geometry(config.BASE_WIDTH, config.BASE_HEIGHT)
    split = config.BASE_HEIGHT // 2
    assert geom["top"]["size"] == (config.BASE_WIDTH, split)
    assert geom["bottom"]["size"] == (
        config.BASE_WIDTH, config.BASE_HEIGHT - split)
    # 两片高度之和等于底图高度，接缝处不重不漏
    assert geom["top"]["size"][1] + geom["bottom"]["size"][1] == \
        config.BASE_HEIGHT
    assert state.shards["top"].y_offset == 0
    assert state.shards["bottom"].y_offset == split


def test_required_shards_by_region_box(sch):
    _, s = sch
    # r4 完全在上半幅，r3 完全在下半幅，r1/r2 跨接缝
    assert s.state.regions["r4"].required_shards == ["top"]
    assert s.state.regions["r3"].required_shards == ["bottom"]
    assert set(s.state.regions["r1"].required_shards) == {"top", "bottom"}
    assert set(s.state.regions["r2"].required_shards) == {"top", "bottom"}


def test_crop_waits_for_shards_and_dispatches_when_complete(sch):
    state, s = sch
    s.submit_job("r4", "thumbnail", Priority.NORMAL)   # 只需上半幅
    s.submit_job("r3", "thumbnail", Priority.NORMAL)   # 只需下半幅

    r4_crop = next(o for o in state.ops.values()
                   if o.region_id == "r4" and o.kind == OpKind.CROP)
    r3_crop = next(o for o in state.ops.values()
                   if o.region_id == "r3" and o.kind == OpKind.CROP)
    # 一片都没传：缺片，裁切不可派
    assert r4_crop.status == OpStatus.PENDING
    assert r3_crop.status == OpStatus.PENDING
    assert s.pick_next() is None

    svc = ShardService(state, s)
    svc.upload_shard("top", _shard_bytes("top"))
    # 只齐了上半幅：r4 可派，r3 仍缺下半幅
    s.refresh_readiness()
    assert r4_crop.status == OpStatus.READY
    assert r3_crop.status == OpStatus.PENDING
    nxt = s.pick_next()
    assert nxt is r4_crop
    # 开工即锁上半幅
    assert state.shards["top"].locked is True
    assert state.shards["top"].locked_by_op == r4_crop.id


def test_shard_locked_after_crop_start_blocks_replacement_even_after_cancel(sch):
    state, s = sch
    job = s.submit_job("r4", "thumbnail", Priority.NORMAL)
    svc = ShardService(state, s)
    svc.upload_shard("top", _shard_bytes("top"))
    crop = next(o for o in state.ops.values() if o.kind == OpKind.CROP)
    assert s.pick_next() is crop                     # 裁切开工 -> 锁片
    assert state.shards["top"].locked is True

    # 开工后换片：即使撤单也拒绝
    s.cancel_job(job.id)
    assert state.shards["top"].locked is True
    with pytest.raises(PermissionError):
        svc.upload_shard("top", _shard_bytes("top"))


def test_replacement_allowed_before_first_crop_and_preserves_on_failure(sch):
    state, s = sch
    svc = ShardService(state, s)
    # 未开工前可以反复换片
    svc.upload_shard("bottom", _shard_bytes("bottom"))
    first_mtime = state.shards["bottom"].received_mono
    svc.upload_shard("bottom", _shard_bytes("bottom"))
    assert state.shards["bottom"].received is True
    assert state.shards["bottom"].locked is False

    # 验图失败：已收的图保留，状态不回退
    bad = b"not-a-jpeg"
    with pytest.raises(Exception):
        svc.upload_shard("bottom", bad)
    assert state.shards["bottom"].received is True
    import os
    assert os.path.exists(config.SHARD_UPLOAD_PATHS["bottom"])

    # 尺寸错误同样拒绝
    from PIL import Image
    import io
    buf = io.BytesIO()
    Image.new("RGB", (10, 10)).save(buf, "JPEG")
    with pytest.raises(ValueError):
        svc.upload_shard("bottom", buf.getvalue())
    assert state.shards["bottom"].received is True


def test_reset_unlocks_shards_but_keeps_received(sch):
    state, s = sch
    svc = ShardService(state, s)
    svc.upload_shard("top", _shard_bytes("top"))
    s.submit_job("r4", "thumbnail", Priority.NORMAL)
    crop = next(o for o in state.ops.values() if o.kind == OpKind.CROP)
    s.pick_next()                                   # 锁片
    assert state.shards["top"].locked is True
    s.mark_done(crop, "/tmp/fake.jpg")

    s.reset()
    assert state.shards["top"].locked is False
    assert state.shards["top"].locked_by_op is None
    assert state.shards["top"].received is True      # 已收的图保留
    # 解锁后可以换片
    svc.upload_shard("top", _shard_bytes("top"))
    assert state.shards["top"].received is True

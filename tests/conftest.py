"""测试环境：小底图、短工序耗时，数据目录放到临时位置。

必须在 import app 之前设置环境变量（app.config 在导入时读取）。
"""
import os
import tempfile

_tmp = tempfile.mkdtemp(prefix="aerial-test-")
os.environ["DATA_DIR"] = _tmp
os.environ["OP_DELAY"] = "0.12"
os.environ["POLL_INTERVAL"] = "0.05"
os.environ["BASE_WIDTH"] = "800"
os.environ["BASE_HEIGHT"] = "500"

import pytest
from fastapi.testclient import TestClient

from app import config
from app.main import app
import time


def _wait_idle(c, timeout=15):
    """等工作器进入空闲（没有运行中的工序）。"""
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if c.get("/api/state").json()["running_op_id"] is None:
            return
        time.sleep(0.03)
    raise AssertionError("工作器未在超时内空闲")


def _reset_and_upload(c):
    """干净起点：等空闲 -> 重置（解锁、清工单）-> 传齐两片。"""
    _wait_idle(c)
    r = c.post("/api/reset")
    assert r.status_code == 200, r.text
    for sid in ("top", "bottom"):
        with open(config.SHARD_SAMPLE_PATHS[sid], "rb") as f:
            up = c.put(f"/api/shards/{sid}", content=f.read(),
                       headers={"Content-Type": "image/jpeg"})
        assert up.status_code == 200, up.text


@pytest.fixture(scope="session", autouse=True)
def _bootstrap_samples():
    """会话级启动一次 app：生成底图与上/下半幅样片供上传测试使用。"""
    with TestClient(app):
        yield


@pytest.fixture()
def client():
    with TestClient(app) as c:
        # 每个用例从干净调度状态开始（先等上一用例的工作器跑完）
        _reset_and_upload(c)
        yield c


@pytest.fixture()
def shard_bytes():
    def _load(sid):
        with open(config.SHARD_SAMPLE_PATHS[sid], "rb") as f:
            return f.read()
    return _load

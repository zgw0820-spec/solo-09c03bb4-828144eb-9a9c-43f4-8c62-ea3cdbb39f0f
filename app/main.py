"""FastAPI 出图调度页入口（含分片上传 API）。"""
from __future__ import annotations

import os
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from . import config, imaging
from .models import Priority
from .scheduler import Scheduler, StateStore
from .shards import ShardService
from .worker import Worker

state = StateStore()
scheduler = Scheduler(state)
shard_service = ShardService(state, scheduler)
worker: Worker | None = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    os.makedirs(config.DATA_DIR, exist_ok=True)
    os.makedirs(config.OUTPUT_DIR, exist_ok=True)
    os.makedirs(config.SHARD_DIR, exist_ok=True)
    imaging.ensure_base_image()
    # 按内置底图切出上、下半幅样片，供网页下载后再上传演示
    imaging.split_base_image()
    scheduler.init_regions()
    global worker
    worker = Worker(scheduler, state)
    worker.start()
    yield
    worker.stop()
    worker.join(timeout=5)


app = FastAPI(title="航片出图调度（分片模式）", lifespan=lifespan)

STATIC_DIR = os.path.join(os.path.dirname(__file__), "static")


class JobIn(BaseModel):
    region_id: str
    kind: str = Field(pattern="^(thumbnail|preview)$")
    priority: Priority = Priority.NORMAL


@app.get("/api/state")
def get_state():
    return scheduler.snapshot()


@app.post("/api/jobs", status_code=201)
def create_job(body: JobIn):
    try:
        job = scheduler.submit_job(body.region_id, body.kind, body.priority)
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return job.to_dict()


@app.post("/api/jobs/{job_id}/cancel")
def cancel_job(job_id: str):
    try:
        job = scheduler.cancel_job(job_id)
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    return job.to_dict()


@app.post("/api/reset")
def reset_state():
    try:
        scheduler.reset()
    except AssertionError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    return {"ok": True}


@app.get("/api/base-image")
def base_image():
    return FileResponse(config.BASE_IMAGE_PATH, media_type="image/jpeg")


# ================= 分片模式 API ===========================================
@app.get("/api/shards")
def list_shards():
    snap = scheduler.snapshot()
    return {"shards": snap["shards"], "base": snap["base"]}


@app.put("/api/shards/{sid}", status_code=200)
async def upload_shard(sid: str, request: Request):
    """网页上传上/下半幅 JPEG（原始字节，Content-Type: image/jpeg）。

    验图失败返回 400、开工锁定后换片返回 409，均保留已收的图。
    """
    if sid not in imaging.SHARD_IDS:
        raise HTTPException(404, f"未知分片 {sid}")
    data = await request.body()
    try:
        result = shard_service.upload_shard(sid, data)
    except KeyError as exc:
        raise HTTPException(404, str(exc)) from exc
    except PermissionError as exc:
        raise HTTPException(409, str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(400, str(exc)) from exc
    return result


@app.delete("/api/shards/{sid}", status_code=200)
def delete_shard(sid: str):
    """撤掉尚未锁定的半幅（构造缺片场景/运维用）；锁定片返回 409。"""
    if sid not in imaging.SHARD_IDS:
        raise HTTPException(404, f"未知分片 {sid}")
    try:
        result = shard_service.delete_shard(sid)
    except KeyError as exc:
        raise HTTPException(404, str(exc)) from exc
    except PermissionError as exc:
        raise HTTPException(409, str(exc)) from exc
    return result


@app.get("/api/shards/{sid}/content")
def shard_content(sid: str):
    """已上传分片的当前内容（网页缩略预览用）。"""
    if sid not in imaging.SHARD_IDS:
        raise HTTPException(404, f"未知分片 {sid}")
    with state.lock:
        received = state.shards[sid].received
    if not received:
        raise HTTPException(409, f"{imaging.SHARD_NAMES[sid]}尚未上传")
    path = config.SHARD_UPLOAD_PATHS[sid]
    if not os.path.exists(path):
        raise HTTPException(410, "分片文件已丢失")
    return FileResponse(path, media_type="image/jpeg")


@app.get("/api/shards/{sid}/sample")
def shard_sample(sid: str):
    """启动时按内置底图自动切出的半幅样片，下载后可直接再上传。"""
    if sid not in imaging.SHARD_IDS:
        raise HTTPException(404, f"未知分片 {sid}")
    path = config.SHARD_SAMPLE_PATHS[sid]
    if not os.path.exists(path):
        raise HTTPException(410, "样片不存在")
    return FileResponse(
        path, media_type="image/jpeg",
        headers={"Content-Disposition":
                 f'attachment; filename="sample_{sid}.jpg"'})


@app.get("/api/download/{job_id}")
def download(job_id: str):
    with state.lock:
        job = state.jobs.get(job_id)
        if job is None:
            raise HTTPException(404, "工单不存在")
        if job.status.value != "done" or not job.output_path:
            raise HTTPException(409, "工单尚未交图（撤回的工单不交图）")
        path = job.output_path
        kind = "thumb" if job.kind == "thumbnail" else "preview"
        filename = f"{job.id}_{kind}.jpg"
    if not os.path.exists(path):
        raise HTTPException(410, "成图文件已丢失")
    return FileResponse(
        path, media_type="image/jpeg",
        headers={"Content-Disposition": f'attachment; filename="{filename}"'})


# 静态前端（挂载在最后，避免覆盖 /api）
app.mount("/", StaticFiles(directory=STATIC_DIR, html=True), name="static")

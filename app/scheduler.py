"""调度核心：工序依赖、就绪判定、加急传播、撤单重排。

线程模型：所有状态变更都在 ``StateStore.lock`` 内完成；工作器线程通过
``pick_next`` 拿到工序后在锁外用 Pillow 加工，完成后再回锁内提交。
"""
from __future__ import annotations

import threading
import time
from collections import deque
from dataclasses import dataclass, field

from .models import (
    ACTIVE_JOB_STATUSES, FINAL_JOB_STATUSES, Job, JobStatus, Op, OpKind,
    OpStatus, Priority, Region, ShardState, next_id,
)
from . import config, imaging


# 内置区域（归一化坐标 x0,y0,x1,y1）
DEFAULT_REGIONS = [
    ("r1", "东区地块 A", (0.05, 0.08, 0.46, 0.52)),
    ("r2", "河道沿岸 B", (0.50, 0.42, 0.95, 0.88)),
    ("r3", "村落居民点 C", (0.18, 0.55, 0.48, 0.92)),
    ("r4", "西区农田 D", (0.55, 0.06, 0.92, 0.38)),
]


@dataclass
class Event:
    seq: int
    ts_mono: float
    level: str          # info / urgent / cancel / done / skip
    message: str

    def to_dict(self) -> dict:
        return {"seq": self.seq, "ts": self.ts_mono,
                "level": self.level, "message": self.message}


@dataclass
class StateStore:
    lock: threading.RLock = field(default_factory=threading.RLock)
    wake: threading.Event = field(default_factory=threading.Event)
    regions: dict[str, Region] = field(default_factory=dict)
    ops: dict[str, Op] = field(default_factory=dict)
    jobs: dict[str, Job] = field(default_factory=dict)
    # 分片模式：上、下半幅的接收/锁定状态（sid -> ShardState）
    shards: dict[str, ShardState] = field(default_factory=dict)
    events: deque[Event] = field(default_factory=lambda: deque(maxlen=300))
    event_seq: int = 0
    start_counter: int = 0
    running_op_id: str | None = None
    reset_count: int = 0

    # ---- 事件 -----------------------------------------------------------
    def log(self, message: str, level: str = "info") -> None:
        self.event_seq += 1
        self.events.append(
            Event(self.event_seq, time.monotonic(), level, message))

    def notify(self) -> None:
        """唤醒工作器（接单/撤单/完成后调用）。"""
        self.wake.set()


class Scheduler:
    def __init__(self, state: StateStore):
        self.state = state

    # ================= 初始化 / 重置 ====================================
    def init_regions(self) -> None:
        with self.state.lock:
            if self.state.regions:
                return
            geom = imaging.shard_geometry(
                config.BASE_WIDTH, config.BASE_HEIGHT)
            for sid in imaging.SHARD_IDS:
                g = geom[sid]
                self.state.shards[sid] = ShardState(
                    id=sid, name=imaging.SHARD_NAMES[sid],
                    width=g["size"][0], height=g["size"][1],
                    y_offset=g["y_offset"])
            for rid, name, box in DEFAULT_REGIONS:
                region = Region(
                    rid, name, box,
                    required_shards=imaging.required_shards(
                        box, config.BASE_HEIGHT))
                self.state.regions[rid] = region
            self.state.log(
                "底图与 4 个作业区域已就绪；分片模式：底图沿高度中点切成"
                "上、下半幅，网页分片上传，缺片区域不派工")

    def reset(self) -> None:
        """测试用：清空工单与工序（仅在工作器空闲时允许）。

        已上传的半幅文件保留在卷中，但锁定状态全部解除、可重新换片。
        """
        with self.state.lock:
            assert self.state.running_op_id is None, "有工序在运行，不能重置"
            self.state.ops.clear()
            self.state.jobs.clear()
            self.state.events.clear()
            self.state.event_seq = 0
            self.state.start_counter = 0
            self.state.running_op_id = None
            for r in self.state.regions.values():
                r.crop_op_id = None
                r.color_op_id = None
            for shard in self.state.shards.values():
                shard.locked = False
                shard.locked_mono = None
                shard.locked_by_op = None
                shard.message = ""
            self.state.reset_count += 1
            self.state.log("调度状态已重置（半幅分片保留，锁定已解除，可换片）")
            self.state.notify()

    # ================= 依赖图 / 加急传播 ================================
    def _active_jobs(self) -> list[Job]:
        return [j for j in self.state.jobs.values()
                if j.status in ACTIVE_JOB_STATUSES]

    def _urgent_roots(self) -> set[str]:
        """所有未撤回加急单的 deliver 工序，是加急传播的源头。"""
        roots: set[str] = set()
        for job in self._active_jobs():
            if job.priority == Priority.URGENT and job.deliver_op_id:
                roots.add(job.deliver_op_id)
        return roots

    def recompute_urgency(self) -> None:
        """只要有未撤回加急单（直接或间接）依赖某工序，它就按加急排。

        从加急 deliver 出发，沿依赖边（op.deps）正向追溯所有上游工序，
        被访问到的工序（含源头自身）全部标记为加急。
        """
        urgent_ids: set[str] = set()
        queue = deque(self._urgent_roots())
        while queue:
            oid = queue.popleft()
            if oid in urgent_ids or oid not in self.state.ops:
                continue
            urgent_ids.add(oid)
            for dep in self.state.ops[oid].deps:
                if dep not in urgent_ids:
                    queue.append(dep)
        for oid, op in self.state.ops.items():
            # 已开工/完工工序保留派工时的加急标记（历史事实）；
            # 未开工（含已跳过）工序随当前工单情况动态重算，撤单后加急即解除。
            if op.status in (OpStatus.PENDING, OpStatus.READY, OpStatus.SKIPPED):
                op.urgent = oid in urgent_ids

    # ================= 就绪判定 =========================================
    def _shard_gate(self, op: Op) -> tuple[bool, list[str]]:
        """分片门控：裁切工序要求区域所需的半幅全部验图落盘。"""
        if op.kind != OpKind.CROP:
            return True, []
        region = self.state.regions.get(op.region_id)
        if region is None:
            return True, []
        missing = [sid for sid in region.required_shards
                   if not self.state.shards[sid].received]
        return not missing, missing

    def refresh_readiness(self) -> None:
        """前置产物齐全（依赖工序全部 DONE）且分片收齐才算就绪；记录就绪时刻。

        ready_mono 只在首次就绪时写入，保证同级 FIFO 按“就绪先后”。
        分片被撤/换导致条件不再满足时，未开工的 READY 裁切退回 PENDING。
        """
        now = time.monotonic()
        for op in self.state.ops.values():
            if op.status not in (OpStatus.PENDING, OpStatus.READY):
                continue
            deps_done = all(
                d in self.state.ops
                and self.state.ops[d].status == OpStatus.DONE
                for d in op.deps)
            shards_ok, missing = self._shard_gate(op)
            if deps_done and shards_ok:
                if op.status == OpStatus.PENDING:
                    op.status = OpStatus.READY
                    if op.ready_mono is None:
                        op.ready_mono = now
                if op.message.startswith("等待半幅"):
                    op.message = ""
            else:
                # 条件不满足（典型：撤片）：未开工的 READY 退回 PENDING
                if op.status == OpStatus.READY:
                    op.status = OpStatus.PENDING
                    op.ready_mono = None
                if not shards_ok and op.kind == OpKind.CROP:
                    names = "、".join(
                        self.state.shards[sid].name for sid in missing)
                    op.message = f"等待半幅：{names}"

    def _reap_orphans(self) -> None:
        """撤单后重排：无人需要且未开工的工序标记 SKIPPED。

        - deliver：所属工单已撤回/完成即无人需要；
        - 区域共享工序（crop/color）：该区域没有任何活跃工单需要即跳过。
        已开工（RUNNING）或已完成的工序不受影响，照常做完/保留。
        """
        active_by_region: dict[str, int] = {}
        for job in self._active_jobs():
            active_by_region[job.region_id] = \
                active_by_region.get(job.region_id, 0) + 1

        for op in list(self.state.ops.values()):
            if op.status not in (OpStatus.PENDING, OpStatus.READY):
                continue
            if op.kind == OpKind.DELIVER:
                job = self.state.jobs.get(op.job_id or "")
                if not job or job.status not in ACTIVE_JOB_STATUSES:
                    op.status = OpStatus.SKIPPED
                    op.message = "工单已撤回，无需出图"
                    self.state.log(f"工序 {op.id} 跳过（{op.message}）",
                                   level="skip")
            else:
                if active_by_region.get(op.region_id, 0) == 0:
                    op.status = OpStatus.SKIPPED
                    op.message = f"区域 {op.region_id} 已无有效工单"
                    self.state.log(
                        f"工序 {op.id}（{op.kind.value}）跳过：{op.message}",
                        level="skip")

    # ================= 接单 =============================================
    def _ensure_region_chain(self, region: Region) -> tuple[str, str]:
        """确保区域的 crop -> color 两道共享工序存在；已跳过则按新单重建。

        同一区域的所有工单共用这两道工序，各只做一次。
        """
        crop = (self.state.ops.get(region.crop_op_id)
                if region.crop_op_id else None)
        if crop is None or crop.status == OpStatus.SKIPPED:
            crop = Op(
                id=next_id("op"), kind=OpKind.CROP, region_id=region.id,
                job_id=None,
            )
            self.state.ops[crop.id] = crop
            region.crop_op_id = crop.id
            self.state.log(f"区域 {region.id} 创建裁切工序 {crop.id}")

        color = (self.state.ops.get(region.color_op_id)
                 if region.color_op_id else None)
        # crop 被重建后，color 若依赖旧 crop（已跳过）也要重建
        stale = (color is not None and color.status == OpStatus.SKIPPED)
        wrong_dep = (color is not None and crop.id not in color.deps)
        if color is None or stale or wrong_dep:
            color = Op(
                id=next_id("op"), kind=OpKind.COLOR, region_id=region.id,
                job_id=None, deps=[crop.id],
            )
            self.state.ops[color.id] = color
            region.color_op_id = color.id
            self.state.log(f"区域 {region.id} 创建校色工序 {color.id}")
        return crop.id, color.id

    def submit_job(self, region_id: str, kind: str,
                   priority: Priority) -> Job:
        kind = kind.strip().lower()
        if kind not in ("thumbnail", "preview"):
            raise ValueError("kind 必须是 thumbnail 或 preview")
        if not isinstance(priority, Priority):
            priority = Priority(priority)
        with self.state.lock:
            region = self.state.regions.get(region_id)
            if region is None:
                raise KeyError(f"未知区域 {region_id}")

            crop_id, color_id = self._ensure_region_chain(region)
            job = Job(id=next_id("job"), region_id=region_id, kind=kind,
                      priority=priority)
            deliver = Op(
                id=next_id("op"), kind=OpKind.DELIVER, region_id=region_id,
                job_id=job.id, deps=[color_id],
            )
            job.deliver_op_id = deliver.id
            self.state.jobs[job.id] = job
            self.state.ops[deliver.id] = deliver

            self.recompute_urgency()
            self.refresh_readiness()
            tag = "加急" if priority == Priority.URGENT else "普通"
            self.state.log(
                f"接单 {job.id}（{tag}，{region.name}，"
                f"{'缩略图' if kind == 'thumbnail' else '预览图'}）"
                f"，出图工序 {deliver.id}",
                level="urgent" if priority == Priority.URGENT else "info")
            self.state.notify()
            return job

    # ================= 撤单 =============================================
    def cancel_job(self, job_id: str) -> Job:
        with self.state.lock:
            job = self.state.jobs.get(job_id)
            if job is None:
                raise KeyError(f"未知工单 {job_id}")
            if job.status in FINAL_JOB_STATUSES:
                raise ValueError(f"工单 {job_id} 已终态（{job.status.value}），不能撤回")
            job.status = JobStatus.CANCELLED
            job.output_path = None
            self.state.log(f"撤单 {job_id}，按剩余工单重新排产",
                           level="cancel")
            # 撤单后重排：加急标志、就绪、孤儿工序全部重算
            self._reap_orphans()
            self.recompute_urgency()
            self.refresh_readiness()
            self.state.notify()
            return job

    # ================= 派工 =============================================
    def pick_next(self) -> Op | None:
        """单个工作器取下一步并原子认领：只派 READY 工序。

        排序键：1) 加急优先；2) 同级按就绪先后（ready_mono FIFO）。
        READY→RUNNING 的翻转在同一把锁内完成，关闭“选中后、开工前被
        撤单跳过”的竞态：撤单只能跳过仍处于 PENDING/READY 的工序。
        """
        with self.state.lock:
            if self.state.running_op_id is not None:
                return None  # 单工作器，同时只跑一道
            self.recompute_urgency()
            self.refresh_readiness()
            candidates = [op for op in self.state.ops.values()
                          if op.status == OpStatus.READY]
            if not candidates:
                return None
            candidates.sort(key=lambda op: (
                0 if op.urgent else 1,
                op.ready_mono if op.ready_mono is not None else float("inf"),
                op.created_mono,
                op.id,
            ))
            op = candidates[0]
            self.state.start_counter += 1
            op.status = OpStatus.RUNNING
            op.started_mono = time.monotonic()
            op.start_order = self.state.start_counter
            self.state.running_op_id = op.id
            # 分片模式：裁切开工即锁定它使用的每一片；开工后即使撤单也不能换片
            if op.kind == OpKind.CROP:
                region = self.state.regions[op.region_id]
                now_locked = []
                for sid in region.required_shards:
                    shard = self.state.shards[sid]
                    if not shard.locked:
                        shard.locked = True
                        shard.locked_mono = op.started_mono
                        shard.locked_by_op = op.id
                        now_locked.append(shard.name)
                if now_locked:
                    self.state.log(
                        f"裁切 {op.id} 开工，锁定半幅：{'、'.join(now_locked)}"
                        f"（开工后不可换片，撤单也不行）")
            if op.kind == OpKind.DELIVER:
                job = self.state.jobs.get(op.job_id or "")
                if job and job.status == JobStatus.QUEUED:
                    job.status = JobStatus.RUNNING
            tag = "【加急】" if op.urgent else ""
            self.state.log(f"开工 #{op.start_order} {tag}{self._op_label(op)}",
                           level="urgent" if op.urgent else "info")
            return op

    def mark_done(self, op: Op, output_path: str | None) -> None:
        with self.state.lock:
            op.status = OpStatus.DONE
            op.finished_mono = time.monotonic()
            op.output_path = output_path
            self.state.running_op_id = None
            label = self._op_label(op)
            self.state.log(f"完工 {label}")

            if op.kind == OpKind.DELIVER:
                job = self.state.jobs.get(op.job_id or "")
                if job:
                    if job.status == JobStatus.CANCELLED:
                        # 运行期间被撤回：工序照常做完，但不交图
                        self.state.log(
                            f"工单 {job.id} 已撤回，产物不交付",
                            level="cancel")
                    else:
                        job.status = JobStatus.DONE
                        job.output_path = output_path
                        self.state.log(
                            f"工单 {job.id} 交图，可下载成图", level="done")

            # 新产物可能让下游就绪
            self.recompute_urgency()
            self.refresh_readiness()
            self.state.notify()

    def mark_failed(self, op: Op, err: Exception) -> None:
        with self.state.lock:
            op.status = OpStatus.FAILED
            op.message = repr(err)
            op.finished_mono = time.monotonic()
            self.state.running_op_id = None
            self.state.log(f"工序 {op.id} 失败：{err!r}", level="skip")
            self.state.notify()

    def _op_label(self, op: Op) -> str:
        region = self.state.regions.get(op.region_id)
        rname = region.name if region else op.region_id
        if op.kind == OpKind.DELIVER:
            job = self.state.jobs.get(op.job_id or "")
            kname = "缩略图" if (job and job.kind == "thumbnail") else "预览图"
            return f"{op.id}（{rname} 出图/{kname}）"
        kind_name = {OpKind.CROP: "裁切", OpKind.COLOR: "校色"}[op.kind]
        return f"{op.id}（{rname} {kind_name}）"

    # ================= 快照 =============================================
    def snapshot(self) -> dict:
        with self.state.lock:
            self.recompute_urgency()
            self.refresh_readiness()
            running_order = None
            if self.state.running_op_id:
                running_order = self.state.ops[
                    self.state.running_op_id].start_order
            regions = []
            for r in self.state.regions.values():
                d = r.to_dict()
                d["missing_shards"] = [
                    sid for sid in r.required_shards
                    if not self.state.shards[sid].received]
                regions.append(d)
            return {
                "regions": regions,
                "shards": [self.state.shards[sid].to_dict()
                           for sid in imaging.SHARD_IDS],
                "base": {"width": config.BASE_WIDTH,
                         "height": config.BASE_HEIGHT,
                         "seam_y": config.BASE_HEIGHT // 2},
                "jobs": [j.to_dict() for j in self.state.jobs.values()],
                "ops": sorted(
                    (op.to_dict() for op in self.state.ops.values()),
                    key=lambda d: (d["start_order"] or 10 ** 9,
                                   d["ready_at"] or float("inf"),
                                   d["id"])),
                "events": [e.to_dict() for e in self.state.events],
                "running_op_id": self.state.running_op_id,
                "running_start_order": running_order,
                "next_start_order": self.state.start_counter + 1,
            }

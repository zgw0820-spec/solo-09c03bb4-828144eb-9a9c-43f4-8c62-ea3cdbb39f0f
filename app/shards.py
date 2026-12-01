"""分片上传服务：验图、原子落盘、换片锁定判定。

线程模型：HTTP 请求在线程池中调用本模块。验图（Pillow 解码）在
``StateStore.lock`` 之外完成，不阻塞接单/派工；只有最后的提交阶段
短暂进锁。换片与裁切开工锁定在同一把锁上串行化，杜绝
“换片检查通过后、落盘前被裁切开工”的竞态。
"""
from __future__ import annotations

import os
import time

from . import config, imaging
from .scheduler import StateStore


class ShardService:
    def __init__(self, state: StateStore, scheduler):
        self.state = state
        self.scheduler = scheduler

    def upload_shard(self, sid: str, data: bytes) -> dict:
        """接收并落盘一个半幅。

        - 未知分片 / 超过体积上限 / 验图失败：返回错误，已收的图原样保留；
        - 该片已被首道裁切开工锁定：拒绝换片（撤单也不解锁）；
        - 验图与写盘期间不持调度锁，接单和已齐片区域的派工照常进行。
        """
        if sid not in imaging.SHARD_IDS:
            raise KeyError(f"未知分片 {sid}（只支持 {imaging.SHARD_IDS}）")
        if not data:
            raise ValueError("上传内容为空")
        if len(data) > config.SHARD_MAX_BYTES:
            raise ValueError(
                f"分片超过大小上限 "
                f"{config.SHARD_MAX_BYTES // 1024 // 1024}MB")

        # 锁外验图（Pillow 解码），不阻塞工作器与 API
        imaging.validate_shard(data, sid)

        path = config.SHARD_UPLOAD_PATHS[sid]
        # 先写到同目录临时文件；os.replace 之前不触碰已收的正式文件
        tmp = f"{path}.upload.{id(data)}"
        with open(tmp, "wb") as f:
            f.write(data)
        try:
            with self.state.lock:
                shard = self.state.shards[sid]
                if shard.locked:
                    raise PermissionError(
                        f"{shard.name}已被裁切工序 {shard.locked_by_op} "
                        f"开工锁定，不能换片（撤单也不解锁）")
                # 原子替换；失败时正式文件仍是上一版
                os.replace(tmp, path)
                replacing = shard.received
                shard.received = True
                shard.received_mono = time.monotonic()
                shard.message = ("已换片" if replacing else "已上传")
                action = "换片" if replacing else "上传"
                self.state.log(
                    f"{action}{shard.name}并验图落盘（{len(data)} 字节）；"
                    f"按区域分片齐备情况重新判定可派工",
                    level="done")
                # 新到片可能让缺片区域的裁切就绪
                self.scheduler.refresh_readiness()
                self.state.notify()
                return shard.to_dict()
        except Exception:
            if os.path.exists(tmp):
                os.remove(tmp)
            raise

    def delete_shard(self, sid: str) -> dict:
        """撤掉一个尚未锁定的半幅（演示/运维用）。

        已被裁切开工锁定的片不可撤（与不可换片同一条规则）；
        删除后缺该片的区域重新回到等待状态。
        """
        if sid not in imaging.SHARD_IDS:
            raise KeyError(f"未知分片 {sid}（只支持 {imaging.SHARD_IDS}）")
        path = config.SHARD_UPLOAD_PATHS[sid]
        with self.state.lock:
            shard = self.state.shards[sid]
            if shard.locked:
                raise PermissionError(
                    f"{shard.name}已被裁切工序 {shard.locked_by_op} "
                    f"开工锁定，不能撤片（撤单也不解锁）")
            had = shard.received
            if had and os.path.exists(path):
                os.remove(path)
            shard.received = False
            shard.received_mono = None
            shard.message = "已撤片" if had else ""
            if had:
                self.state.log(f"撤掉{shard.name}，缺片区域回到等待",
                               level="cancel")
            # refresh_readiness 会把缺片的未开工裁切退回 PENDING
            self.scheduler.refresh_readiness()
            self.state.notify()
            return shard.to_dict()

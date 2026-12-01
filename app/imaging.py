"""Pillow 实际加工：底图生成、半幅分片、裁切、校色、出图。"""
from __future__ import annotations

import io
import os
import random

from PIL import Image, ImageEnhance, ImageFilter, ImageDraw

from . import config

# 分片标识：上半幅 / 下半幅
SHARD_TOP = "top"
SHARD_BOTTOM = "bottom"
SHARD_IDS = (SHARD_TOP, SHARD_BOTTOM)
SHARD_NAMES = {SHARD_TOP: "上半幅", SHARD_BOTTOM: "下半幅"}


def ensure_base_image(path: str = config.BASE_IMAGE_PATH,
                      width: int = config.BASE_WIDTH,
                      height: int = config.BASE_HEIGHT,
                      seed: int = config.BASE_SEED) -> str:
    """生成一张确定性的合成航片（农田/地块纹理 + 道路 + 河流），仅生成一次。"""
    if os.path.exists(path):
        return path
    os.makedirs(os.path.dirname(path), exist_ok=True)
    rng = random.Random(seed)

    base = Image.new("RGB", (width, height), (74, 110, 58))
    px = base.load()

    # 地块式随机纹理：分块色块 + 像素级噪声，模拟航拍地表
    block = 40
    palette = [
        (96, 132, 70), (110, 145, 82), (84, 122, 64),
        (140, 138, 92), (168, 152, 102), (72, 108, 76),
        (120, 108, 70), (92, 138, 96),
    ]
    for y in range(0, height, block):
        for x in range(0, width, block):
            color = rng.choice(palette)
            for yy in range(y, min(y + block, height)):
                for xx in range(x, min(x + block, width)):
                    n = rng.randint(-12, 12)
                    px[xx, yy] = (
                        max(0, min(255, color[0] + n)),
                        max(0, min(255, color[1] + n)),
                        max(0, min(255, color[2] + n)),
                    )

    draw = ImageDraw.Draw(base)

    # 一条蜿蜒河流
    river = [(0, int(height * 0.72))]
    for i in range(1, 9):
        x = int(width * i / 8)
        y = int(height * (0.72 + 0.06 * rng.uniform(-1, 1)))
        river.append((x, y))
    draw.line(river, fill=(58, 96, 140), width=26, joint="curve")
    draw.line(river, fill=(82, 124, 172), width=14, joint="curve")

    # 几条田间道路
    for _ in range(5):
        x0 = rng.randint(0, width)
        draw.line([(x0, 0), (x0 + rng.randint(-120, 120), height)],
                  fill=(188, 180, 150), width=8)
    draw.line([(0, int(height * 0.35)), (width, int(height * 0.4))],
              fill=(196, 188, 158), width=10)

    # 建筑斑块（白色屋顶）
    for _ in range(28):
        bx = rng.randint(0, width - 60)
        by = rng.randint(0, height - 60)
        bw = rng.randint(18, 46)
        bh = rng.randint(16, 38)
        draw.rectangle([bx, by, bx + bw, by + bh],
                       fill=(214, 212, 204), outline=(120, 118, 110))
        draw.line([(bx, by), (bx + bw, by + bh)], fill=(150, 148, 140), width=2)

    # 轻微模糊模拟镜头，再整体压暗一点模拟航拍曝光
    base = base.filter(ImageFilter.GaussianBlur(radius=0.6))
    base = ImageEnhance.Brightness(base).enhance(0.92)

    base.save(path, "JPEG", quality=90)
    return path


def _region_pixels(region_box: tuple[float, float, float, float],
                   size: tuple[int, int]) -> tuple[int, int, int, int]:
    w, h = size
    x0 = max(0, int(region_box[0] * w))
    y0 = max(0, int(region_box[1] * h))
    x1 = min(w, int(region_box[2] * w))
    y1 = min(h, int(region_box[3] * h))
    return x0, y0, x1, y1


# ================= 分片模式 ================================================
def shard_geometry(base_width: int, base_height: int) -> dict:
    """按内置底图尺寸沿高度中点切分，返回两片的像素几何。

    高度为奇数时下半幅多一行（与 ``Image.crop((0, split, w, h))`` 一致），
    两片高度之和恰好等于底图高度。
    """
    split = base_height // 2
    return {
        SHARD_TOP: {"box": (0, 0, base_width, split),
                    "size": (base_width, split), "y_offset": 0},
        SHARD_BOTTOM: {"box": (0, split, base_width, base_height),
                       "size": (base_width, base_height - split),
                       "y_offset": split},
    }


def split_base_image(base_path: str = config.BASE_IMAGE_PATH,
                     out_paths: dict | None = None) -> dict[str, str]:
    """把内置底图按高度中点切成上、下半幅 JPEG（样片），已存在则跳过。"""
    out_paths = out_paths or config.SHARD_SAMPLE_PATHS
    geom = shard_geometry(config.BASE_WIDTH, config.BASE_HEIGHT)
    written: dict[str, str] = {}
    with Image.open(base_path) as im:
        im.load()
        for sid in SHARD_IDS:
            path = out_paths[sid]
            if os.path.exists(path):
                written[sid] = path
                continue
            os.makedirs(os.path.dirname(path), exist_ok=True)
            piece = im.crop(geom[sid]["box"])
            piece.save(path, "JPEG", quality=92)
            written[sid] = path
    return written


def required_shards(region_box: tuple[float, float, float, float],
                    base_height: int) -> list[str]:
    """区域按原裁切坐标需要哪些半幅（跨接缝则两片都要）。"""
    split = base_height // 2
    _, y0, _, y1 = _region_pixels(region_box, (1, base_height))
    needed: list[str] = []
    if y0 < split:
        needed.append(SHARD_TOP)
    if y1 > split:
        needed.append(SHARD_BOTTOM)
    return needed


def validate_shard(data: bytes, sid: str) -> None:
    """验图：必须是 Pillow 能打开的 JPEG，且像素尺寸等于该半幅的应有尺寸。"""
    try:
        im = Image.open(io.BytesIO(data))
        im.load()
    except Exception as exc:  # 无法解码：统一成 ValueError，由 API 映射为 400
        raise ValueError(
            f"{SHARD_NAMES[sid]}不是可识别的图片文件：{exc}") from exc
    with im:
        if im.format != "JPEG":
            raise ValueError(f"{SHARD_NAMES[sid]}必须是 JPEG 图片"
                             f"（实际格式 {im.format}）")
        expected = shard_geometry(
            config.BASE_WIDTH, config.BASE_HEIGHT)[sid]["size"]
        if im.size != expected:
            raise ValueError(
                f"{SHARD_NAMES[sid]}尺寸应为 {expected[0]}×{expected[1]}，"
                f"实际上传为 {im.size[0]}×{im.size[1]}")


def crop_region_from_shards(
        shard_paths: dict[str, str],
        region_box: tuple[float, float, float, float],
        out_path: str) -> str:
    """工序 1（分片模式）：按原裁切坐标从所需半幅取像素拼成区域裁切图。

    - 区域完全落在某半幅：直接按原坐标（下半幅减去接缝偏移）裁切；
    - 跨接缝：分别从两片取像素后按原坐标上下拼接，接缝处像素不重不漏。
    """
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    geom = shard_geometry(config.BASE_WIDTH, config.BASE_HEIGHT)
    x0, y0, x1, y1 = _region_pixels(
        region_box, (config.BASE_WIDTH, config.BASE_HEIGHT))
    split = config.BASE_HEIGHT // 2
    pieces: list[Image.Image] = []
    try:
        if y0 < split:
            with Image.open(shard_paths[SHARD_TOP]) as top:
                top.load()
                # copy 在 with 内完成，退出后裁片文件句柄关闭也不影响
                pieces.append(
                    top.crop((x0, y0, x1, min(y1, split))).copy())
        if y1 > split:
            off = geom[SHARD_BOTTOM]["y_offset"]
            with Image.open(shard_paths[SHARD_BOTTOM]) as bottom:
                bottom.load()
                pieces.append(
                    bottom.crop(
                        (x0, max(y0, split) - off, x1, y1 - off)).copy())
        if len(pieces) == 1:
            cropped = pieces[0]
        else:
            cropped = Image.new("RGB", (x1 - x0, y1 - y0))
            cropped.paste(pieces[0], (0, 0))
            cropped.paste(pieces[1], (0, pieces[0].height))
        cropped.save(out_path, "JPEG", quality=92)
    finally:
        for p in pieces:
            p.close()
        if "cropped" in locals():
            cropped.close()
    return out_path


def color_grade(input_path: str, out_path: str) -> str:
    """工序 2：校色（自动对比度 + 色彩/锐度增强），在裁切产物上加工。"""
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    with Image.open(input_path) as im:
        im.load()
        graded = ImageEnhance.Color(im).enhance(1.18)
        graded = ImageEnhance.Contrast(graded).enhance(1.12)
        graded = ImageEnhance.Brightness(graded).enhance(1.04)
        graded = ImageEnhance.Sharpness(graded).enhance(1.25)
        graded.save(out_path, "JPEG", quality=92)
    return out_path


def deliver_image(input_path: str, out_path: str, kind: str) -> str:
    """工序 3：按工单要求缩放为缩略图或预览图并交图。"""
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    max_side = (config.THUMBNAIL_MAX_SIDE if kind == "thumbnail"
                else config.PREVIEW_MAX_SIDE)
    with Image.open(input_path) as im:
        im.load()
        im = im.convert("RGB")
        im.thumbnail((max_side, max_side), Image.LANCZOS)
        im.save(out_path, "JPEG", quality=88)
    return out_path

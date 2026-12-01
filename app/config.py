"""运行参数，全部可用环境变量覆盖，便于测试时加速。"""
import os

DATA_DIR = os.getenv("DATA_DIR", os.path.join(os.getcwd(), "data"))
BASE_IMAGE_PATH = os.path.join(DATA_DIR, "base.jpg")
OUTPUT_DIR = os.path.join(DATA_DIR, "outputs")

# 分片模式：底图沿高度中点切成上、下半幅，由网页分别上传
SHARD_DIR = os.path.join(DATA_DIR, "shards")
SHARD_UPLOAD_PATHS = {
    "top": os.path.join(SHARD_DIR, "top.jpg"),
    "bottom": os.path.join(SHARD_DIR, "bottom.jpg"),
}
# 启动时按内置底图自动切出的样片，供网页下载后再上传演示
SHARD_SAMPLE_PATHS = {
    "top": os.path.join(SHARD_DIR, "sample_top.jpg"),
    "bottom": os.path.join(SHARD_DIR, "sample_bottom.jpg"),
}
# 单片上传体积上限（字节）
SHARD_MAX_BYTES = int(os.getenv("SHARD_MAX_BYTES", str(20 * 1024 * 1024)))

BASE_WIDTH = int(os.getenv("BASE_WIDTH", "1600"))
BASE_HEIGHT = int(os.getenv("BASE_HEIGHT", "1000"))
BASE_SEED = int(os.getenv("BASE_SEED", "20261201"))

# 每道工序的模拟耗时（秒），真实 Pillow 加工前后仍会 sleep 以便观察调度
OP_DELAY = float(os.getenv("OP_DELAY", "0.5"))
# 工作器轮询间隔
POLL_INTERVAL = float(os.getenv("POLL_INTERVAL", "0.15"))

# 出图尺寸（最长边像素）
THUMBNAIL_MAX_SIDE = int(os.getenv("THUMBNAIL_MAX_SIDE", "320"))
PREVIEW_MAX_SIDE = int(os.getenv("PREVIEW_MAX_SIDE", "960"))

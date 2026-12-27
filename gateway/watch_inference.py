"""Optional CPU detector for the field gateway. No model is fetched at runtime.

Inputs are BGR images. Results use normalized xywh relative to the original,
uncropped frame, in the exact format consumed by watch_upload.WatchSender.
"""

import re
from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path

from gateway.watch_payload import MAX_JPEG, text


@dataclass(frozen=True)
class Target:
    id: str
    name: str
    zone: str
    devices: list

    @classmethod
    def parse(cls, obj):
        from gateway.watch_payload import identifier

        if (
            not isinstance(obj, dict)
            or set(obj) != {"id", "name", "zone", "devices"}
            or not identifier(obj["id"])
            or not text(obj["name"])
            or not text(obj["zone"])
            or not isinstance(obj["devices"], list)
            or len(obj["devices"]) > 32
            or not all(identifier(device) for device in obj["devices"])
            or len(set(obj["devices"])) != len(obj["devices"])
        ):
            raise ValueError("镜头信息无效")
        return cls(**obj)


@dataclass(frozen=True)
class Geometry:
    # Area occupied by the image inside the model input, excluding padding.
    left: int
    top: int
    width: int
    height: int


def runtime():
    try:
        import cv2
        import numpy
    except ImportError:
        raise RuntimeError("请在独立环境安装 opencv-python-headless 和 numpy") from None
    return cv2, numpy


def classes(path):
    with Path(path).open("rb") as stream:
        data = stream.read(65537)
    if len(data) > 65536:
        raise ValueError("类别文件超过 64 KiB")
    names = data.decode("utf-8-sig").splitlines()
    if not (
        1 <= len(names) <= 512 and all(text(name, 24) for name in names) and len(set(names)) == len(names)
    ):
        raise ValueError("类别文件须按序列出每个名称，不得重名或留空")
    return names


class Detector:
    """YOLOv8 raw xywh + probabilities, or OpenCV Zoo YOLOX raw 8/16/32 heads."""

    def __init__(
        self,
        model,
        names,
        *,
        layout="yolov8",
        size=640,
        confidence=0.45,
        overlap=0.45,
        include=(),
        digest=None,
        threads=2,
    ):
        if (
            layout not in ("yolox", "yolov8")
            or size % 32
            or not 128 <= size <= 1536
            or not 0.01 <= confidence <= 1
            or not 0 < overlap <= 1
            or not 1 <= threads <= 8
            or not 1 <= len(names) <= 512
            or not all(text(n, 24) for n in names)
            or len(set(names)) != len(names)
            or not set(include).issubset(names)
        ):
            raise ValueError("检测参数、类别或模型输入不匹配")
        self.names = tuple(names)
        self.layout, self.size = layout, size
        self.confidence, self.overlap = confidence, overlap
        self.include = set(include)
        cv, np = runtime()
        path = Path(model)
        if not path.is_file() or not 0 < path.stat().st_size <= 512 * 1024 * 1024:
            raise ValueError("需要本地 ONNX 模型")
        blob = path.read_bytes()
        self.sha256 = sha256(blob).hexdigest()
        if digest is not None and (
            not re.fullmatch("[A-Fa-f0-9]{64}", digest) or self.sha256 != digest.lower()
        ):
            raise ValueError("模型文件摘要不符")
        # The optional sidecar owns its OpenCV thread pool. It does not share
        # the electrical uploader, camera credentials or the station process.
        cv.setNumThreads(threads)
        self.net = cv.dnn.readNetFromONNX(np.frombuffer(blob, dtype=np.uint8))
        self.net.setPreferableBackend(cv.dnn.DNN_BACKEND_OPENCV)
        self.net.setPreferableTarget(cv.dnn.DNN_TARGET_CPU)
        if len(self.net.getUnconnectedOutLayersNames()) != 1:
            raise ValueError("需要单一检测输出")
        if layout == "yolox":
            cells = []
            for stride in (8, 16, 32):
                side = size // stride
                y, x = np.indices((side, side), dtype=np.float32)
                cells.append(
                    np.column_stack((x.ravel(), y.ravel(), np.full(side * side, stride, np.float32)))
                )
            self.grid = np.concatenate(cells)

    def prepare(self, image):
        cv, np = runtime()
        if image is None or image.ndim != 3 or image.shape[2] != 3 or image.dtype != np.uint8:
            raise ValueError("仅接受三通道画面")
        height, width = image.shape[:2]
        if min(width, height) < 16 or width * height > 4096 * 2160:
            raise ValueError("不支持的分辨率")
        k = self.size / max(width, height)
        round_size = int if self.layout == "yolox" else round
        w, h = max(1, round_size(k * width)), max(1, round_size(k * height))
        dx, dy = (0, 0) if self.layout == "yolox" else ((self.size - w) // 2, (self.size - h) // 2)
        padded = np.full((self.size, self.size, 3), 114, dtype=np.uint8)
        padded[dy : dy + h, dx : dx + w] = cv.resize(image, (w, h), interpolation=cv.INTER_LINEAR)
        factor = 1 if self.layout == "yolox" else 1 / 255
        return cv.dnn.blobFromImage(padded, scalefactor=factor, swapRB=True), Geometry(dx, dy, w, h)

    def predict(self, image):
        blob, placement = self.prepare(image)
        self.net.setInput(blob)
        return self.decode(self.net.forward(), placement)

    def decode(self, raw, area):
        _, np = runtime()
        if raw.ndim != 3 or raw.shape[0] != 1:
            raise ValueError("检测输出须为单批次")
        rows = raw[0]
        width = len(self.names) + (5 if self.layout == "yolox" else 4)
        if rows.shape[1] != width and rows.shape[0] == width:
            rows = rows.T
        if (
            not 1 <= len(rows) <= 100000
            or rows.shape[1] != width
            or self.layout == "yolox"
            and len(rows) != len(self.grid)
        ):
            raise ValueError("检测输出维度与类别、输入尺寸不符")
        if not np.isfinite(rows).all() or np.any((rows[:, 4:] < 0) | (rows[:, 4:] > 1)):
            raise ValueError("模型坐标或概率无效")
        scores = rows[:, 5:] if self.layout == "yolox" else rows[:, 4:]
        class_ids = np.argmax(scores, axis=1)
        prob = scores[np.arange(len(rows)), class_ids]
        if self.layout == "yolox":
            prob = prob * rows[:, 4]
        keep = np.flatnonzero(prob >= self.confidence)
        if self.include:
            keep = keep[[self.names[class_ids[i]] in self.include for i in keep]]
        if not len(keep):
            return []
        keep = keep[np.argsort(-prob[keep], kind="stable")[:2048]]
        boxes = rows[keep, :4].astype(np.float64, copy=True)
        if self.layout == "yolox":
            cells = self.grid[keep]
            boxes[:, :2] = (boxes[:, :2] + cells[:, :2]) * cells[:, 2:3]
            boxes[:, 2:] = np.exp(np.clip(boxes[:, 2:], -16, 16)) * cells[:, 2:3]
        boxes[:, :2] -= (area.left, area.top)
        boxes /= (area.width, area.height, area.width, area.height)
        lo = np.clip(boxes[:, :2] - boxes[:, 2:] / 2, 0, 1)
        hi = np.clip(boxes[:, :2] + boxes[:, 2:] / 2, 0, 1)
        wh = hi - lo
        sizes = np.prod(wh, axis=1)
        todo = np.flatnonzero(np.all(wh > 0, axis=1))
        results = []
        # Suppress overlapping boxes only within the same class. A hard hat and
        # its wearer may legitimately overlap, even in a tightly cropped image.
        while todo.size and len(results) < 48:
            i, tail = todo[0], todo[1:]
            idx = keep[i]
            results.append(
                [
                    self.names[class_ids[idx]],
                    *((lo[i] + hi[i]) / 2).tolist(),
                    *wh[i].tolist(),
                    float(prob[idx]),
                ]
            )
            intersection = np.prod(
                np.maximum(0, np.minimum(hi[tail], hi[i]) - np.maximum(lo[tail], lo[i])), axis=1
            )
            iou = intersection / np.maximum(1e-12, sizes[tail] + sizes[i] - intersection)
            todo = tail[(class_ids[keep[tail]] != class_ids[idx]) | (iou <= self.overlap)]
        return results


def encode_frame(image):
    """Keep the input aspect ratio and strip metadata before submission."""
    cv, _ = runtime()
    h, w = image.shape[:2]
    scale = min(1, 1280 / max(w, h))
    for _ in range(4):
        size = (round(w * scale), round(h * scale))
        if min(size) < 16:
            break
        frame = image if size == (w, h) else cv.resize(image, size, interpolation=cv.INTER_AREA)
        for quality in (85, 73, 58):
            ok, data = cv.imencode(".jpg", frame, [cv.IMWRITE_JPEG_QUALITY, quality])
            if ok and data.nbytes <= MAX_JPEG:
                return data.tobytes()
        scale *= 0.75
    raise ValueError("无法在单帧上限内编码")


def process(detector, image, target, captured_at, sender):
    # Inference uses the actual pixels sent to the receiver. No stale boxes
    # survive a failed frame and the original capture time is never reassigned.
    cv, np = runtime()
    jpeg = encode_frame(image)
    decoded = cv.imdecode(np.frombuffer(jpeg, np.uint8), cv.IMREAD_COLOR)
    boxes = detector.predict(decoded)
    receipt = sender.frame(
        target.id, target.name, target.zone, target.devices, jpeg, boxes, captured_at=captured_at
    )
    return len(boxes), receipt

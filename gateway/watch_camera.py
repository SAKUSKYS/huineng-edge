"""Optional outgoing field process. Reads local snapshots OR one USB camera.

A detector and a capture source are explicitly selected by the operator. This
process does not open a network listener or share the electrical outbox.
"""

import argparse
import json
import re
from pathlib import Path
from threading import Event, Thread
from time import monotonic, sleep

from gateway.client import GatewayUnavailable
from gateway.field import load_config
from gateway.protocol import decode, now_ms
from gateway.watch_inference import Detector, Target, classes, process, runtime
from gateway.watch_payload import jpeg_dimensions
from gateway.watch_upload import WatchSender

FRESH_MS = 8000
MAX_FILE = 8 * 1024 * 1024


def read_image(path):
    cv, np = runtime()
    if not path.is_file() or path.is_symlink():
        raise ValueError
    with path.open("rb") as stream:
        raw = stream.read(MAX_FILE + 1)
    size = jpeg_dimensions(raw, limit=MAX_FILE)
    image = cv.imdecode(np.frombuffer(raw, np.uint8), cv.IMREAD_COLOR | cv.IMREAD_IGNORE_ORIENTATION)
    if image is None or image.shape[1::-1] != size:
        raise ValueError
    return image


class Snapshots:
    """The external capture service atomically renames its image to <epoch_ms>.jpg."""

    def __init__(self, directory):
        self.directory = directory
        if not directory.is_dir():
            raise ValueError

    def latest(self, previous):
        now = now_ms()
        chosen = None
        for path in self.directory.glob("*.jpg"):
            if not re.fullmatch("[1-9][0-9]{12}[.]jpg", path.name):
                continue
            stamp = int(path.stem)
            if (
                previous < stamp <= now
                and now - stamp < FRESH_MS
                and not path.is_symlink()
                and path.is_file()
            ):
                previous, chosen = stamp, path
        return (previous, read_image(chosen)) if chosen else None

    def close(self):
        pass


class Usb:
    """One latest-frame slot. A slow receiver cannot build a queue of old images."""

    def __init__(self, index):
        if not 0 <= index <= 31:
            raise ValueError
        self.pending = None
        self.stop = Event()
        self.thread = Thread(target=self.capture, args=(index,), name="camera", daemon=True)
        self.thread.start()

    def capture(self, index):
        cv, _ = runtime()
        while not self.stop.is_set():
            source = None
            try:
                source = cv.VideoCapture(index)
                if source.isOpened():
                    source.set(cv.CAP_PROP_BUFFERSIZE, 1)
                while source.isOpened() and not self.stop.is_set():
                    ok, image = source.read()
                    if not ok or image is None:
                        break
                    self.pending = (now_ms(), image)
            except (cv.error, OSError):
                pass
            finally:
                if source is not None:
                    source.release()
                self.pending = None
            self.stop.wait(2)

    def latest(self, previous):
        item = self.pending
        return item if item and previous < item[0] and 0 <= now_ms() - item[0] < FRESH_MS else None

    def close(self):
        self.stop.set()
        self.thread.join(timeout=2)


def run(source, detector, target, sender, *, fps=1, once=False):
    cv, _ = runtime()
    previous = accepted = errors = 0
    status = None
    start = last = monotonic()
    try:
        while True:
            begin = monotonic()
            try:
                item = source.latest(previous)
                if item is not None:
                    previous, frame = item
                    count, reply = process(detector, frame, target, previous, sender)
                    accepted += 1
                    if once or status != "ok" or begin - last >= 30:
                        print(
                            json.dumps(
                                {
                                    "capturedAt": reply["capturedAt"],
                                    "sentAt": reply["sentAt"],
                                    "boxes": count,
                                    "accepted": accepted,
                                    "rejected": errors,
                                }
                            ),
                            flush=True,
                        )
                        last = begin
                    status = "ok"
                    if once:
                        return
                elif once and not isinstance(source, Usb):
                    raise ValueError
                elif once and begin - start > 8:
                    raise TimeoutError
                elif not previous and begin - start >= 8 or previous and now_ms() - previous >= FRESH_MS:
                    if status != "idle":
                        print("未收到新画面，等待采集源恢复。", flush=True)
                    status = "idle"
            except (OSError, GatewayUnavailable, ValueError, cv.error):
                if once:
                    raise
                errors += 1
                if status != "error" or begin - last >= 30:
                    print("本帧未确认，等待下一帧。请核对采集源、模型和接收服务。", flush=True)
                    last = begin
                status = "error"
            # Always move on to the newest frame, including after a missed acknowledgement.
            sleep(max(0, (max(1, 1 / fps) if status == "error" else 1 / fps) - (monotonic() - begin)))
    finally:
        source.close()


def main(argv=None):
    p = argparse.ArgumentParser(description="本地 ONNX 目标检测与同帧签收")
    p.add_argument("--model", type=Path, required=True)
    p.add_argument("--sha256", help="校验模型文件的 SHA-256 摘要")
    p.add_argument("--classes", type=Path, required=True, help="每行一个类别，从 0 开始")
    p.add_argument("--include", action="append", default=[], help="只输出指定类别，可多次使用")
    p.add_argument("--layout", choices=["yolov8", "yolox"], default="yolov8")
    p.add_argument("--size", type=int, default=640)
    p.add_argument("--confidence", type=float, default=0.45)
    p.add_argument("--iou", type=float, default=0.45)
    p.add_argument("--threads", type=int, default=2)
    source = p.add_mutually_exclusive_group(required=True)
    source.add_argument("--inspect", type=Path, help="仅检测本地 JPEG，不上报")
    source.add_argument("--snapshots", type=Path, help="采集服务按毫秒时间戳写入 JPEG 的目录")
    source.add_argument("--usb", type=int, help="本机 USB 镜头序号")
    p.add_argument("--config", type=Path, help="已配对的现场网关配置")
    p.add_argument("--camera", type=Path, help="含 id、name、zone、devices 的 JSON")
    p.add_argument("--fps", type=float, default=1, help="采集上报帧率，0.25 至 4")
    p.add_argument("--once", action="store_true", help="仅发送一帧")
    args = p.parse_args(argv)
    if args.inspect and (args.config or args.camera):
        p.error("单图检查不接收站点配置。")
    if not args.inspect and not (args.config and args.camera):
        p.error("上报需要 --config 与 --camera。")
    if not 0.25 <= args.fps <= 4:
        p.error("帧率须为 0.25 至 4。")
    try:
        cv, _ = runtime()
    except RuntimeError:
        p.exit(1, "请在采集端独立环境安装 opencv-python-headless 和 numpy。\n")
    try:
        detector = Detector(
            args.model,
            classes(args.classes),
            layout=args.layout,
            size=args.size,
            confidence=args.confidence,
            overlap=args.iou,
            include=args.include,
            digest=args.sha256,
            threads=args.threads,
        )
        if args.inspect:
            frame = read_image(args.inspect)
            print(
                json.dumps(
                    {"width": frame.shape[1], "height": frame.shape[0], "boxes": detector.predict(frame)}
                )
            )
            return
        config = load_config(args.config)
        sender = WatchSender(config)
        with args.camera.open("rb") as stream:
            raw = stream.read(16385)
        if len(raw) > 16384:
            raise ValueError
        target = Target.parse(decode(raw.removeprefix(b"\xef\xbb\xbf")))
        config.check()
        # No video device is opened until the paired station has verified its channel.
        capture = Snapshots(args.snapshots) if args.snapshots else Usb(args.usb)
        run(capture, detector, target, sender, fps=args.fps, once=args.once)
    except KeyboardInterrupt:
        return
    except (ValueError, TypeError, KeyError, OSError, RecursionError, GatewayUnavailable, cv.error):
        p.exit(1, "未完成识别或签收，请检查模型、类别、采集时间、镜头配置和站点连接。\n")


if __name__ == "__main__":
    main()

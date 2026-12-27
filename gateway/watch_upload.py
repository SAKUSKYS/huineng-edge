"""Optional field adapter for a fire panel or a detector producing YOLO xywh labels.

Use WatchSender directly for a running collector. One frame and its detector
result are signed in the same envelope. Never send an unlabeled later image
with the previous frame's boxes. No control path or incoming network listener.
"""
import argparse
from base64 import b64encode
import json
from pathlib import Path

from gateway.client import GatewayUnavailable
from gateway.field import load_config
from gateway.protocol import encode, key_bytes, now_ms
from gateway.watch_payload import (MAX_JPEG, MAX_MESSAGE, WATCH_PUSH, validate_camera,
                                   validate_detection, validate_sensors)


def yolo_labels(lines, names):
    """Parse one YOLO detection per line: class x_center y_center width height confidence."""
    boxes = []
    for line in lines:
        if not line.strip():
            continue
        fields = line.split()
        if len(fields) != 6 or not fields[0].isascii() or not fields[0].isdigit():
            raise ValueError
        index = int(fields[0])
        if not 0 <= index < len(names) or len(boxes) >= 48:
            raise ValueError
        box = [names[index], *(float(v) for v in fields[1:])]
        validate_detection(box)
        boxes.append(box)
    return boxes


class WatchSender:
    def __init__(self, config):
        if config.mode != "ingest":
            raise ValueError("需要现场上报模式。")
        self.config = config
        self.key = key_bytes(config.secret)

    def _send(self, kind, payload, captured_at):
        config = self.config
        timestamp = now_ms()
        if type(captured_at) is not int or not 0 <= timestamp - captured_at < 8000:
            raise ValueError("采集时间已过期。")
        data = dict(gatewayId=config.gateway_id, customerId=config.customer_id, mode="ingest",
                    kind=kind, sentAt=timestamp, capturedAt=captured_at, payload=payload)
        if bindings := getattr(config, "bindings", None):
            from gateway.catalog import queue_route
            data["bindingDigest"] = queue_route(bindings)
            prefix = config.gateway_id + "."
            if kind == "fire":
                data["payload"] = [dict(row, id=prefix+row["id"],
                                        camera=prefix+row["camera"] if row["camera"] else "") for row in payload]
                validate_sensors(data["payload"])
            else:
                data["payload"] = dict(payload, id=prefix+payload["id"])
                validate_camera(data["payload"])
        if len(encode(data)) > MAX_MESSAGE:
            raise ValueError("单帧超过上限。")
        reply = config.receiver.post(WATCH_PUSH, self.key, data)
        if reply != {"ok": True, "sentAt": timestamp, "capturedAt": captured_at}:
            raise GatewayUnavailable("现场采集回执未对应本帧。")
        return reply

    def fire(self, rows, *, captured_at):
        validate_sensors(rows)
        return self._send("fire", rows, captured_at)

    def frame(self, camera, name, zone, devices, jpeg, boxes, *, captured_at):
        if len(jpeg) > MAX_JPEG:
            raise ValueError("图像超过单帧上限。")
        item = dict(id=camera, zone=zone, name=name, devices=list(devices),
                    jpeg=b64encode(jpeg).decode("ascii"), boxes=boxes)
        validate_camera(item)
        return self._send("frame", item, captured_at)


def main():
    parser = argparse.ArgumentParser(description="消防测点 / YOLO 图像单帧签收")
    parser.add_argument("--config", type=Path, required=True)
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--fire", type=Path, help="含 capturedAt 与 sensors 的 JSON")
    group.add_argument("--frame", type=Path, help="含 capturedAt、id、name、zone、devices 的 JSON")
    parser.add_argument("--jpeg", type=Path)
    parser.add_argument("--labels", type=Path, help="同帧 YOLO 检测结果，最后一列为置信度")
    parser.add_argument("--classes", type=Path, help="每行一个类别名，从 0 开始")
    args = parser.parse_args()
    if bool(args.frame) != bool(args.jpeg) or bool(args.labels) != bool(args.classes) or args.fire and args.labels:
        parser.error("画面与 JPEG 成对提交。检测结果需要指定类别文件。")
    try:
        sender = WatchSender(load_config(args.config))
        item = json.loads((args.fire or args.frame).read_text("utf-8"))
        if args.fire:
            result = sender.fire(item["sensors"], captured_at=item["capturedAt"])
        else:
            labels = yolo_labels(args.labels.read_text("utf-8").splitlines(),
                                 args.classes.read_text("utf-8").splitlines()) if args.labels else []
            with args.jpeg.open("rb") as stream:
                result = sender.frame(item["id"], item["name"], item["zone"], item["devices"],
                                      stream.read(MAX_JPEG + 1), labels, captured_at=item["capturedAt"])
        print(json.dumps(result))
    except (OSError, KeyError, ValueError, TypeError, GatewayUnavailable):
        parser.exit(1, "本帧未确认，请核对配置、采集时钟、数据格式与接收端状态。\n")


if __name__ == "__main__":
    main()

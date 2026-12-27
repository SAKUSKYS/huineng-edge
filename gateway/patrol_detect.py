"""Recompute the people layer on the assembled, silent 3-D patrol clips.

Run from the assembled project root with a local copy of the verified YOLOX-S
model described in docs/现场网关配对与联调.md. No input images leave the computer.
By default this only verifies the results. --write updates the recognition
layer atomically per clip. It never changes the original geometric annotations.
"""

import argparse
import hashlib
import json
from pathlib import Path
from tempfile import NamedTemporaryFile

from gateway.watch_inference import Detector, runtime
from gateway.watch_source import CAMERAS

# OpenCV Zoo, object_detection_yolox_2022nov.onnx. We use only COCO class 0.
MODEL_DIGEST = "c5c2d13e59ae883e6af3b45daea64af4833a4951c92d116ec270d9ddbe998063"
SCALE = 10_000
MIN_SCORE = 2500


def detect(video, track, net):
    cv, _ = runtime()
    digest = hashlib.sha256(video.read_bytes()).hexdigest()
    stream = cv.VideoCapture(str(video))
    results = []
    try:
        if not stream.isOpened() or abs(stream.get(cv.CAP_PROP_FPS) - track["fps"]) > 0.001:
            raise ValueError(f"无法校验 {video.name} 帧率")
        while True:
            ok, image = stream.read()
            if not ok:
                break
            if image.shape[1::-1] != (track["width"], track["height"]):
                raise ValueError(f"{video.name} 分辨率不匹配")
            results.append(
                [[round(v * SCALE) for v in box[1:]] for box in net.predict(image) if box[0] == "person"]
            )
    finally:
        stream.release()
    if len(results) != track["frames"] or hashlib.sha256(video.read_bytes()).hexdigest() != digest:
        raise ValueError(f"{video.name} 帧数不匹配或文件发生变化")
    return {
        "name": "YOLOX",
        "sha256": net.sha256,
        "clipSha256": digest,
        "kind": "person",
        "minScore": MIN_SCORE,
        "frames": results,
    }


def replace_layer(path, data, layer):
    data["recognition"] = layer
    content = json.dumps(data, ensure_ascii=False, separators=(",", ":")) + "\n"
    with NamedTemporaryFile(dir=path.parent, delete=False) as tmp:
        name = Path(tmp.name)
        tmp.write(content.encode("utf-8"))
    try:
        name.replace(path)
    finally:
        name.unlink(missing_ok=True)


def main():
    parser = argparse.ArgumentParser(description="逐帧复核三维巡检素材的人员识别结果")
    parser.add_argument("--model", type=Path, required=True)
    parser.add_argument("--camera", choices=sorted(CAMERAS), action="append")
    parser.add_argument("--write", action="store_true", help="重新写入本地素材的识别层")
    opts = parser.parse_args()
    net = Detector(
        opts.model,
        ["person"] + [f"unused-{n}" for n in range(1, 80)],
        layout="yolox",
        include=["person"],
        confidence=MIN_SCORE / SCALE,
        digest=MODEL_DIGEST,
    )
    failed = []
    for name in sorted(set(opts.camera or CAMERAS)):
        path = Path(__file__).with_name("patrol") / f"{name}.json"
        data = json.loads(path.read_text("utf-8"))
        layer = detect(Path("public/patrol") / f"{name}.mp4", data, net)
        if layer == data.get("recognition"):
            state = "一致"
        elif opts.write:
            replace_layer(path, data, layer)
            state = "已更新"
        else:
            state = "有差异"
            failed.append(name)
        print(
            f"{name}  {state}  检出人员 {sum(map(bool, layer['frames']))} / {data['frames']} 帧", flush=True
        )
    if failed:
        raise SystemExit(f"识别结果不一致，请核对模型、视频文件和解码环境：{', '.join(failed)}")


if __name__ == "__main__":
    main()

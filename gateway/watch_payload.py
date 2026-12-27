"""Shared contract for signed, read-only fire points and image-aligned YOLO results."""
from base64 import b64decode
from math import isfinite
import re


WATCH_PUSH = "/internal/watch-feed"
MAX_MESSAGE = 256 * 1024
MAX_JPEG = 168 * 1024
ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,47}")


def identifier(value):
    return isinstance(value, str) and bool(ID.fullmatch(value))


def text(value, size=48):
    return isinstance(value, str) and 0 < len(value) <= size and value.strip() == value and value.isprintable()


def number(value):
    return type(value) in (int, float) and abs(value) <= 1e9 and isfinite(value)


def jpeg_dimensions(image, *, limit=MAX_JPEG):
    """Check framing and resolution before accepting a JPEG. No metadata is interpreted."""
    if not 32 <= len(image) <= limit or not image.startswith(b"\xff\xd8") or not image.endswith(b"\xff\xd9"):
        raise ValueError
    cursor = 2
    size = None
    while cursor + 4 < len(image) and image[cursor] == 255:
        marker = image[cursor + 1]
        length = int.from_bytes(image[cursor + 2:cursor + 4], "big")
        if length < 2 or cursor + length + 2 > len(image) - 2:
            raise ValueError
        if marker in (0xc0, 0xc1, 0xc2):
            if size or length < 11 or image[cursor + 4] != 8:
                raise ValueError
            h = int.from_bytes(image[cursor + 5:cursor + 7], "big")
            w = int.from_bytes(image[cursor + 7:cursor + 9], "big")
            if not (16 <= w <= 2560 and 16 <= h <= 2560 and w * h <= 2560 * 1440):
                raise ValueError
            size = w, h
        if marker == 0xda:
            if size and length >= 8:
                return size
            break
        cursor += length + 2
    raise ValueError


def validate_detection(row):
    if not isinstance(row, list) or len(row) != 6 or not text(row[0], 24) or not all(number(x) for x in row[1:]):
        raise ValueError
    _, x, y, w, h, score = row
    if (not (0 < w <= 1 and 0 < h <= 1 and 0 <= score <= 1)
            or not w - 1e-6 <= 2 * x <= 2 - w + 1e-6 or not h - 1e-6 <= 2 * y <= 2 - h + 1e-6):
        raise ValueError


def validate_camera(item):
    if (not isinstance(item, dict) or set(item) != {"id", "zone", "name", "devices", "jpeg", "boxes"}
            or not identifier(item["id"]) or not text(item["zone"]) or not text(item["name"])
            or not isinstance(item["devices"], list) or len(item["devices"]) > 32
            or not all(identifier(d) for d in item["devices"]) or len(set(item["devices"])) != len(item["devices"])
            or not isinstance(item["jpeg"], str) or len(item["jpeg"]) > MAX_JPEG * 4 // 3 + 4
            or not isinstance(item["boxes"], list) or len(item["boxes"]) > 48):
        raise ValueError
    for box in item["boxes"]:
        validate_detection(box)
    return jpeg_dimensions(b64decode(item["jpeg"], validate=True))


def validate_sensors(rows):
    if not isinstance(rows, list) or not 1 <= len(rows) <= 128:
        raise ValueError
    seen = set()
    for row in rows:
        if (not isinstance(row, dict)
                or set(row) != {"id", "zone", "camera", "name", "kind", "unit", "labels", "value", "state"}
                or not identifier(row["id"]) or row["id"] in seen or not text(row["name"]) or not text(row["zone"])
                or row["camera"] != "" and not identifier(row["camera"]) or not identifier(row["kind"])
                or row["unit"] != "" and not text(row["unit"], 12)
                or row["state"] not in ("normal", "alarm", "attention", "fault", "offline")
                or not isinstance(row["labels"], list) or len(row["labels"]) > 16
                or not all(text(label, 20) for label in row["labels"])):
            raise ValueError
        seen.add(row["id"])
        value = row["value"]
        if value is None and row["state"] in ("offline", "fault"):
            continue
        if (row["state"] == "offline" or not number(value)
                or row["labels"] and not (type(value) is int and 0 <= value < len(row["labels"]))):
            raise ValueError

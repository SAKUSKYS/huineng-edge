"""Strict, bounded JSON messages for the loopback acquisition service."""

import hmac
import json
import re
import time

from gateway.model import POINT_IDS


MAX_BATCH_BYTES = 16384
DEMO_HISTORY_PATH = "/internal/demo-history"
DEMO_HISTORY_WINDOW = 7 * 24 * 60 * 60 * 1000
DEMO_HISTORY_COUNT = 256
DEMO_POINTS = frozenset(p for p in POINT_IDS if p == "in1.p" or p.startswith(("pv1.", "ess1.")))
KNOWN_POINTS = frozenset(POINT_IDS)
FRESH_MS = 30_000
SCENARIOS = {"normal", "overload", "offline", "lighting_overload", "cooling_overload"}
SIGNATURE = "X-Huineng-Signature"


def now_ms():
    return time.time_ns() // 1_000_000


def key_bytes(secret):
    if not isinstance(secret, str) or not re.fullmatch(r"[A-Za-z0-9_-]{32,256}", secret):
        raise ValueError("网关密钥需要 32 至 256 个字母、数字、短横线或下划线。")
    return secret.encode("ascii")


def signature(key, request, response=None):
    # The request includes a nonce, target, customer, mode, time and scenario.
    message = b"request\n" + request if response is None else b"reply\n" + request + b"\n" + response
    return hmac.digest(key, message, "sha256").hex()


def encode(data):
    return json.dumps(data, allow_nan=False, separators=(",", ":")).encode("utf-8")


def decode(raw):
    def unique(pairs):
        obj = dict(pairs)
        if len(obj) != len(pairs):
            raise ValueError
        return obj

    data = json.loads(raw.decode("utf-8"), object_pairs_hook=unique)
    if not isinstance(data, dict):
        raise ValueError
    return data


def valid_reading(point, value, *, devices=()):
    if not isinstance(point, str) or type(value) not in (int, float):
        return False
    if devices:
        from gateway.catalog import template_id
        device, _, measure = point.partition(".")
        if device not in devices:
            return False
        try:
            point = f"{template_id(device)}.{measure}"
        except ValueError:
            return False
    if point not in KNOWN_POINTS:
        return False
    measure = point.split(".")[1]
    if measure == "s":
        return value in (0, 1)
    if measure == "pf":
        return 0 <= value <= 1
    if measure in ("dimming", "eff", "soc", "soh"):
        return 0 <= value <= 100
    if measure in ("temp", "supply", "ret", "panel", "tmin", "tmax"):
        return -273.15 <= value <= 1e9
    # AC currents are RMS magnitudes. Charging reverses DC power and current.
    signed = measure in ("p", "q") or point in ("ess1.idc", "ess1.pdc")
    return (-1e9 if signed else 0) <= value <= 1e9

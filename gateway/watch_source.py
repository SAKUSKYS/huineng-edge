"""Read-only fire telemetry and time-aligned model cameras at the acquisition boundary.

This module is used only inside a simulation gateway. Neither deployed customer
servers nor field ingestion processes synthesize detector values or object boxes.
"""
from functools import lru_cache
import json
import math
from pathlib import Path


# IDs also identify the fixed-camera scenes. Device links are intersected with
# the actual project inventory by the receiver; pump rooms need no electrical ID.
CAMERAS = {
    "aisle": ("高压配电室", "高压柜列", ("hv-in", "hv-pt", "hv-t1", "hv-spare")),
    "low": ("低压配电室", "低压柜列", ("in1", "out1", "out2", "out3", "out4")),
    "supply": ("消防电源室", "双电源切换柜", ()),
    "pump": ("消防泵房", "消防泵组", ()),
    "drive": ("动力泵房", "动力泵组", ("out1",)),
    "cooler": ("制冷机房", "冷水机组", ("out3",)),
    "inverter": ("逆变器室", "组串逆变器", ("pv1",)),
    "solar": ("光伏区", "光伏阵列", ("pv1",)),
    "storage": ("储能变流室", "变流器列", ("ess1",)),
    "rack": ("电池舱", "电池簇", ("ess1",)),
    "bay": ("变压器区", "主变通道", ("hv-t1",)),
}
PROFILES = {
    "enterprise": tuple(CAMERAS),
    "distribution": ("aisle", "low", "bay", "supply", "pump"),
    "solar": ("inverter", "solar", "supply", "pump"),
    "storage": ("rack", "storage", "supply", "pump"),
}
SPECIAL = {
    "supply": ("mainA", "mainB", "mainC", "backupA", "backupB", "backupC", "source"),
    "pump": ("pressure", "level", "lead", "standby", "flood"),
    "rack": ("co", "gas"),
    "bay": ("cable", "residual"),
    "low": ("cable", "residual"),
    "aisle": ("cable",),
    "inverter": ("cable", "residual"),
    "storage": ("cable", "residual"),
}
# Name, unit, categorical labels, nominal value, range of variation, precision.
TYPES = {
    "smoke": ("感烟探测器", "", ["正常", "火警"], 0, 0, 0),
    "heat": ("感温探测器", "℃", [], 27.2, 2.7, 1),
    "manual": ("手动报警按钮", "", ["复位", "动作"], 0, 0, 0),
    "door": ("防火门", "", ["关闭", "开启"], 0, 0, 0),
    "cable": ("电缆温度", "℃", [], 35.6, 3.4, 1),
    "residual": ("剩余电流", "mA", [], 16.4, 2.1, 1),
    "flood": ("泵坑水浸", "", ["干燥", "水浸"], 0, 0, 0),
    "pressure": ("管网压力", "MPa", [], .62, .042, 3),
    "level": ("消防水池液位", "m", [], 3.25, .07, 2),
    "lead": ("1 号消防泵", "", ["就绪", "运行", "故障"], 0, 0, 0),
    "standby": ("2 号消防泵", "", ["就绪", "运行", "故障"], 0, 0, 0),
    "source": ("双电源切换", "", ["主供", "备供"], 0, 0, 0),
    "co": ("一氧化碳", "ppm", [], 1.72, .66, 2),
    "gas": ("可燃气体", "%LEL", [], .67, .4, 2),
}
for key, label in (("main", "主电源"), ("backup", "备用电源")):
    for phase in "ABC":
        TYPES[key + phase] = (label + " " + phase + " 相", "V", [], 221.3, 2.64, 1)

MINUTE = 60_000
DAY = 1440 * MINUTE


def _schedule(zone, kind):
    # All event times and chart samples are derived from the same gateway clock.
    index = tuple(CAMERAS).index(zone)
    if kind == "door":
        return 179 * MINUTE, (index * 11 + 4) * MINUTE, 184_000, 1, "attention", "防火门开启"
    if kind == "lead":
        return 6 * 60 * MINUTE, 74 * MINUTE, 111_000, 1, "record", "泵组巡检运行"
    if kind == "source":
        return 12 * 60 * MINUTE, 174 * MINUTE, 148_000, 1, "attention", "消防备电投入"
    if kind == "manual" and zone == "supply":
        return DAY, 768 * MINUTE, 123_000, None, "fault", "手报回路通信故障"
    if kind == "smoke" and zone == "pump":
        return DAY, 992 * MINUTE, 118_000, 1, "alarm", "感烟探测器火警"
    return None


def _sample(zone, kind, at):
    schedule = _schedule(zone, kind)
    if schedule:
        period, offset, duration, value, level, _ = schedule
        if (at - offset) % period < duration:
            return value, "normal" if level == "record" else level
    _, _, _, center, spread, digits = TYPES[kind]
    if spread:
        phase = tuple(CAMERAS).index(zone) * 3.632 + tuple(TYPES).index(kind) * 2.614
        center += spread * (.65 * math.sin(at / 236417 + phase) + .25 * math.cos(at / 44973 - phase)
                            + .1 * math.sin(at / 19759 + phase))
        center = round(center, digits)
    return center, "normal"


def _events(zone, kind, at):
    entry = _schedule(zone, kind)
    if not entry:
        return
    period, offset, duration, _, level, title = entry
    end = at - (at - offset) % period
    for start in range(end, at - DAY, -period):
        yield dict(id=f"{zone}-{kind}-{start}", point=f"{zone}.{kind}", camera=zone,
                   zone=CAMERAS[zone][0], title=title, level=level, time=start,
                   endedAt=start + duration if start + duration <= at else None)


def _fire(zones, at, target, minutes):
    sensors, events, trend = [], [], None
    for zone in zones:
        standard = () if zone in ("bay", "solar") else ("smoke", "heat", "manual", "door")
        for kind in standard + SPECIAL.get(zone, ()):
            label, unit, states = TYPES[kind][:3]
            point = f"{zone}.{kind}"
            value, state = _sample(zone, kind, at)
            sensors.append(dict(id=point, zone=CAMERAS[zone][0], camera=zone, name=label, kind=kind,
                                unit=unit, labels=states, value=value, state=state, time=at))
            events.extend(_events(zone, kind, at))
            if target == point:
                step = minutes * MINUTE // 180
                timeline = set(range(at - minutes * MINUTE, at + 1, step))
                # Short pulses must survive decimation, including the transition back.
                for event in _events(zone, kind, at):
                    for edge in (event["time"], event["endedAt"]):
                        if edge and edge > at - minutes * MINUTE:
                            timeline.update((edge - 1, edge))
                trend = dict(id=point, minutes=minutes, samples=[
                    [t, *_sample(zone, kind, t)] for t in sorted(timeline)])
    events.sort(key=lambda event: event["time"], reverse=True)
    return dict(sensors=sensors, events=events, trend=trend)

@lru_cache(maxsize=len(CAMERAS))
def _clip(code):
    # Only constants from CAMERAS reach this path.
    return json.loads(Path(__file__).with_name("patrol").joinpath(code + ".json").read_text("utf-8"))


def _video(zones, at, target, *, vision, bindings):
    cameras, events, track = [], [], None
    for zone in zones:
        place, name, devices = CAMERAS[zone]
        index = tuple(CAMERAS).index(zone)
        if bindings and zone in ("solar", "inverter", "storage", "rack"):
            devices = tuple(b["deviceId"] for b in bindings)
        data = _clip(zone)
        offset = (index * 3257) % 12000
        cameras.append(dict(id=zone, name=name, zone=place, devices=devices, source="model",
                            state="normal", time=at, offset=offset, width=data["width"], height=data["height"],
                            fps=data["fps"], frames=data["frames"], classes=list(data["tracks"]) if vision else []))
        layer = data.get("recognition") if vision else None
        if layer:
            cameras[-1]["detector"] = dict(name=layer["name"], kind=layer["kind"], minScore=layer["minScore"],
                                            hitFrames=sum(map(bool, layer["frames"])))
        if target == zone and vision:
            track = dict(camera=zone, **data)
        category = "person" if "person" in data["tracks"] else "rover"
        # The event references a frame in the middle of a crossing, not the
        # beginning of an arbitrary clip. Stagger routine inspection records.
        period = (index + 5) * 12000
        when = at - (at + offset - 6000) % period
        # Only a real detector output on the exact event frame has a score.
        # Geometry tracks, e.g. an inspection cart, never inherit a score.
        frame = data["fps"] * 6
        score = (max((row[4] for row in layer["frames"][frame]), default=None)
                 if layer and layer["kind"] == category else None)
        for t in range(when, when - 3 * period, -period):
            events.append(dict(id=f"{zone}-{t}", time=t, camera=zone, zone=place,
                               kind=category, title="人员巡检" if category == "person" else "巡检车通过",
                               **({"score": score / 10000} if score is not None else {})))
    events.sort(key=lambda item: item["time"], reverse=True)
    return dict(cameras=cameras, events=events, track=track)


def inspect_source(gateway, message):
    if gateway.mode != "simulation" or not gateway.publisher:
        raise ValueError
    gateway.validate_request(message, edge=True)
    query = message["action"]
    if not isinstance(query, dict) or set(query) != {"view", "profile", "index", "total", "focus", "minutes"}:
        raise ValueError
    view, profile, index, total, focus, minutes = (query[k] for k in (
        "view", "profile", "index", "total", "focus", "minutes"))
    if (view not in ("fire", "video", "vision") or not isinstance(profile, str) or profile not in PROFILES
            or type(index) is not int or type(total) is not int or not 0 <= index < total <= 64
            or not isinstance(focus, str) or len(focus) > 64 or type(minutes) is not int
            or minutes not in (30, 360, 1440)):
        raise ValueError
    with gateway.edge_lock:
        now = message["timestamp"]
        gateway.edge_nonces = {key: at for key, at in gateway.edge_nonces.items() if at >= now - 4000}
        if message["nonce"] in gateway.edge_nonces or len(gateway.edge_nonces) >= 2048:
            raise ValueError
        gateway.edge_nonces[message["nonce"]] = now
    with gateway.publisher.stats_lock:
        at = gateway.publisher.last_delivered
        available = (at is not None and gateway.publisher.scenario != "offline" and not gateway.publisher.paused
                     and not gateway.publisher.awaiting_live and not gateway.publisher.stopping)
    payload = None
    if available and -2000 <= now - at < 8000:
        zones = PROFILES[profile][index::total]
        payload = (_fire(zones, at, focus, minutes) if view == "fire" else
                   _video(zones, at, focus, vision=view == "vision", bindings=gateway.bindings))
    return dict(gatewayId=gateway.instance_id, customerId=gateway.customer_id,
                view=view, sentAt=at, payload=payload)

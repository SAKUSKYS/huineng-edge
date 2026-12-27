"""Project device instances share a model, never a stream or a measurement ID."""

from hashlib import sha256
import json
import re

from gateway.model import ADDITIONAL_MEASURES, DEVICE_NAMES, LEGACY_DEVICE_NAMES, POINT_IDS


# The first units retain their original identifiers, including in existing databases.
CONVERTERS = {"pv1": "solar-inverter", "ess1": "battery-storage"}
PROFILES = {"solar": "pv1", "storage": "ess1"}
DISTRIBUTION_MODEL = "distribution-meter"
MAX_FIELD_POINTS = 320
MAX_FIELD_BYTES = 32 * 1024


def queue_route(bindings):
    """Names, order and display parameters do not change point ownership."""
    if not bindings:
        return None
    route = sorted((b["deviceId"], b["model"], b["address"]) for b in bindings)
    return "bound:" + sha256(json.dumps(route).encode()).hexdigest()


def template_id(device_id):
    if isinstance(device_id, str):
        if device_id in DEVICE_NAMES:
            return device_id
        match = re.fullmatch(r"(pv|ess)[1-9][0-9]{0,4}", device_id)
        if match:
            return match[1] + "1"
    raise ValueError("未知的设备实例编号")


def device_name(device_id):
    model = template_id(device_id)
    if device_id in DEVICE_NAMES:
        return DEVICE_NAMES[device_id]
    return device_id[len(model) - 1:] + " 号" + ("逆变器" if model == "pv1" else "储能系统")


def point_ids(devices):
    points = []
    for device in devices:
        model = template_id(device)
        if model in CONVERTERS:
            points.extend(f"{device}.{name}" for name in ADDITIONAL_MEASURES[model])
        else:
            points.extend(point for point in POINT_IDS if point.startswith(device + "."))
    return tuple(points)


def _label(value):
    return isinstance(value, str) and value.isprintable() and value == value.strip() and 0 < len(value) <= 80


def validate_inventory(inv, profile=None):
    required = {"siteId", "name", "devices", "excludePoints"}
    if (not isinstance(inv, dict) or set(inv) not in (required, required | {"bindings"})
            or not all(_label(inv[key]) for key in ("siteId", "name"))):
        raise ValueError("请指定监测站点、设备和测点范围")
    devices, excluded = inv["devices"], inv["excludePoints"]
    if (not isinstance(devices, list) or not devices or not all(isinstance(d, str) for d in devices)
            or len(devices) != len(set(devices))):
        raise ValueError("项目设备编号不能为空或重复")
    for device in devices:
        model = template_id(device)
        if ((profile in PROFILES and model != PROFILES[profile])
                or (profile == "distribution" and model not in LEGACY_DEVICE_NAMES)):
            raise ValueError("专业站设备范围与所属业务不匹配")
    known = set(point_ids(devices))
    if (not isinstance(excluded, list) or any(not isinstance(p, str) or p not in known for p in excluded)
            or len(set(excluded)) != len(excluded)):
        raise ValueError("项目范围 excludePoints 中有未知或重复项")
    if {p.split(".")[0] for p in known.difference(excluded)} != set(devices):
        raise ValueError("每台设备至少需要一个已启用的测点")
    if "bindings" not in inv:
        return
    bindings = inv["bindings"]
    if not isinstance(bindings, list) or len(bindings) != len(devices):
        raise ValueError("每个设备实例须指定唯一采集网关和地址")
    assigned, addresses = set(), set()
    distribution = all(d in LEGACY_DEVICE_NAMES for d in devices)
    for item in bindings:
        labels = {"deviceId", "model", "gatewayId", "address", "name"}
        required = labels if distribution else labels | {"ratedKw"}
        optional = {"ratedKw"} if distribution else {"dcKwp"}
        if (not isinstance(item, dict) or set(item) not in (required, required | optional)
                or not all(_label(item[key]) for key in labels)
                or not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", item["gatewayId"])
                or not re.fullmatch(r"[A-Za-z0-9_.-]{1,48}", item["address"])):
            raise ValueError("无效的设备实例或采集地址")
        device = item["deviceId"]
        address = (item["gatewayId"], item["address"])
        if (device not in devices or device in assigned or address in addresses
                or item["model"] != (DISTRIBUTION_MODEL if distribution else CONVERTERS.get(template_id(device)))):
            raise ValueError("设备型号不匹配、重复绑定或同一网关地址冲突")
        for key in ("ratedKw", "dcKwp"):
            if key in item and (type(item[key]) not in (int, float) or not 0 < item[key] <= 1e6):
                raise ValueError("设备额定功率和组件容量须为正数")
        if "dcKwp" in item and item["model"] != "solar-inverter":
            raise ValueError("储能设备不适用光伏组件容量")
        assigned.add(device)
        addresses.add(address)


def field_bindings(rows, gateway_id):
    """Validate one field channel without importing other channels' device lists."""
    if not isinstance(rows, (list, tuple)) or not rows or not all(isinstance(b, dict) for b in rows):
        raise ValueError("现场设备绑定须为非空列表。")
    devices = [b.get("deviceId") for b in rows]
    validate_inventory(dict(siteId=gateway_id, name=gateway_id, devices=devices,
                            bindings=list(rows), excludePoints=[]))
    if any(b["gatewayId"] != gateway_id for b in rows):
        raise ValueError("现场设备绑定与网关编号不一致。")
    if len({b["model"] for b in rows}) != 1:
        raise ValueError("同一专业站通道不能混用配电、光伏和储能设备。")
    if len(point_ids(devices)) > MAX_FIELD_POINTS:
        raise ValueError(f"每个现场通道最多 {MAX_FIELD_POINTS} 个测点，请拆分网关。")
    return tuple(dict(b) for b in rows)


def instance_bindings(inv, gateway_ids):
    """Resolve single-channel defaults, requiring explicit routing on multiple channels."""
    bindings = inv.get("bindings")
    if bindings is None:
        if len(gateway_ids) != 1:
            raise ValueError("多网关站点须为每台设备显式绑定采集网关")
        bindings = []
        for device in inv["devices"]:
            model = template_id(device)
            if model not in CONVERTERS:
                raise ValueError("分通道配电站须显式指定设备绑定")
            item = dict(deviceId=device, model=CONVERTERS[model], gatewayId=gateway_ids[0],
                        name=device_name(device), address=device, ratedKw=350 if model == "pv1" else 80)
            if model == "pv1":
                item["dcKwp"] = 410
            bindings.append(item)
    if {b["gatewayId"] for b in bindings} != set(gateway_ids):
        raise ValueError("项目中的网关绑定与部署清单不一致")
    return {gw: [b for b in bindings if b["gatewayId"] == gw] for gw in gateway_ids}

"""Versioned calibration of local simulation points only. No external device writes."""

from contextlib import closing
from decimal import Decimal
from hashlib import sha256
from pathlib import Path
import re
import sqlite3
import zlib

from gateway.local_controls import control_db, switch_state
from gateway.model import MEASURES, POINT_IDS
from gateway.protocol import MAX_BATCH_BYTES, decode, encode


TABLE_PATH = "/internal/point-table"
TABLE_MAX_REPLY = 64 * 1024
MAX_VERSION = 2**53 - 1
# Exclude switches, power balance inputs and values changed by circuit controls.
EDITABLE = tuple(p for p in POINT_IDS if p.endswith(".temp") or p in {
    "pv1.panel", "in1.u", "pv1.u", "ess1.u", "hv-pt.uab", "hv-pt.ubc", "hv-pt.uca",
    "in1.f", "hv-pt.f", "pv1.f", "ess1.f",
})
COMMON = {"action", "expectedVersion", "requestId", "actor", "note"}


class TableError(ValueError):
    def __init__(self, message, status=400):
        super().__init__(message)
        self.status = status


def model_signature(points):
    """Stable for a device's ordered point definitions, independent of calibration."""
    definitions = [{k: p[k] for k in ("pointId", "name", "unit", "editable")} for p in points]
    return sha256(encode(definitions)).hexdigest()[:12]


def _schemas(entries):
    devices = sorted({e["pointId"].split(".")[0] for e in entries})
    groups = {device: [] for device in devices}
    for point in POINT_IDS:
        device, measure = point.split(".")
        if device in groups:
            name, unit = MEASURES[measure]
            groups[device].append(dict(pointId=point, name=name, unit=unit, editable=point in EDITABLE))
    return {device: model_signature(points) for device, points in groups.items()}


def read_simulator_settings(path, gateway_id, customer_id):
    """Read-only deployment guard. Never create a missing simulator database."""
    path = Path(path)
    try:
        path.stat()
    except FileNotFoundError:
        return frozenset(), frozenset()
    except OSError:
        raise ValueError("未能检查本地仿真配置。") from None
    try:
        with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=.5)) as db:
            db.execute("BEGIN")
            if db.execute("SELECT gateway,customer FROM simulator_owner").fetchone() != (gateway_id, customer_id):
                raise ValueError("本地仿真配置与网关或项目不匹配。")
            opened, _ = switch_state(db)
            return opened, frozenset(e["pointId"] for e in _read(db)["entries"])
    except (sqlite3.Error, OSError, TypeError, KeyError, OverflowError, RecursionError):
        raise ValueError("未能读取本地仿真配置，请检查数据库。") from None


def has_versioned_backlog(path, gateway_id, customer_id):
    """Older receivers reject the version field even on a rollback to the original values."""
    path = Path(path)
    if not path.is_file():
        return False
    try:
        with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=.5)) as db:
            db.execute("BEGIN")
            if db.execute("SELECT gateway,customer FROM edge_state").fetchone() != (gateway_id, customer_id):
                raise ValueError("采集缓存与网关或项目不匹配。")
            for (body,) in db.execute("SELECT body FROM edge_frames ORDER BY at DESC"):
                decoder = zlib.decompressobj()
                raw = decoder.decompress(body, MAX_BATCH_BYTES + 1)
                if not decoder.eof or len(raw) > MAX_BATCH_BYTES:
                    raise ValueError("采集缓存中的帧大小或格式异常。")
                if b'"pointTableVersion"' in raw:
                    return True
        return False
    except (sqlite3.Error, OSError, TypeError, zlib.error):
        raise ValueError("无法核对仿真采集缓存，请检查数据库。") from None


def _number(value, low, high):
    if (type(value) not in (float, int) or not low <= value <= high
            or Decimal(str(value)).normalize().as_tuple().exponent < -6):
        raise TableError("倍率须在 0.5 至 2 之间，偏移须在 -2 至 2 之间，最多保留六位小数。")
    return float(value) or 0.0


def _version(value):
    return type(value) is int and 0 <= value <= MAX_VERSION


def _entries(entries, *, historical=False):
    if not isinstance(entries, list) or len(entries) > 16:
        raise TableError("点表最多可设置 16 个测点。")
    unique = {}
    for entry in entries:
        if not isinstance(entry, dict) or entry.keys() != {"pointId", "scale", "offset"}:
            raise TableError("点表设置字段不正确。")
        point = entry["pointId"]
        if (not isinstance(point, str) or point in unique
                or not re.fullmatch(r"[a-z0-9-]+\.[a-z0-9]+", point)
                or not historical and point not in EDITABLE):
            raise TableError("存在不支持的测点或重复测点。")
        unique[point] = dict(pointId=point, scale=_number(entry["scale"], .5, 2),
                             offset=_number(entry["offset"], -2, 2))
    return [unique[p] for p in sorted(unique)]


def _string(value, minimum, limit):
    return isinstance(value, str) and value.isprintable() and minimum <= len(value.strip()) <= limit


def _command(command, *, historical=False):
    if not isinstance(command, dict):
        raise TableError("请提交有效的点表操作。")
    action = command.get("action")
    if (action not in ("publish", "rollback") or command.keys() !=
            COMMON | ({"entries"} if action == "publish" else {"version"})):
        raise TableError("点表操作或字段不正确。")
    if (not _version(command["expectedVersion"]) or not isinstance(command["requestId"], str)
            or not re.fullmatch("[0-9a-f]{32}", command["requestId"])
            or not _string(command["actor"], 1, 64) or not _string(command["note"], 0, 120)):
        raise TableError("操作编号、当前版本、操作人或备注无效。")
    normalized = dict(action=action, expectedVersion=command["expectedVersion"],
                      requestId=command["requestId"], actor=command["actor"].strip(),
                      note=command["note"].strip())
    if action == "publish":
        normalized["entries"] = _entries(command["entries"], historical=historical)
    elif not _version(command["version"]):
        raise TableError("回退版本无效。")
    else:
        normalized["version"] = command["version"]
    return normalized


def _compatible(row):
    return (all(e["pointId"] in EDITABLE for e in row["entries"])
            and row["schemas"] == _schemas(row["entries"]))


def _read(db):
    history = []
    for version, at, raw, snapshot in db.execute("""
        SELECT version,at,command,snapshot FROM simulator_table ORDER BY version DESC LIMIT 10
    """):
        command = _command(decode(raw), historical=True)
        frozen = decode(snapshot)
        entries = _entries(frozen["entries"], historical=True)
        if (not _version(version) or version != command["expectedVersion"] + 1
                or entries != command.get("entries", entries)):
            raise TableError("历史点表版本或内容异常。", 409)
        history.append(dict(version=version, at=at, actor=command["actor"], note=command["note"],
                            action=command["action"], requestId=command["requestId"],
                            restoredFrom=command.get("version"), entries=entries, schemas=frozen.get("schemas", {})))
    state = dict(ok=True, version=history[0]["version"] if history else 0,
                 entries=history[0]["entries"] if history else [], history=history, editable=list(EDITABLE))
    if history and not _compatible(history[0]):
        state["conflict"] = "点表与当前设备模型不匹配，已暂停换算。请重新发布或回退到兼容版本。"
    return state


class PointTable:
    """Command execution and sampling share the publisher's sample lock."""

    def __init__(self, path, gateway_id, customer_id):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.owner = gateway_id, customer_id
        with control_db(self.path, *self.owner) as db:
            db.execute("""CREATE TABLE IF NOT EXISTS simulator_table(
                version INTEGER PRIMARY KEY, at INTEGER NOT NULL, request_id TEXT NOT NULL UNIQUE,
                command BLOB NOT NULL, snapshot BLOB NOT NULL)""")
            self._install(_read(db))

    def _install(self, state):
        # A model conflict suspends the transforms, but does not erase the
        # configured version. Export the pair atomically to the status reader.
        self.configured = (state["version"], bool(state.get("conflict")))
        if state.get("conflict"):
            self.version = 0
            self.transforms = ()
            return
        self.version = state["version"]
        self.transforms = tuple((e["pointId"], e["scale"], e["offset"]) for e in state["entries"])

    def apply(self, values):
        for point, scale, offset in self.transforms:
            values[point] = round(values[point] * scale + offset, 6)

    def execute(self, command, now):
        try:
            with control_db(self.path, *self.owner) as db:
                state = _read(db)
                if command != {"action": "status"}:
                    command = _command(command)
                    prior = db.execute("SELECT command FROM simulator_table WHERE request_id=?",
                                       (command["requestId"],)).fetchone()
                    if prior:
                        if prior[0] != encode(command):
                            raise TableError("该操作编号已用于其他点表变更。", 409)
                    else:
                        self._change(db, command, now, state)
                        state = _read(db)
        except TableError as exc:
            return dict(ok=False, status=exc.status, error=str(exc))
        # Install only after SQLite confirms the commit. A failed write must
        # not affect future samples or the version on an already queued frame.
        self._install(state)
        return state

    @staticmethod
    def _change(db, command, now, state):
        current = state["version"]
        if command["expectedVersion"] != current or current >= MAX_VERSION:
            raise TableError("点表版本冲突，请刷新后重试。", 409)
        if command["action"] == "publish":
            entries = command["entries"]
        else:
            version = command["version"]
            if version == current:
                raise TableError("当前已是该点表版本。", 409)
            snapshots = {item["version"]: item for item in state["history"]}
            if version != 0 and version not in snapshots:
                raise TableError("仅可回退到初始点表或最近十个版本。", 404)
            if version and not _compatible(snapshots[version]):
                raise TableError("该版本与当前设备模型不匹配，请重新发布。", 409)
            entries = snapshots[version]["entries"] if version else []
        db.execute("INSERT INTO simulator_table VALUES(?,?,?,?,?)",
                   (current + 1, now, command["requestId"], encode(command),
                    encode(dict(entries=entries, schemas=_schemas(entries)))))


def validate_table_reply(data):
    """Check the signed payload before exposing it to a station API."""
    if data.get("ok") is False:
        if (data.keys() != {"ok", "status", "error"} or type(data["status"]) is not int
                or data["status"] not in (400, 404, 409) or not _string(data["error"], 1, 120)):
            raise ValueError
        return
    if (data.keys() - {"conflict"} != {"ok", "version", "entries", "history", "editable"}
            or data["ok"] is not True or "conflict" in data and not _string(data["conflict"], 1, 120)
            or not _version(data["version"]) or data["editable"] != list(EDITABLE)
            or not isinstance(data["history"], list) or len(data["history"]) != min(data["version"], 10)):
        raise ValueError
    for index, record in enumerate(data["history"]):
        if (not isinstance(record, dict) or record.keys() != {"version", "at", "actor", "note", "action",
                "requestId", "restoredFrom", "entries", "schemas"} or not _version(record["version"])
                or record["version"] != data["version"] - index or type(record["at"]) is not int
                or record["at"] <= 0 or not isinstance(record["requestId"], str)
                or not re.fullmatch("[0-9a-f]{32}", record["requestId"])
                or not _string(record["actor"], 1, 64) or not _string(record["note"], 0, 120)
                or record["action"] not in ("publish", "rollback")
                or _entries(record["entries"], historical=True) != record["entries"]
                or not isinstance(record["schemas"], dict)
                or record["schemas"].keys() - {e["pointId"].split(".")[0] for e in record["entries"]}
                or not all(isinstance(s, str) and re.fullmatch("[a-f0-9]{12}", s)
                           for s in record["schemas"].values())):
            raise ValueError
        restored = record["restoredFrom"]
        if record["action"] == "rollback":
            if not _version(restored) or restored >= record["version"] - 1:
                raise ValueError
        elif restored is not None:
            raise ValueError
    if _entries(data["entries"], historical=True) != (data["history"][0]["entries"] if data["history"] else []):
        raise ValueError

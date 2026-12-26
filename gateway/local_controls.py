"""Local simulator only. No industrial protocol or field device commands."""

from collections import deque
from contextlib import closing, contextmanager
from math import sqrt
from pathlib import Path
import re
import sqlite3

from gateway.model import _imbalance

CONTROL_PATH = "/internal/simulation-switch"
SWITCH_POINTS = frozenset({"out1.s", "out2.s", "out3.s"})
COMMAND_FIELDS = {"requestId", "pointId", "expected", "target", "sampleTime", "expiresAt"}
MAX_AGE = 8000


def validate_control(command):
    if (not isinstance(command, dict) or command.keys() != COMMAND_FIELDS
            or not isinstance(command["requestId"], str)
            or not re.fullmatch("[0-9a-f]{32}", command["requestId"])
            or not isinstance(command["pointId"], str) or command["pointId"] not in SWITCH_POINTS
            or any(type(command[k]) is not int for k in ("expected", "target", "sampleTime", "expiresAt"))
            or {command["expected"], command["target"]} != {0, 1}
            or not 0 < command["sampleTime"] < command["expiresAt"] <= 2**53 - 1
            or command["expiresAt"] - command["sampleTime"] > 30_000):
        raise ValueError


def disconnect_loads(values, opened):
    """Update only the open load circuits and upstream meters. Keep other branches untouched."""
    if not opened:
        return
    for point in opened:
        device = point.split(".")[0]
        for measure in ("s", "i", "ia", "ib", "ic", "p", "q", "pf", "kva", "f", "ua", "ub", "uc",
                        "vab", "vbc", "vca", "thdu", "thdi", "unbu", "unbi"):
            values[f"{device}.{measure}"] = 0
    if "out1.s" in opened:
        values["out1.rpm"] = values["out1.torque"] = values["out1.vibration"] = 0
    if "out2.s" in opened:
        values["out2.dimming"] = 0
        values["out2.lux"] = round(0.15 * values["pv1.irr"])
    if "out3.s" in opened:
        values["out3.flow"] = 0
        values["out3.ret"] = values["out3.supply"]

    for measure in ("i", "ia", "ib", "ic", "p"):
        values[f"in1.{measure}"] = round(sum(values[f"out{n}.{measure}"] for n in (1, 2, 3)), 1)
    apparent = sqrt(3) * values["in1.u"] * values["in1.i"] / 1000
    power = values["in1.p"]
    values["in1.kva"] = round(apparent, 3)
    values["in1.q"] = round(sqrt(max(0, apparent ** 2 - power ** 2)), 3)
    values["in1.pf"] = round(power / apparent, 3) if apparent else 0
    values["in1.unbi"] = _imbalance([values[f"in1.i{phase}"] for phase in "abc"])
    for feeder in ("hv-in", "hv-t1"):
        for measure in ("i", "ia", "ib", "ic"):
            values[f"{feeder}.{measure}"] = round(0.04 * values[f"in1.{measure}"], 2)
        for measure in ("p", "q", "pf", "kva"):
            values[f"{feeder}.{measure}"] = values[f"in1.{measure}"]


@contextmanager
def control_db(path, gateway_id, customer_id):
    """Use a short-lived connection so a worker never shares a handle with a sampler."""
    with closing(sqlite3.connect(path, timeout=0.5)) as db, db:
        db.execute("BEGIN IMMEDIATE")
        db.execute("""CREATE TABLE IF NOT EXISTS simulator_owner(
                       id INTEGER PRIMARY KEY CHECK(id=1), gateway TEXT NOT NULL, customer TEXT NOT NULL)""")
        db.execute("INSERT OR IGNORE INTO simulator_owner VALUES(1,?,?)", (gateway_id, customer_id))
        if db.execute("SELECT gateway,customer FROM simulator_owner").fetchone() != (gateway_id, customer_id):
            raise ValueError("本地仿真配置与网关或项目不匹配。")
        yield db


def switch_state(db):
    changed = {}
    opened = set()
    for point in SWITCH_POINTS:
        last = db.execute("""SELECT target,accepted FROM simulator_switch
                             WHERE point=? AND accepted IS NOT NULL
                             ORDER BY accepted DESC LIMIT 1""", (point,)).fetchone()
        if last:
            if last[0] not in (0, 1) or type(last[1]) is not int or last[1] <= 0:
                raise ValueError("本地仿真开关状态无效。")
            changed[point] = last[1]
            if last[0] == 0:
                opened.add(point)
    return frozenset(opened), changed


class LocalControls:
    """All calls are serialized by the owning publisher's sample lock."""

    def __init__(self, path, gateway_id, customer_id):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.owner = gateway_id, customer_id
        self.recent = deque(maxlen=MAX_AGE)
        with control_db(self.path, *self.owner) as db:
            db.execute("""CREATE TABLE IF NOT EXISTS simulator_switch(
                id TEXT PRIMARY KEY, point TEXT NOT NULL, expected INTEGER NOT NULL,
                target INTEGER NOT NULL, sample INTEGER NOT NULL, expires INTEGER NOT NULL,
                accepted INTEGER, reason TEXT NOT NULL)""")
            db.execute("""CREATE INDEX IF NOT EXISTS simulator_switch_state ON simulator_switch(point,accepted)
                          WHERE accepted IS NOT NULL""")
            self.opened, self.changed = switch_state(db)

    def remember(self, at, scenario):
        while self.recent and self.recent[0] <= at - MAX_AGE:
            self.recent.popleft()
        if scenario != "normal":
            self.recent.clear()
        else:
            self.recent.append(at)

    def _reason(self, command, publisher, now):
        point, sample = command["pointId"], command["sampleTime"]
        if now >= command["expiresAt"] or not 0 < now - sample < MAX_AGE:
            return "控制指令或采样已过期，请刷新状态。"
        if publisher.scenario != "normal":
            return "仅正常仿真场景允许分合闸。"
        if publisher.paused or publisher.stopping or publisher.awaiting_live:
            return "推送链路不可用，请等待恢复。"
        if sample not in self.recent or not publisher.last_delivered or sample > publisher.last_delivered:
            return "网关未确认该次采样，请刷新状态。"
        if sample <= self.changed.get(point, 0) or command["expected"] != int(point not in self.opened):
            return "开关状态已变化，请刷新状态。"
        return ""

    def execute(self, command, publisher, clock):
        validate_control(command)
        request_id, point = command["requestId"], command["pointId"]
        args = (point, command["expected"], command["target"], command["sampleTime"], command["expiresAt"])
        with control_db(self.path, *self.owner) as db:
            row = db.execute("""SELECT point,expected,target,sample,expires,accepted,reason
                                FROM simulator_switch WHERE id=?""", (request_id,)).fetchone()
            if row:
                accepted, reason = row[-2:] if row[:5] == args else (None, "控制编号已用于其他指令。")
                return dict(requestId=request_id, accepted=accepted is not None, acceptedAt=accepted, reason=reason)
            now = clock()
            reason = self._reason(command, publisher, now)
            accepted = None if reason else now
            db.execute("INSERT INTO simulator_switch VALUES(?,?,?,?,?,?,?,?)",
                       (request_id, *args, accepted, reason))
        if accepted is not None:
            self.changed[point] = accepted
            self.opened = self.opened - {point} if command["target"] else self.opened | {point}
            publisher.wake.set()
        return dict(requestId=request_id, accepted=accepted is not None, acceptedAt=accepted, reason=reason)

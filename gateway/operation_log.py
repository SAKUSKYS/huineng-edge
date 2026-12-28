"""Read signed operation receipts and spool them locally, outside the acquisition path."""

import argparse
from contextlib import closing, contextmanager
from dataclasses import dataclass, field
from datetime import datetime
import json
import os
from pathlib import Path
import re
from secrets import token_hex, token_urlsafe
import sqlite3
import sys
from threading import Event, Thread

from gateway.client import GatewayUnavailable
from gateway.operation_printer import print_record, PrinterUnavailable
from gateway.protocol import decode, encode, key_bytes, now_ms
from gateway.transport import Receiver
from service_health import validate_instance_id


ENDPOINT = "/internal/operation-receipts"
FIELDS = {"site", "gatewayId", "requestId", "pointId", "device", "operator", "reason",
          "expected", "target", "status", "time", "detail"}
MAX_QUEUE = 5000
MAX_SEQ = 2**63 - 1


@dataclass(frozen=True)
class PrintConfig:
    customer: str
    gateway: str
    receiver: Receiver
    path: Path
    printer: str
    key: bytes = field(repr=False)


def load_print_config(path, *, owner=None):
    path = Path(path).resolve()
    with path.open("rb") as source:
        raw = source.read(8193)
    try:
        data = decode(raw.removeprefix(b"\xef\xbb\xbf"))
        required = {"customerId", "gatewayId", "receiverUrl", "printKey", "printer"}
        if len(raw) > 8192 or not required <= data.keys() <= required | {"caFile"}:
            raise ValueError
        customer = validate_instance_id(data["customerId"])
        gateway = validate_instance_id(data["gatewayId"])
        key = key_bytes(data["printKey"])
        name = data["printer"]
        if not isinstance(name, str) or len(name) > 128 or not name.isprintable() or name != name.strip():
            raise ValueError
        ca = data.get("caFile")
        if "caFile" in data and (not isinstance(ca, str) or not ca.strip() or "\0" in ca):
            raise ValueError
        receiver = Receiver(data["receiverUrl"], str(path.parent / ca) if ca else None)
    except (TypeError, ValueError, RecursionError):
        raise ValueError("请检查打印配置、接收地址、证书和独立打印凭证。") from None
    if owner and ((customer, gateway, receiver.url) != (owner.customer_id, owner.gateway_id, owner.receiver.url)
                  or data["printKey"] in (owner.secret, owner.ingest_token)):
        raise ValueError("打印配置须匹配本站网关和接收地址，并使用独立凭证。")
    queue = path.parent / ".runtime" / (path.name + ".jobs.sqlite3")
    return PrintConfig(customer, gateway, receiver, queue, name, key)


def _validate(reply, request):
    echo = {"customerId", "gatewayId", "nonce", "sentAt"}
    after = request["after"]
    if (not isinstance(reply, dict) or reply.keys() != echo | {"records", "next"}
            or type(reply["sentAt"]) is not int or any(reply[k] != request[k] for k in echo)
            or type(reply["next"]) is not int or not 0 <= reply["next"] <= MAX_SEQ
            or not isinstance(reply["records"], list) or len(reply["records"]) > 20
            or (after is None and reply["records"])):
        raise ValueError
    for record in reply["records"]:
        if (not isinstance(record, dict) or record.keys() != FIELDS | {"seq"}
                or type(record["seq"]) is not int or not after < record["seq"] <= MAX_SEQ
                or any(not isinstance(record[k], str) or len(record[k]) > 128 or not record[k].isprintable()
                       for k in FIELDS)
                or record["gatewayId"] != request["gatewayId"]
                or not re.fullmatch("[0-9a-f]{32}", record["requestId"])):
            raise ValueError
        after = record["seq"]
    if after is not None and reply["next"] != after:
        raise ValueError


def fetch_receipts(cfg, after):
    request = dict(customerId=cfg.customer, gatewayId=cfg.gateway, sentAt=now_ms(),
                   nonce=token_hex(16), after=after, purpose="operation-receipts")
    try:
        reply = cfg.receiver.post(ENDPOINT, cfg.key, request)
    except GatewayUnavailable as exc:
        # Preserve the transport diagnostics but distinguish the read-only credential.
        raise GatewayUnavailable(str(exc).replace("网关密钥", "打印凭证和站点范围")) from None
    try:
        _validate(reply, request)
    except ValueError:
        raise GatewayUnavailable("回执与打印请求不匹配，未更新打印进度。") from None
    return reply


class OperationLog:
    """Exactly one poller and one print worker per queue. No spooler calls inside transactions."""

    def __init__(self, config):
        self.config = config
        self.stop_event = Event()
        self.work = Event()
        self.threads = []
        self.lock = None
        self.sync_error = None
        self.spool_error = None
        self.last_sync = None
        self.connected = False
        config.path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        with self._db() as db:
            db.executescript("""
                CREATE TABLE IF NOT EXISTS source(
                    id INTEGER PRIMARY KEY CHECK(id=1), customer TEXT, gateway TEXT, origin TEXT,
                    cursor INTEGER, synced INTEGER, submitted INTEGER);
                CREATE TABLE IF NOT EXISTS job(
                    seq INTEGER PRIMARY KEY, request TEXT UNIQUE, body BLOB, state TEXT,
                    attempts INTEGER DEFAULT 0, retry_at INTEGER DEFAULT 0);
            """)
            owner = (config.customer, config.gateway, config.receiver.url)
            db.execute("INSERT OR IGNORE INTO source(id,customer,gateway,origin) VALUES(1,?,?,?)", owner)
            if db.execute("SELECT customer,gateway,origin FROM source").fetchone() != owner:
                raise ValueError("打印队列与当前站点、网关或接收地址不匹配。")

    @contextmanager
    def _db(self):
        with closing(sqlite3.connect(self.config.path, timeout=2)) as db, db:
            yield db

    def sync(self):
        cfg = self.config
        with self._db() as db:
            after = db.execute("SELECT cursor FROM source").fetchone()[0]
            backlog = db.execute("SELECT count(*) FROM job WHERE state NOT IN ('submitted','skipped')").fetchone()[0]
        if backlog > MAX_QUEUE - 20:
            raise GatewayUnavailable("打印积压，请检查打印机和待核对记录。")
        reply = fetch_receipts(cfg, after)
        synced = now_ms()
        if after is not None and not reply["records"]:
            self.last_sync = synced
            return 0
        with self._db() as db:
            for record in reply["records"]:
                db.execute("INSERT INTO job(seq,request,body,state) VALUES(?,?,?,'pending')",
                           (record["seq"], record["requestId"], encode(record)))
            # Commit the cursor and the entire verified batch together, including first-use baseline.
            db.execute("UPDATE source SET cursor=?,synced=?", (reply["next"], synced))
        self.last_sync = synced
        if reply["records"]:
            self.work.set()
        return len(reply["records"])

    def submit_one(self):
        with self._db() as db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute("""SELECT seq,body,attempts,retry_at FROM job
                                WHERE state='pending' ORDER BY seq LIMIT 1""").fetchone()
            if not row or row[3] > now_ms():
                return False
            seq, raw, attempts, _ = row
            record = decode(raw)
            db.execute("UPDATE job SET state='submitting', attempts=attempts+1 WHERE seq=?", (seq,))
        try:
            print_record(record, self.config.printer)
        except PrinterUnavailable:
            delay = 1000 * min(300, 5 * 2**min(attempts, 6))
            with self._db() as db:
                db.execute("UPDATE job SET state='pending', retry_at=? WHERE seq=?", (now_ms() + delay, seq))
            return False
        except Exception:
            # A lost reply may mean a sheet is already in the physical printer.
            with self._db() as db:
                db.execute("UPDATE job SET state='review' WHERE seq=?", (seq,))
        else:
            with self._db() as db:
                self._finish(db, seq, "submitted")
                db.execute("UPDATE source SET submitted=?", (now_ms(),))
        return True

    @staticmethod
    def _finish(db, seq, state):
        # Retain only the local status list after submission. The project owns the full audit.
        record = decode(db.execute("SELECT body FROM job WHERE seq=?", (seq,)).fetchone()[0])
        summary = {k: record[k] for k in ("device", "time", "target", "status")}
        db.execute("UPDATE job SET state=?,body=? WHERE seq=?", (state, encode(summary), seq))
        db.execute("""DELETE FROM job WHERE seq IN (SELECT seq FROM job
                      WHERE state IN ('submitted','skipped') ORDER BY seq DESC LIMIT -1 OFFSET 200)""")

    def resolve(self, seq, retry):
        with self._db() as db:
            db.execute("BEGIN IMMEDIATE")
            if not db.execute("SELECT 1 FROM job WHERE seq=? AND state='review'", (seq,)).fetchone():
                raise ValueError("只可处理待核对的打印记录。")
            if retry:
                db.execute("UPDATE job SET state='pending',retry_at=0 WHERE seq=?", (seq,))
            else:
                self._finish(db, seq, "skipped")

    def status(self, *, all_review=False):
        with self._db() as db:
            synced, submitted = db.execute("SELECT synced,submitted FROM source").fetchone()
            counts = dict(db.execute("SELECT state,count(*) FROM job GROUP BY state"))
            retrying = db.execute("SELECT 1 FROM job WHERE state='pending' AND retry_at>0 LIMIT 1").fetchone()
            query = ("WHERE state='review' ORDER BY seq" if all_review else "ORDER BY seq DESC LIMIT 5")
            recent = []
            for seq, state, attempts, raw in db.execute("SELECT seq,state,attempts,body FROM job " + query):
                item = decode(raw)
                recent.append(dict(seq=seq, state=state, attempts=attempts,
                                   **{k: item[k] for k in ("device", "time", "target", "status")}))
        return dict(printer=self.config.printer or "系统默认打印机", connected=self.connected,
                    lastSyncAt=self.last_sync or synced, lastSubmittedAt=submitted,
                    pending=counts.get("pending", 0) + counts.get("submitting", 0),
                    review=counts.get("review", 0), recent=recent,
                    error=self.spool_error or self.sync_error or ("打印机未就绪，将自动重试。" if retrying else None))

    def _poll(self):
        while not self.stop_event.is_set():
            try:
                received = self.sync()
                self.connected, self.sync_error = True, None
                delay = 0.3 if received else 3
            except (GatewayUnavailable, ValueError, sqlite3.Error, OSError) as exc:
                self.connected = False
                self.sync_error = str(exc) if isinstance(exc, GatewayUnavailable) else "打印回执或本地队列异常。"
                delay = 10
            self.stop_event.wait(delay)

    def _spool(self):
        while not self.stop_event.is_set():
            self.work.clear()
            try:
                if self.submit_one():
                    continue
            except (sqlite3.Error, ValueError):
                self.spool_error = "打印队列异常，请检查磁盘并重启打印服务。"
                return
            self.work.wait(1)

    def start(self):
        if self.lock is not None or self.stop_event.is_set():
            raise ValueError("此打印服务无法重复启动。")
        # Hold a separate SQLite file exclusively for the process lifetime. This leaves
        # the job database available for status queries and explicit local review.
        lock = sqlite3.connect(str(self.config.path) + ".lock", timeout=0, check_same_thread=False)
        try:
            lock.execute("BEGIN EXCLUSIVE")
        except sqlite3.OperationalError:
            lock.close()
            raise ValueError("已有服务使用此打印队列。") from None
        self.lock = lock
        try:
            with self._db() as db:
                db.execute("UPDATE job SET state='review' WHERE state='submitting'")
            for task in (self._spool, self._poll):
                thread = Thread(target=task, daemon=True, name=task.__name__)
                thread.start()
                self.threads.append(thread)
        except BaseException:
            self.close()
            raise

    def close(self):
        self.stop_event.set()
        self.work.set()
        for thread in self.threads:
            thread.join()
        if self.lock is not None:
            self.lock.close()
            self.lock = None


def initialize(path):
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    data = dict(customerId="station-1", gatewayId="gw-1", receiverUrl="http://127.0.0.1:8765",
                printer="", printKey=token_urlsafe(32))
    with open(path, "x", encoding="utf-8", opener=lambda name, flags: os.open(name, flags, 0o600)) as stream:
        json.dump(data, stream, indent=2)
        stream.write("\n")


def main(argv=None):
    parser = argparse.ArgumentParser(description="汇能现场打印 · 远程操作记录")
    parser.add_argument("--config", type=Path, default=Path("deploy/operation-print.local.json"))
    actions = parser.add_mutually_exclusive_group()
    actions.add_argument("--init", action="store_true", help="生成独立打印配置，不覆盖已有文件")
    actions.add_argument("--check", action="store_true", help="仅验证站端回执，不出纸、不更新进度")
    actions.add_argument("--test-page", action="store_true", help="向所选打印机提交一张标记为校验页的纸单")
    actions.add_argument("--status", action="store_true", help="查看本地队列和待核对编号，不启动打印")
    actions.add_argument("--retry", type=int, metavar="SEQ", help="确认没有出纸后，重新排队指定的待核对记录")
    actions.add_argument("--skip", type=int, metavar="SEQ", help="已核对出纸，停止补印该记录")
    args = parser.parse_args(argv)
    try:
        if args.init:
            initialize(args.config)
            print("已生成独立打印配置。请核对站点、网关、接收地址、打印机和站端打印凭证。")
            return 0
        cfg = load_print_config(args.config)
        if args.check:
            fetch_receipts(cfg, None)
            print("打印回执验证通过，未提交打印任务。")
            return 0
        if args.test_page:
            at = datetime.now().astimezone().isoformat(" ", timespec="seconds")
            record = dict(site=cfg.customer, gatewayId=cfg.gateway, time=at,
                          reason="本机打印机校验，不涉及设备操作。", status="打印校验页")
            print_record(record, cfg.printer, test_page=True)
            print("校验页已提交至系统，请检查出纸。")
            return 0
        queue = OperationLog(cfg)
        if args.status:
            status = queue.status(all_review=True)
            print(f"{status['printer']} · 待打印 {status['pending']} · 待核对 {status['review']}")
            for item in status["recent"]:
                print(item["seq"], item["time"], item["device"], item["target"], item["status"])
            return 0
        if args.retry is not None or args.skip is not None:
            queue.resolve(args.retry if args.retry is not None else args.skip, args.retry is not None)
            print("已重新排队。" if args.retry is not None else "已登记不补印。")
            return 0
        queue.start()
        try:
            previous = None
            while True:
                status = queue.status()
                message = (status["error"] or ("回执同步正常" if status["connected"] else "等待连接"),
                           status["pending"], status["review"], status["lastSubmittedAt"])
                if message != previous:
                    print(f"{status['printer']} · {message[0]} · 待打印 {message[1]} · 待核对 {message[2]}", flush=True)
                    previous = message
                queue.stop_event.wait(2)
        finally:
            queue.close()
    except KeyboardInterrupt:
        return 0
    except (GatewayUnavailable, RuntimeError) as exc:
        print(str(exc), file=sys.stderr)
        return 1
    except (ValueError, OSError, sqlite3.Error, OverflowError) as exc:
        print(str(exc) if isinstance(exc, ValueError) else "请检查配置文件和打印队列目录。", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())

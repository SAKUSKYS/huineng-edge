"""One gateway's durable, time-ordered queue of unconfirmed frames."""

from contextlib import contextmanager
from pathlib import Path
import sqlite3
from threading import Lock
import zlib

from gateway.catalog import MAX_FIELD_BYTES, field_bindings, queue_route
from gateway.client import GatewayUnavailable
from gateway.protocol import FRESH_MS, decode, encode, now_ms, valid_reading


RETENTION_MS = 7 * 24 * 60 * 60 * 1000
MAX_FRAMES = 12
MAX_BYTES = 256 * 1024


class Outbox:
    def __init__(self, path, gateway_id, customer_id, *, mode="simulation", destination=None, bindings=()):
        self.lock = Lock()
        self.error = None
        self.identity = dict(gatewayId=gateway_id, customerId=customer_id, mode=mode)
        self.devices = frozenset()
        self.binding_digest = None
        if bindings:
            if mode != "ingest" or not destination:
                raise ValueError("绑定通道需要独立的现场接收地址。")
            rows = field_bindings(bindings, gateway_id)
            self.devices = frozenset(b["deviceId"] for b in rows)
            self.binding_digest = queue_route(rows)
            # '#' cannot occur in a validated receiver origin. Older collectors
            # also see a mismatch rather than accepting a scoped queue as global.
            destination = destination + "#" + self.binding_digest
        self.restored = {}
        self.db = None
        try:
            path = Path(path)
            path.parent.mkdir(parents=True, exist_ok=True)
            self.db = sqlite3.connect(path, timeout=0.5, check_same_thread=False)
            self.db.execute("PRAGMA journal_mode=WAL")
            self.db.execute("PRAGMA synchronous=FULL")
            self.db.executescript("""
                CREATE TABLE IF NOT EXISTS edge_state (
                    id INTEGER PRIMARY KEY CHECK (id = 1), gateway TEXT, customer TEXT,
                    last_sample INTEGER, replayed INTEGER DEFAULT 0, last_replay INTEGER,
                    expired INTEGER DEFAULT 0, retries INTEGER DEFAULT 0,
                    pending INTEGER DEFAULT 0, bytes INTEGER DEFAULT 0, paused INTEGER DEFAULT 0
                );
                CREATE TABLE IF NOT EXISTS edge_frames (at INTEGER PRIMARY KEY, body BLOB NOT NULL);
                CREATE TABLE IF NOT EXISTS edge_route (
                    id INTEGER PRIMARY KEY CHECK (id = 1), mode TEXT NOT NULL, destination TEXT, readings BLOB
                );
                CREATE TRIGGER IF NOT EXISTS edge_added AFTER INSERT ON edge_frames BEGIN
                    UPDATE edge_state SET pending = pending + 1, bytes = bytes + length(new.body),
                                          last_sample = new.at;
                END;
                CREATE TRIGGER IF NOT EXISTS edge_removed AFTER DELETE ON edge_frames BEGIN
                    UPDATE edge_state SET pending = pending - 1, bytes = bytes - length(old.body);
                END;
            """)
            with self.db as db:
                created = db.execute("INSERT OR IGNORE INTO edge_state (id, gateway, customer) VALUES (1, ?, ?)",
                                     (gateway_id, customer_id)).rowcount
                owner = db.execute("SELECT gateway, customer, last_sample, paused FROM edge_state").fetchone()
                if owner[:2] != (gateway_id, customer_id):
                    raise ValueError("采集缓存与网关或客户不匹配。")
                # A legacy simulation queue belongs only to the original local stack.
                route = db.execute("SELECT mode, destination, readings FROM edge_route WHERE id=1").fetchone()
                if route is None:
                    if not created and (destination is not None or mode != "simulation"):
                        raise ValueError
                    db.execute("INSERT INTO edge_route (id, mode, destination) VALUES (1, ?, ?)",
                               (mode, destination))
                elif route[:2] != (mode, destination):
                    # Reassignment is local simulation only. Never carry pending data
                    # to a different point scope, customer or remote receiver.
                    if (mode != "simulation" or route[0] != mode
                            or any(d is not None and not d.startswith("bound:") for d in (route[1], destination))
                            or route[2] is not None or db.execute("SELECT 1 FROM edge_frames LIMIT 1").fetchone()):
                        raise ValueError
                    db.execute("UPDATE edge_route SET destination=? WHERE id=1", (destination,))
                elif route[2] is not None:
                    self.restored = decode(route[2])
                    self._check_readings(self.restored, owner[2])
                self.last_sample = owner[2]
                self.paused = bool(owner[3])
                self.review = None
                if mode == "ingest":
                    # A single row belongs to this queue's validated identity and route.
                    # Old replayed frames lack point evidence and remain unreviewed.
                    db.execute("""
                        CREATE TABLE IF NOT EXISTS edge_point_review (
                            id INTEGER PRIMARY KEY CHECK(id=1), frames INTEGER NOT NULL DEFAULT 0,
                            written INTEGER NOT NULL DEFAULT 0, duplicate INTEGER NOT NULL DEFAULT 0,
                            expired INTEGER NOT NULL DEFAULT 0, skipped INTEGER NOT NULL DEFAULT 0,
                            received_at INTEGER, last_expired_at INTEGER
                        )
                    """)
                    db.execute("INSERT OR IGNORE INTO edge_point_review(id) VALUES (1)")
                    self.review = self._review_stats(db)
                self._expire(db, now_ms())
                self.stats = self._stats(db)
        except (OSError, sqlite3.Error, ValueError, TypeError, RecursionError, AttributeError):
            self.close()
            raise ValueError("无法打开网关采集缓存。请检查存储位置、实例归属、采集绑定、模式和接收地址。") from None

    def _check_readings(self, readings, at, *, live=False):
        if not isinstance(readings, dict) or type(at) is not int or at <= 0:
            raise ValueError
        for point, pair in readings.items():
            if (not isinstance(pair, (list, tuple)) or len(pair) != 2 or type(pair[0]) is not int
                    or not 0 < pair[0] <= at or live and at - pair[0] >= FRESH_MS
                    or not valid_reading(point, pair[1], devices=self.devices)):
                raise ValueError

    def _check_frame(self, frame, at):
        if type(frame.get("sentAt")) is not int or frame["sentAt"] != at or any(
                frame.get(k) != v for k, v in self.identity.items()):
            raise ValueError
        if self.binding_digest:
            if (set(frame) != {*self.identity, "sentAt", "samples", "scenario", "bindingDigest"}
                    or frame["bindingDigest"] != self.binding_digest or frame["scenario"] is not None):
                raise ValueError
            self._check_readings(frame["samples"], at, live=True)
        elif "bindingDigest" in frame:
            raise ValueError

    def close(self):
        with self.lock:
            if self.db is not None:
                self.db.close()

    @staticmethod
    def _stats(db):
        row = db.execute("""
            SELECT pending, (SELECT min(at) FROM edge_frames), (SELECT max(at) FROM edge_frames),
                   replayed, last_replay, expired, retries, bytes FROM edge_state
        """).fetchone()
        return dict(zip(("pending", "oldestAt", "latestAt", "replayed", "lastReplayAt",
                         "expired", "retries", "bytes"), row))

    @staticmethod
    def _review_stats(db):
        row = db.execute("""
            SELECT frames, written + duplicate + expired + skipped, written, duplicate, expired,
                   skipped, received_at, last_expired_at FROM edge_point_review WHERE id=1
        """).fetchone()
        return dict(zip(("reviewedFrames", "total", "written", "duplicate", "expired", "skipped",
                         "lastReceivedAt", "lastExpiredAt"), row))

    def status(self):
        with self.lock:
            result = dict(self.stats, healthy=self.error is None, error=self.error, enabled=True)
            if self.review is not None:
                unknown = self.stats["replayed"] - self.review["reviewedFrames"]
                result["pointReview"] = dict(self.review, unreviewedFrames=unknown)
            return result

    @contextmanager
    def _transaction(self, *, sampling=False, refresh_review=False):
        # Never hold this lock across HTTP. Publish counters only after commit.
        with self.lock:
            try:
                with self.db as db:
                    yield db
                    stats = self._stats(db)
                    if refresh_review:
                        review = self._review_stats(db)
                self.stats = stats
                if refresh_review:
                    self.review = review
                if sampling:
                    self.error = None
            except (sqlite3.Error, zlib.error, TypeError, ValueError, RecursionError):
                self.error = "网关采集缓存读写失败"
                raise GatewayUnavailable from None

    @staticmethod
    def _expire(db, timestamp):
        removed = db.execute("DELETE FROM edge_frames WHERE at <= ?", (timestamp - RETENTION_MS,)).rowcount
        if removed:
            db.execute("UPDATE edge_state SET expired = expired + ?", (removed,))

    def append(self, frame, readings=None):
        at = frame["sentAt"]
        raw = encode(frame)
        body = zlib.compress(raw, level=1)
        with self._transaction(sampling=True) as db:
            if self.binding_digest:
                if len(raw) > MAX_FIELD_BYTES:
                    raise ValueError
                self._check_frame(frame, at)
                if readings is not None:
                    self._check_readings(readings, at)
            self._expire(db, at)
            # Never replace an unconfirmed reading on timestamp collision.
            db.execute("INSERT INTO edge_frames VALUES (?, ?)", (at, body))
            if readings is not None:
                # Keep per-point high-water marks even after the last frame is acknowledged.
                db.execute("UPDATE edge_route SET readings=? WHERE id=1", (encode(readings),))
        self.last_sample = at

    def batch(self, before, timestamp):
        envelope = dict(self.identity, sentAt=timestamp, frames=[])
        size = len(encode(envelope))
        frames = envelope["frames"]
        with self._transaction() as db:
            self._expire(db, timestamp)
            rows = db.execute("SELECT at, body FROM edge_frames WHERE at < ? ORDER BY at LIMIT ?",
                              (before, MAX_FRAMES))
            for at, body in rows:
                raw = zlib.decompress(body)
                size += len(raw) + int(bool(frames))
                if size > MAX_BYTES:
                    if not frames:
                        raise ValueError
                    break
                frame = decode(raw)
                self._check_frame(frame, at)
                frames.append(frame)
        return envelope

    def failed(self):
        with self._transaction() as db:
            db.execute("UPDATE edge_state SET retries = retries + 1")

    def set_paused(self, paused):
        with self._transaction() as db:
            db.execute("UPDATE edge_state SET paused = ?", (paused,))
        self.paused = paused

    def confirm(self, timestamps, *, replay_at=None, review=None):
        with self._transaction(refresh_review=review is not None) as db:
            count = db.executemany("DELETE FROM edge_frames WHERE at = ?", ((at,) for at in timestamps)).rowcount
            if replay_at is not None and count:
                db.execute("UPDATE edge_state SET replayed = replayed + ?, last_replay = ?", (count, replay_at))
                # Sampling may have expired a prefix during HTTP. A batch summary
                # cannot be apportioned safely to the remaining frames in that case.
                if review is not None and count == len(timestamps):
                    db.execute("""
                        UPDATE edge_point_review SET frames=frames+:frames, written=written+:written,
                            duplicate=duplicate+:duplicate, expired=expired+:expired, skipped=skipped+:skipped,
                            received_at=:receivedAt,
                            last_expired_at=CASE WHEN :expired>0 THEN :receivedAt ELSE last_expired_at END
                        WHERE id=1
                    """, dict(review, frames=count))

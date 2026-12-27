"""Bounded, authenticated loopback messages in both directions."""

from functools import lru_cache
import hmac
from http.client import HTTPException
from secrets import token_hex
from threading import Lock

from gateway.local_controls import CONTROL_PATH, validate_control
from gateway.point_table import TABLE_MAX_REPLY, TABLE_PATH, validate_table_reply
from gateway.model import POINT_IDS
from gateway.protocol import (DEMO_HISTORY_COUNT, DEMO_HISTORY_PATH, DEMO_HISTORY_WINDOW, DEMO_POINTS,
                              FRESH_MS, MAX_BATCH_BYTES, SCENARIOS, SIGNATURE, decode, encode, key_bytes,
                              now_ms, signature, valid_reading)
from service_health import local_response, validate_instance_id


class GatewayUnavailable(Exception):
    pass


def verified_reply(response, key, body, *, limit=MAX_BATCH_BYTES):
    if (response.status != 200 or response.headers.get_content_type() != "application/json"
            or len(response.headers.get_all("Content-Type", [])) != 1
            or response.length is None or response.length > limit
            or len(response.headers.get_all("Content-Length", [])) != 1
            or "Transfer-Encoding" in response.headers):
        raise ValueError
    raw = response.read(limit + 1)
    signed = response.getheader(SIGNATURE, "")
    if (response.length or not signed.isascii()
            or not hmac.compare_digest(signed, signature(key, body, raw))):
        raise ValueError
    return decode(raw)


def signed_post(port, path, key, data, timeout=0.8):
    body = encode(data)
    headers = {"Content-Type": "application/json", SIGNATURE: signature(key, body)}
    try:
        with local_response(port, "POST", path, timeout, headers=headers, body=body) as response:
            limit = TABLE_MAX_REPLY if path == TABLE_PATH else MAX_BATCH_BYTES
            if path == "/internal/watch-source":
                limit = 96 * 1024
            return verified_reply(response, key, body, limit=limit)
    except (HTTPException, OSError, TypeError, ValueError, OverflowError, RecursionError):
        raise GatewayUnavailable from None


class GatewayClient:
    def __init__(self, customer_id, config):
        self.customer_id = customer_id
        self.gateway_id = validate_instance_id(config.get("id"))
        self.key = key_bytes(config.get("secret"))
        self.port = config.get("port")
        self.mode = config.get("mode", "simulation")
        if type(self.port) is not int or not 1 <= self.port <= 65535 or self.mode not in ("simulation", "ingest"):
            raise ValueError("采集网关端口或模式无效。")

        # Per gateway, cache successful signed replies only. The stream cutoff
        # is part of the key. A different installation can never reuse a block.
        self._history_lock = Lock()
        self._history_block = lru_cache(maxsize=128)(self._load_history)

    def _load_history(self, first, points, start, step, count):
        request = dict(customerId=self.customer_id, gatewayId=self.gateway_id, mode=self.mode,
                       timestamp=now_ms(), nonce=token_hex(16), first=first, points=points,
                       start=start, step=step, count=count)
        data = signed_post(self.port, DEMO_HISTORY_PATH, self.key, request)
        values = data.get("values")
        if (set(data) != {"start", "step", "values"} or type(data["start"]) is not int or data["start"] != start
                or type(data["step"]) is not int or data["step"] != step
                or not isinstance(values, dict) or values.keys() != set(points)
                or any(not isinstance(column, list) or len(column) != count or
                       not all(valid_reading(point, v) for v in column) for point, column in values.items())):
            raise GatewayUnavailable
        return tuple(zip(*(values[p] for p in points)))

    def demo_history(self, points, first, times):
        """Return an ascending, contiguous suffix of the requested pre-launch grid."""
        points = tuple(points)
        if (self.mode != "simulation" or not first or not times or times[-1] >= first
                or not points or not DEMO_POINTS.issuperset(points)):
            return []
        # Anchor batches at the fixed right endpoint. Moving windows keep all
        # but the oldest partial batch, even across repeated 7-day queries.
        blocks = []
        stop = len(times)
        while stop:
            cutoff = now_ms() - DEMO_HISTORY_WINDOW
            earliest = (cutoff - times.start + times.step - 1) // times.step
            start = max(0, stop - DEMO_HISTORY_COUNT, earliest)
            # Coalesce cold requests without accumulating an unbounded queue
            # of readers behind an unresponsive gateway.
            if start >= stop or not self._history_lock.acquire(timeout=0.8):
                break
            try:
                block = self._history_block(first, points, times[start], times.step, stop - start)
            except GatewayUnavailable:
                break
            finally:
                self._history_lock.release()
            blocks.append(zip(times[start:stop], block))
            stop = start
        return [row for block in reversed(blocks) for row in block]

    def watch_source(self, query):
        """Read only. Real field devices push their own observations separately."""
        if self.mode != "simulation":
            raise GatewayUnavailable
        request = dict(customerId=self.customer_id, gatewayId=self.gateway_id, mode=self.mode,
                       timestamp=now_ms(), nonce=token_hex(16), action=query)
        reply = signed_post(self.port, "/internal/watch-source", self.key, request)
        at = reply.get("sentAt")
        if (set(reply) != {"customerId", "gatewayId", "view", "sentAt", "payload"}
                or reply["customerId"] != self.customer_id or reply["gatewayId"] != self.gateway_id
                or reply["view"] != query["view"]
                or at is not None and (type(at) is not int or not 0 < at <= now_ms())
                or reply["payload"] is not None and (not isinstance(reply["payload"], dict)
                                                      or not at or now_ms() - at >= 8000)):
            raise GatewayUnavailable
        return reply

    def edge_link(self, action):
        """Simulator WAN control runs on the signed management channel, not the data upload link."""
        if self.mode != "simulation" or action not in ("status", "pause", "resume"):
            raise GatewayUnavailable
        data = dict(customerId=self.customer_id, gatewayId=self.gateway_id, mode=self.mode,
                    timestamp=now_ms(), nonce=token_hex(16), action=action)
        reply = signed_post(self.port, "/internal/edge-link", self.key, data,
                            timeout=0.9 if action == "status" else 3)
        queue = reply.get("outbox")
        if (reply.get("ok") is not True or not isinstance(queue, dict)
                or queue.get("enabled") is not True
                or any(type(queue.get(k)) is not bool for k in ("paused", "healthy"))
                or any(type(queue.get(k)) is not int or queue[k] < 0
                       for k in ("pending", "replayed", "expired", "bytes"))
                or any(queue.get(k) is not None and type(queue[k]) is not int
                       for k in ("oldestAt", "latestAt", "lastReplayAt"))
                or (action != "status" and queue["paused"] != (action == "pause"))):
            raise GatewayUnavailable
        return {k: queue.get(k) for k in ("enabled", "paused", "healthy", "pending", "oldestAt", "latestAt",
                                           "replayed", "lastReplayAt", "expired", "bytes", "error", "retries",
                                           "attempts", "delivered", "failures", "lastAttemptAt", "lastDeliveredAt")}

    def _management(self, path, command):
        if self.mode != "simulation":
            raise GatewayUnavailable
        envelope = dict(customerId=self.customer_id, gatewayId=self.gateway_id, mode=self.mode,
                        timestamp=now_ms(), nonce=token_hex(16), endpoint=path, command=command)
        return signed_post(self.port, path, self.key, envelope, timeout=3)

    def control(self, command):
        """Issue once. The signed receipt does not substitute for a fresh switch sample."""
        try:
            validate_control(command)
        except ValueError:
            raise GatewayUnavailable from None
        reply = self._management(CONTROL_PATH, command)
        at = reply.get("acceptedAt")
        reason = reply.get("reason")
        if (reply.keys() != {"requestId", "accepted", "reason", "acceptedAt"}
                or reply["requestId"] != command["requestId"] or type(reply["accepted"]) is not bool
                or not isinstance(reason, str) or len(reason) > 120 or not reason.isprintable()
                or (reply["accepted"] and (type(at) is not int or reason
                    or not command["sampleTime"] < at < command["expiresAt"] or at > now_ms()))
                or (not reply["accepted"] and (at is not None or not reason))):
            raise GatewayUnavailable
        return reply

    def point_table(self, command):
        reply = self._management(TABLE_PATH, command)
        try:
            validate_table_reply(reply)
        except (TypeError, ValueError):
            raise GatewayUnavailable from None
        return reply

    def set_scenario(self, scenario):
        if self.mode != "simulation" or not isinstance(scenario, str) or scenario not in SCENARIOS:
            raise GatewayUnavailable
        request = dict(customerId=self.customer_id, gatewayId=self.gateway_id, mode=self.mode,
                       action="setScenario", timestamp=now_ms(), scenario=scenario, nonce=token_hex(16))
        reply = signed_post(self.port, "/api/scenario", self.key, request, timeout=2.5)
        sent_at = reply.get("sentAt")
        if (reply.get("ok") is not True or type(sent_at) is not int
                or not request["timestamp"] <= sent_at <= now_ms()):
            raise GatewayUnavailable
        return sent_at

    def read(self, timestamp, scenario):
        request = dict(customerId=self.customer_id, gatewayId=self.gateway_id, mode=self.mode,
                       timestamp=timestamp, scenario=scenario, nonce=token_hex(16))
        data = signed_post(self.port, "/api/snapshot", self.key, request)
        try:
            if self.mode == "simulation":
                expected = set() if scenario == "offline" else set(POINT_IDS)
                if set(data) != expected or not all(valid_reading(k, v) for k, v in data.items()):
                    raise ValueError
                return {k: (timestamp // 1000 * 1000, v) for k, v in data.items()}

            now = now_ms()
            samples = {}
            for point, pair in data.items():
                if not isinstance(pair, list) or len(pair) != 2:
                    raise ValueError
                sampled_at, value = pair
                if (type(sampled_at) is not int or not 0 < sampled_at <= now
                        or not valid_reading(point, value)):
                    raise ValueError
                samples[point] = (sampled_at, value if now - sampled_at < FRESH_MS else None)
            return samples
        except (HTTPException, OSError, TypeError, ValueError, OverflowError, RecursionError):
            raise GatewayUnavailable from None

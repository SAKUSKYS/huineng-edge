"""Local acquisition process. No access to the customer database or dashboard."""

from contextlib import nullcontext
from functools import lru_cache
import hmac
import os
from pathlib import Path
import re
import sqlite3
from threading import Lock
import time

import service_health as health
from gateway.client import GatewayUnavailable
from gateway.local_controls import CONTROL_PATH, LocalControls, disconnect_loads
from gateway.point_table import TABLE_PATH, PointTable
from gateway.model import bound_values, sampled_values
from gateway.protocol import (DEMO_HISTORY_COUNT, DEMO_HISTORY_PATH, DEMO_HISTORY_WINDOW, DEMO_POINTS,
                              FRESH_MS, MAX_BATCH_BYTES, SCENARIOS, SIGNATURE, decode, encode,
                              key_bytes, now_ms, signature, valid_reading)
from gateway.publisher import Publisher


@lru_cache(maxsize=4096)
def _demo_readings(at):
    # Only deterministic simulation values. Never cache live frames or ingest data.
    values = sampled_values(at, "normal")
    return {point: values[point] for point in DEMO_POINTS}


class GatewayServer(health.LocalServer):
    def __init__(self, port, *, instance_id, customer_id, secret, mode="simulation",
                 customer_port=None, interval_ms=2000, outbox_path=None, receiver=None, ingest_token=None,
                 point_table_path=None, bindings=None):
        self.instance_id = health.validate_instance_id(instance_id)
        self.customer_id = health.validate_instance_id(customer_id)
        self.devices = frozenset()
        if bindings is not None and mode == "ingest":
            from gateway.catalog import field_bindings
            if receiver is None or point_table_path is not None:
                raise ValueError("现场设备绑定需要独立接收端及采集缓存。")
            self.bindings = field_bindings(bindings, self.instance_id)
            self.devices = frozenset(b["deviceId"] for b in self.bindings)
        else:
            self.bindings = tuple(bindings or ())
        if self.bindings and mode != "ingest":
            from gateway.catalog import validate_inventory
            validate_inventory(dict(siteId=customer_id, name=customer_id, devices=[b["deviceId"] for b in bindings],
                                    bindings=list(bindings), excludePoints=[]))
            if (mode != "simulation" or customer_port is None or point_table_path is not None
                    or any(b["gatewayId"] != self.instance_id for b in bindings)):
                raise ValueError("仿真采集绑定与网关服务不匹配。")
        if mode not in ("simulation", "ingest"):
            raise ValueError("采集模式需要 simulation 或 ingest。")
        if customer_port is not None and (type(customer_port) is not int
                                          or not 1 <= customer_port <= 65535 or customer_port == port):
            raise ValueError("客户接收端口无效。")
        if type(interval_ms) is not int or not 1 <= interval_ms < 8000:
            raise ValueError("推送间隔必须是小于 8000 的正整数毫秒。")
        if receiver is not None:
            if customer_port is not None or outbox_path is None:
                raise ValueError("独立转发需要指定采集缓存和唯一接收地址。")
            if receiver.host == "127.0.0.1" and receiver.port == port:
                raise ValueError("接收端口不能与现场监听端口相同。")
        elif outbox_path is not None and (mode != "simulation" or customer_port is None):
            raise ValueError("采集缓存仅适用于仿真推送网关。")
        self.mode = mode
        self.key = key_bytes(secret)
        self.receiver = receiver
        self.ingest_key = self.key
        if receiver is not None and mode == "ingest":
            self.ingest_key = key_bytes(ingest_token)
            if hmac.compare_digest(self.key, self.ingest_key):
                raise ValueError("设备上报令牌与网关签名密钥不能相同。")
        self.started = time.monotonic()
        self.lock = Lock()
        self.latest = {}
        self.last_received = None
        self.publisher = None
        self.operation_log = None
        self.print_error = None
        self.edge_lock = Lock()
        self.edge_nonces = {}
        self.management_nonces = {}
        self.local_controls = None
        self.point_table = None
        super().__init__(("127.0.0.1", port), Handler)
        if customer_port is not None or receiver is not None:
            try:
                if point_table_path is not None and customer_port is not None and mode == "simulation":
                    self.local_controls = LocalControls(point_table_path, self.instance_id, self.customer_id)
                    self.point_table = PointTable(point_table_path, self.instance_id, self.customer_id)
                self.publisher = Publisher(self, customer_port, interval_ms, outbox_path)
                print_path = os.environ.get("HUINENG_OPERATION_PRINT_CONFIG")
                scope = os.environ.get("HUINENG_OPERATION_PRINT_SCOPE")
                if self.local_controls and print_path and scope == f"{self.customer_id}/{self.instance_id}":
                    # The local stack may host several independent projects in a single process.
                    from gateway.operation_log import OperationLog, load_print_config
                    try:
                        config = load_print_config(print_path)
                        if (config.customer != self.customer_id or config.gateway != self.instance_id
                                or config.receiver.url != f"http://127.0.0.1:{customer_port}"
                                or config.key == self.key):
                            raise ValueError
                        self.operation_log = OperationLog(config)
                    except (ValueError, OSError, sqlite3.Error):
                        self.print_error = "打印配置不匹配或队列无法打开。"
            except Exception:
                self.server_close()
                raise

    def server_close(self):
        super().server_close()
        if self.operation_log:
            self.operation_log.close()
        if self.publisher and self.publisher.outbox:
            self.publisher.outbox.close()

    def serve_forever(self, poll_interval=0.5):
        if self.publisher:
            self.publisher.worker.start()
        try:
            if self.operation_log:
                try:
                    self.operation_log.start()
                except (ValueError, OSError, sqlite3.Error, RuntimeError):
                    self.print_error = "打印队列启动失败，请检查磁盘或重复进程。"
            super().serve_forever(poll_interval)
        finally:
            if self.publisher:
                self.publisher.stop()
            if self.operation_log:
                self.operation_log.close()

    def shutdown(self):
        super().shutdown()
        # BaseServer signals shutdown before serve_forever's finally block.
        if self.publisher:
            self.publisher.stop()

    def sample(self, sent_at, scenario):
        if self.mode == "ingest":
            with self.lock:
                return {k: (t, v) for k, (t, v) in self.latest.items() if 0 <= sent_at - t < FRESH_MS}
        if self.local_controls:
            self.local_controls.remember(sent_at, scenario)
        if scenario == "offline":
            return {}
        values = bound_values(sent_at, self.bindings) if self.bindings else sampled_values(sent_at, scenario)
        if self.local_controls:
            disconnect_loads(values, self.local_controls.opened)
            self.point_table.apply(values)
        return {k: (sent_at, value) for k, value in values.items()}

    def ingest(self, data):
        if set(data) != {"customerId", "values", "timestamp"} or data["customerId"] != self.customer_id:
            raise ValueError
        values, timestamp = data["values"], data["timestamp"]
        if (not isinstance(values, dict) or not values or type(timestamp) is not int
                or not all(valid_reading(k, v, devices=self.devices) for k, v in values.items())):
            raise ValueError
        durable = self.publisher and self.publisher.outbox
        # Use the same lock order as timer sampling. Never acknowledge a field
        # reading before both the frame and the per-point timestamps commit.
        with (self.publisher.sample_lock if durable else nullcontext()), self.lock:
            if not 0 <= now_ms() - timestamp < FRESH_MS:
                raise ValueError
            # Validate the whole batch before replacing any point, including retries.
            if any(k in self.latest and timestamp <= self.latest[k][0] for k in values):
                return False
            candidate = self.latest | {k: (timestamp, v) for k, v in values.items()}
            if durable:
                self.publisher.queue_sample(candidate, timestamp)
            self.latest = candidate
            self.last_received = now_ms()
            if self.publisher and not durable:
                self.publisher.wake.set()
            return True

    def validate_request(self, data, *, control=False, history=False, edge=False):
        fields = {"gatewayId", "customerId", "mode", "timestamp", "scenario", "nonce"}
        if history:
            fields.remove("scenario")
            fields.update(("first", "start", "step", "count", "points"))
        if edge:
            fields.remove("scenario")
        if control or edge:
            fields.add("action")
        if (set(data) != fields
                or data["gatewayId"] != self.instance_id or data["customerId"] != self.customer_id
                or data["mode"] != self.mode or type(data["timestamp"]) is not int
                or not isinstance(data["nonce"], str) or len(data["nonce"]) != 32
                or abs(now_ms() - data["timestamp"]) > 2000):
            raise ValueError
        if control and self.local_controls and self.local_controls.opened and data["scenario"] != "normal":
            raise ValueError

    def manage(self, path, data):
        # Match the publisher's lock order. A scenario command may have sent its
        # first frame but not yet received the station acknowledgement.
        publisher = self.publisher
        with publisher.send_lock, publisher.sample_lock:
            now = now_ms()
            if (data.keys() != {"gatewayId", "customerId", "mode", "endpoint", "timestamp", "nonce", "command"}
                    or data["gatewayId"] != self.instance_id or data["customerId"] != self.customer_id
                    or data["mode"] != self.mode or data["endpoint"] != path
                    or type(data["timestamp"]) is not int or not 0 <= now - data["timestamp"] < 2000
                    or not isinstance(data["nonce"], str) or not re.fullmatch("[0-9a-f]{32}", data["nonce"])):
                raise ValueError
            self.management_nonces = {k: t for k, t in self.management_nonces.items() if t > now - 2000}
            if data["nonce"] in self.management_nonces:
                raise ValueError
            self.management_nonces[data["nonce"]] = data["timestamp"]
            if path == CONTROL_PATH:
                return self.local_controls.execute(data["command"], publisher, now_ms)
            if path == TABLE_PATH:
                previous = self.point_table.version
                result = self.point_table.execute(data["command"], now)
                if self.point_table.version != previous:
                    publisher.wake.set()
                return result
            raise ValueError

    def edge_link(self, data):
        with self.edge_lock:
            self.validate_request(data, edge=True)
            action = data["action"]
            now = now_ms()
            self.edge_nonces = {key: at for key, at in self.edge_nonces.items() if at >= now - 2000}
            if (action not in ("pause", "resume", "status") or data["timestamp"] > now
                    or data["nonce"] in self.edge_nonces):
                raise ValueError
            self.edge_nonces[data["nonce"]] = data["timestamp"]
            if action != "status":
                self.publisher.set_link_paused(action == "pause")
            delivery = self.publisher.status()
            return {**delivery["outbox"], **{k: delivery[k] for k in (
                "attempts", "delivered", "failures", "lastAttemptAt", "lastDeliveredAt")}}

    def demo_history(self, data):
        self.validate_request(data, history=True)
        first, start, step, count = (data[k] for k in ("first", "start", "step", "count"))
        points = data["points"]
        # Pre-launch history is supported for the incomer only, on its own channel.
        if (self.bindings and (points != ["in1.p"] or not any(b["deviceId"] == "in1" for b in self.bindings))
                or self.mode != "simulation" or not isinstance(points, list) or not 1 <= len(points) <= 2
                or any(not isinstance(p, str) or p not in DEMO_POINTS for p in points)
                or len(points) == 2 and set(points) != {"ess1.p", "ess1.soc"}
                or any(type(n) is not int for n in (first, start, step, count))
                or not 1 <= count <= DEMO_HISTORY_COUNT
                or step not in (10_000, 60_000, 240_000, 300_000)
                or step != 300_000 and points != ["in1.p"]
                or start % step or start < data["timestamp"] - DEMO_HISTORY_WINDOW
                or not 0 < start + (count - 1) * step < first <= data["timestamp"]):
            raise ValueError
        rows = [_demo_readings(at) for at in range(start, start + count * step, step)]
        result = dict(start=start, step=step, values={p: [row[p] for row in rows] for p in points})
        if len(encode(result)) > MAX_BATCH_BYTES:
            raise ValueError
        return result

    def snapshot(self, data):
        self.validate_request(data)
        if self.mode == "ingest":
            if data["scenario"] is not None:
                raise ValueError
            with self.lock:
                return self.latest.copy()
        if data["scenario"] not in SCENARIOS:
            raise ValueError
        if data["scenario"] == "offline":
            return {}
        # GatewayClient.read reports whole-second timestamps on this legacy
        # endpoint. Sample SOC at that same instant. Push uses exact milliseconds.
        return sampled_values(data["timestamp"] // 1000 * 1000, data["scenario"])

    def service_health(self):
        if self.mode == "simulation":
            collector = health.component("collector", "healthy", "仿真驱动已就绪，按客户场景采样")
        else:
            with self.lock:
                now = now_ms()
                fresh = any(0 <= now - t < FRESH_MS for t, _ in self.latest.values())
            collector = (health.component("collector", "healthy", "已收到有效上报") if fresh else
                         health.component("collector", "down", "等待上报或最近的测点均已过期"))
        if self.publisher:
            delivery = self.publisher.status()
            if self.publisher.outbox:
                collector = self._field_health(delivery)
            elif not delivery["connected"]:
                collector = health.component("collector", "down", "等待客户平台确认上报或上报已中断")
            elif self.mode == "simulation":
                message = ("离线场景，客户平台已确认空帧" if delivery["scenario"] == "offline"
                           else "网关定时采样，客户平台已确认上报")
                collector = health.component("collector", "healthy", message)
        # Even a local health probe must never export device data.
        return health.report("gateway", self, [health.component("api", "healthy", "采集网关接口可用"), collector])

    def _field_health(self, delivery):
        queue = delivery["outbox"]
        publisher = self.publisher
        if not publisher.worker.is_alive() or publisher.stopping:
            return health.component("collector", "down", "现场采集线程未运行")
        if publisher.outbox.error:
            return health.component("collector", "down", "现场采集缓存读写失败，请检查本地存储")
        if self.mode == "ingest" and not delivery["field"]["freshPoints"]:
            return health.component("collector", "degraded", "等待设备上报或最近的测点均已过期")
        latest = publisher.outbox.last_sample
        if latest is None:
            return health.component("collector", "degraded", "等待现场首次采样")
        if not 0 <= now_ms() - latest < max(8000, publisher.interval_ms * 2):
            return health.component("collector", "down", "现场采样时间异常或已中断")
        if queue["paused"]:
            return health.component("collector", "degraded", "上报已暂停，现场仍在采集并写入本地缓存")
        if not delivery["connected"]:
            return health.component("collector", "degraded", "上报链路未确认，现场仍在采集并写入本地缓存")
        if not queue["healthy"]:
            return health.component("collector", "degraded", "实时上报正常，历史补传未确认，仍保留本地缓存")
        if self.devices and any(not row["freshPoints"] for row in delivery["field"]["devices"]):
            return health.component("collector", "degraded", "部分绑定设备无有效采样，请核对现场设备和采集链路")
        message = ("设备离线场景，客户平台已确认空帧" if delivery["scenario"] == "offline"
                   else "现场采集正常，客户平台已确认上报")
        return health.component("collector", "healthy", message)


class Handler(health.LocalHandler):
    timeout = 3

    def log_request(self, *args):
        pass

    def reply(self, status, data, request=None):
        raw = encode(data)
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        self.send_header("Cache-Control", "no-store")
        if request is not None:
            self.send_header(SIGNATURE, signature(self.server.key, request, raw))
        self.end_headers()
        self.wfile.write(raw)

    def do_GET(self):
        if not health.local_request(self):
            return self.reply(403, {"error": "仅限本机访问。"})
        if self.path == "/api/health":
            return self.reply(200, dict(ok=True, role="gateway", port=self.server.server_port))
        if self.path == "/api/service-health":
            return self.reply(200, self.server.service_health())
        if self.path == "/api/delivery" and self.server.publisher:
            status = self.server.publisher.status()
            if self.server.bindings:
                status["devices"] = [b["deviceId"] for b in self.server.bindings]
            if self.server.local_controls:
                status["simulatorTools"] = True
            error = self.server.print_error
            if self.server.operation_log and not error:
                try:
                    status["printing"] = self.server.operation_log.status()
                except (sqlite3.Error, ValueError, OSError):
                    error = "打印队列暂不可用。"
            if error:
                status["printing"] = dict(printer="现场打印机", connected=False, lastSyncAt=None,
                                          lastSubmittedAt=None, pending=None, review=None, recent=[], error=error)
            return self.reply(200, status)
        if self.path == "/" and self.server.publisher and self.server.publisher.outbox:
            try:
                raw = Path(__file__).with_name("field.html").read_bytes()
            except OSError:
                return self.reply(503, {"error": "网关状态页不可用。"})
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header("Content-Security-Policy", "default-src 'none'; script-src 'unsafe-inline'; "
                             "style-src 'unsafe-inline'; connect-src 'self'; frame-ancestors 'none'; "
                             "base-uri 'none'; form-action 'none'")
            self.end_headers()
            self.wfile.write(raw)
            return
        self.reply(404, {"error": "接口不存在。"})

    def do_POST(self):
        probe = self.path == "/api/field-check" and self.server.publisher and self.server.publisher.probe
        if not health.local_request(self):
            return self.reply(403, {"error": "仅限本机访问。"})
        if probe and "Origin" not in self.headers:
            return self.reply(403, {"error": "请从网关本机页面测试连接。"})
        if not probe and ("Origin" in self.headers or "Sec-Fetch-Site" in self.headers):
            return self.reply(403, {"error": "仅限本机采集程序访问。"})
        ingest = self.path == "/api/ingest" and self.server.mode == "ingest"
        control = (self.path == "/api/scenario" and self.server.publisher and self.server.mode == "simulation"
                   and not self.server.bindings)
        edge = (self.path == "/internal/edge-link" and self.server.mode == "simulation"
                and self.server.publisher and self.server.publisher.outbox)
        management = self.path in (CONTROL_PATH, TABLE_PATH) and self.server.local_controls is not None
        watch = (self.path == "/internal/watch-source" and self.server.mode == "simulation"
                 and self.server.publisher)
        if (edge or management or watch) and "Cookie" in self.headers:
            return self.reply(403, {"error": "仅限本机采集程序访问。"})
        snapshot = self.path == "/api/snapshot" and not self.server.publisher
        history = self.path == DEMO_HISTORY_PATH and self.server.mode == "simulation"
        if not (ingest or control or snapshot or history or edge or probe or management or watch):
            return self.reply(404, {"error": "接口不存在。"})
        if ingest:
            auth = self.headers.get_all("Authorization", [])
            if (len(auth) != 1 or not auth[0].isascii()
                    or not hmac.compare_digest(auth[0].encode("ascii"), b"Bearer " + self.server.ingest_key)):
                return self.reply(401, {"error": "上报凭证无效。"})
        try:
            lengths = self.headers.get_all("Content-Length", [])
            if ("Transfer-Encoding" in self.headers or len(lengths) != 1 or not lengths[0].isascii()
                    or not lengths[0].isdigit() or len(lengths[0]) > 10
                    or len(self.headers.get_all("Content-Type", [])) != 1
                    or self.headers.get_content_type() != "application/json"):
                raise ValueError
            length = int(lengths[0])
            if length > MAX_BATCH_BYTES:
                return self.reply(413, {"error": "批次超出大小限制。"})
            raw = self.rfile.read(length)
            if len(raw) != length:
                raise ValueError
            if probe:
                if decode(raw) != {}:
                    raise ValueError
                self.server.publisher.check()
                return self.reply(200, {"ok": True})
            if ingest:
                data = decode(raw)
                if not self.server.ingest(data):
                    return self.reply(409, {"error": "有测点时间重复或早于已接收的样本。"})
                return self.reply(200, {"accepted": len(data["values"]), "timestamp": data["timestamp"]})
            signed = self.headers.get_all(SIGNATURE, [])
            if (len(signed) != 1 or not signed[0].isascii()
                    or not hmac.compare_digest(signed[0], signature(self.server.key, raw))):
                return self.reply(401, {"error": "网关凭证无效。"})
            if watch:
                from gateway.watch_source import inspect_source
                return self.reply(200, inspect_source(self.server, decode(raw)), request=raw)
            if management:
                try:
                    result = self.server.manage(self.path, decode(raw))
                except sqlite3.Error:
                    return self.reply(503, {"error": "网关未能保存仿真配置。"})
                return self.reply(200, result, request=raw)
            if history:
                return self.reply(200, self.server.demo_history(decode(raw)), request=raw)
            if edge:
                queue = self.server.edge_link(decode(raw))
                return self.reply(200, {"ok": True, "outbox": queue}, request=raw)
            if control:
                sent_at = self.server.publisher.set_scenario(decode(raw))
                return self.reply(200, {"ok": True, "sentAt": sent_at}, request=raw)
            self.reply(200, self.server.snapshot(decode(raw)), request=raw)
        except GatewayUnavailable as exc:
            if probe:
                return self.reply(503, {"ok": False, "error": str(exc)})
            if ingest:
                return self.reply(503, {"error": "未能保存本次采集，请检查网关存储和本机时间后重试。"})
            if edge:
                return self.reply(503, {"error": "无法更新采集缓存状态。"})
            self.reply(503, {"error": "客户平台未确认场景上报。"})
        except (TypeError, ValueError, RecursionError, OverflowError):
            self.reply(400, {"error": "采集请求、时间或测点值无效。"})
        except OSError:
            self.close_connection = True

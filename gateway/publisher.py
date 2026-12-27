"""Autonomous acquisition and delivery to one configured customer."""

from http.client import HTTPException
from threading import Event, Lock, Thread
import time

from gateway.client import GatewayUnavailable, signed_post
from gateway.catalog import MAX_FIELD_BYTES, point_ids, queue_route
from gateway.energy import power_balance
from gateway.outbox import Outbox
from gateway.protocol import FRESH_MS, SCENARIOS, decode, encode, now_ms
from gateway.transport import Receiver
from service_health import local_response


def _point_review(reply, batch, accepted):
    """Validate evidence for exactly the confirmed frames, never infer writes from a frame ACK."""
    if "pointReview" not in reply:
        return None
    review = reply["pointReview"]
    counts = ("written", "duplicate", "expired", "skipped")
    if (not isinstance(review, dict)
            or type(review.get("receivedAt")) is not int
            or not batch["sentAt"] <= review["receivedAt"] <= 2**53 - 1
            or any(type(review.get(k)) is not int or review[k] < 0 for k in ("total", *counts))
            or type(review.get("truncated")) is not bool
            or not isinstance(review.get("details"), list) or len(review["details"]) > 20):
        raise GatewayUnavailable("补传逐点回执格式无效，保留待确认帧。")
    samples = {f["sentAt"]: f["samples"] for f in batch["frames"] if f["sentAt"] in accepted}
    if (sum(map(len, samples.values())) != review["total"]
            or sum(review[k] for k in counts) != review["total"]
            or review["truncated"] != (len(review["details"]) < review["total"] - review["skipped"])):
        raise GatewayUnavailable("补传读数合计与回执不符，保留待确认帧。")
    remaining = {k: review[k] for k in ("written", "duplicate", "expired")}
    seen = set()
    for item in review["details"]:
        if not isinstance(item, dict):
            raise GatewayUnavailable("补传明细格式无效，保留待确认帧。")
        sent, point, reason = item.get("sentAt"), item.get("pointId"), item.get("reason")
        if (type(sent) is not int or not isinstance(point, str)
                or point not in samples.get(sent, {}) or (sent, point) in seen
                or type(item.get("time")) is not int or item["time"] != samples[sent][point][0]
                or not isinstance(reason, str) or not remaining.get(reason)):
            raise GatewayUnavailable("补传明细与采样不符，保留待确认帧。")
        seen.add((sent, point))
        remaining[reason] -= 1
    return {k: review[k] for k in ("receivedAt", *counts)}


class Publisher:
    def __init__(self, gateway, port, interval_ms, outbox_path=None):
        self.gateway = gateway
        self.port = port
        self.interval_ms = interval_ms
        self.scenario = "normal" if gateway.mode == "simulation" else None
        self.wake = Event()
        self.stopping = False
        self.worker = Thread(target=self.run, name=f"publisher-{gateway.instance_id}", daemon=True)
        # The timer and scenario commands share one ordered stream. Keep health
        # checks and device uploads independent of the customer's response time.
        self.send_lock = Lock()
        self.stats_lock = Lock()
        self.attempts = self.delivered = self.failures = 0
        self.last_attempt = self.last_delivered = None
        self.acknowledged_table = None
        self.command_time = 0
        self.nonces = set()
        self.receiver = gateway.receiver
        self.probe = self.receiver or (Receiver(f"http://127.0.0.1:{port}") if outbox_path is not None else None)
        bindings = getattr(gateway, "bindings", ())
        field_rows = bindings if gateway.mode == "ingest" else ()
        self.binding_digest = queue_route(field_rows)
        self.catalog = {b["deviceId"]: point_ids([b["deviceId"]]) for b in field_rows}
        self.outbox = (Outbox(outbox_path, gateway.instance_id, gateway.customer_id, mode=gateway.mode,
                              destination=self.receiver.url if self.receiver else queue_route(bindings),
                              bindings=field_rows)
                       if outbox_path is not None else None)
        if self.outbox:
            gateway.latest.update(self.outbox.restored)
        self.sample_lock = Lock()
        self.ready = Event()
        self.paused = self.outbox.paused if self.outbox else False
        self.awaiting_live = True
        self.check_receiver = self.receiver is not None
        self.next_probe = 0
        self.probe_delay = 1
        self.live = None
        self.replay_error = None
        self.live_error = None

    def stop(self):
        self.stopping = True
        self.wake.set()
        self.ready.set()
        self.worker.join()
        with self.send_lock:  # Drain any scenario command already in flight.
            pass

    def _queue_status(self):
        # Ingest may already hold gateway.lock. Read only queue state here.
        queue = self.outbox.status()
        error = self.replay_error
        if error and queue["healthy"]:
            queue.update(healthy=False, error=error, retrying=True)
        return queue

    def status(self):
        with self.stats_lock:
            connected = self.last_delivered is not None and 0 <= now_ms() - self.last_delivered < 8000
            result = dict(gatewayId=self.gateway.instance_id, customerId=self.gateway.customer_id,
                          mode=self.gateway.mode, scenario=self.scenario, intervalMs=self.interval_ms,
                          attempts=self.attempts, delivered=self.delivered, failures=self.failures,
                          lastAttemptAt=self.last_attempt, lastDeliveredAt=self.last_delivered,
                          connected=connected and not self.stopping and not self.awaiting_live)
            table = getattr(self.gateway, "point_table", None)
            if table is not None:
                version, conflict = table.configured
                result["pointTable"] = dict(version=version, conflict=conflict,
                                            acknowledgedVersion=self.acknowledged_table)
            if self.outbox:
                result["lastSampleAt"] = self.outbox.last_sample
                result["outbox"] = dict(self._queue_status(), paused=self.paused)
        if self.probe:
            field = self.probe.status()
            with self.gateway.lock:
                last = {k: t for k, (t, _) in self.gateway.latest.items()}
                times = last.values()
                received = self.gateway.last_received
            now = now_ms()
            field.update(lastIngestAt=max(times, default=None), lastReceivedAt=received,
                         freshPoints=sum(0 <= now - t < FRESH_MS for t in times),
                         ingestPath="/api/ingest" if self.gateway.mode == "ingest" else None)
            if self.catalog:
                # Only the local status page receives per-device coverage. No
                # values, equipment addresses or station credentials are exposed.
                devices = []
                for b in self.gateway.bindings:
                    points = self.catalog[b["deviceId"]]
                    stamps = [last[k] for k in points if k in last]
                    devices.append(dict(deviceId=b["deviceId"], name=b["name"], catalogPoints=len(points),
                                        lastIngestAt=max(stamps, default=None),
                                        freshPoints=sum(0 <= now - t < FRESH_MS for t in stamps)))
                field["devices"] = devices
                field["catalogPoints"] = sum(d["catalogPoints"] for d in devices)
            field["lastError"] = field["lastError"] or self.live_error or self.replay_error
            result["field"] = field
        return result

    def check(self):
        self.probe.check(self.gateway.key, self.gateway.customer_id, self.gateway.instance_id, self.gateway.mode,
                         binding_digest=self.binding_digest)

    def _post(self, path, data):
        if self.receiver:
            return self.receiver.post(path, self.gateway.key, data)
        return signed_post(self.port, path, self.gateway.key, data)

    def set_link_paused(self, paused):
        if self.outbox is None or type(paused) is not bool:
            raise ValueError
        # Finish an in-flight POST before reporting that the link is paused.
        with self.send_lock, self.sample_lock:
            if paused != self.paused:
                self.outbox.set_paused(paused)
                self.paused = paused
                self.awaiting_live = True
                self.live = None
                if not paused:
                    self.wake.set()  # Take a fresh reading before any replay.
        return self.status()["outbox"]

    def run(self):
        if self.outbox:
            return self._collect()
        while not self.stopping:
            self.wake.clear()
            with self.send_lock:
                start = time.monotonic()
                try:
                    self.send(self.scenario)
                except GatewayUnavailable:
                    # Retry with current readings, never queue stale measurements.
                    delay = min(0.5, self.interval_ms / 1000)
                else:
                    delay = max(0, self.interval_ms / 1000 - (time.monotonic() - start))
            if not self.stopping:
                self.wake.wait(delay)

    def _collect(self):
        sender = Thread(target=self._deliver, name=f"delivery-{self.gateway.instance_id}", daemon=True)
        sender.start()
        try:
            while not self.stopping:
                self.wake.clear()
                start = time.monotonic()
                try:
                    with self.sample_lock:
                        self.queue_sample()
                except GatewayUnavailable:
                    with self.stats_lock:
                        self.failures += 1
                if not self.stopping:
                    self.wake.wait(max(0, self.interval_ms / 1000 - (time.monotonic() - start)))
        finally:
            self.stopping = True
            self.ready.set()
            sender.join()

    def queue_sample(self, readings=None, uploaded_at=None):
        # Caller holds sample_lock. Older ticks remain durable while HTTP is blocked.
        frame = self._sample(self.scenario, readings, uploaded_at)
        if not self.paused:
            self.live = frame
            self.ready.set()

    def _receiver_ready(self):
        # A probe carries no measurements and can never acknowledge a queued frame.
        if self.receiver:
            if time.monotonic() < self.next_probe:
                return False
            try:
                self.check()
            except GatewayUnavailable:
                self.next_probe = time.monotonic() + self.probe_delay
                self.probe_delay = min(30, self.probe_delay * 2)
                self.outbox.failed()
                return False
            self.probe_delay = 1
            return True
        try:
            with local_response(self.port, "GET", "/api/health", 0.8) as response:
                return response.status == 200 and decode(response.read(256)).get("ok") is True
        except (HTTPException, OSError, ValueError, RecursionError):
            return False

    def _deliver(self):
        delay = None
        while not self.stopping:
            self.ready.wait(delay)
            delay = None
            with self.send_lock:
                with self.sample_lock:
                    self.ready.clear()
                    if self.stopping or self.paused:
                        continue
                    frame, self.live = self.live, None
                    if self.awaiting_live and frame is None:
                        continue
                if self.check_receiver:
                    # A connection attempt may finish after a receiver restarts. Only
                    # a frame sampled after that recovery belongs on the live route.
                    try:
                        ready = self._receiver_ready()
                    except GatewayUnavailable:  # A failed local retry counter write.
                        continue
                    if ready:
                        with self.sample_lock:
                            self.check_receiver = False
                            self.live = None
                            self.ready.clear()
                            self.wake.set()
                    continue
                try:
                    if frame is not None:
                        self._post_live(frame)
                    # At most one history batch per turn, after the live frame.
                    # Even sub-50ms timers must be able to drain their backlog.
                    oldest = self.outbox.status()["oldestAt"]
                    if (not self.stopping and oldest is not None and self.last_delivered is not None
                            and oldest < self.last_delivered):
                        self._replay()
                except GatewayUnavailable:
                    # Wait for the next live tick instead of spinning on a failed link.
                    continue
                oldest = self.outbox.status()["oldestAt"]
                if oldest is not None and self.last_delivered is not None and oldest < self.last_delivered:
                    delay = 0.05  # Pace batches and yield to scenario changes and fresh readings.
                elif oldest is None:
                    self.replay_error = None

    def _replay(self):
        # A successful sample clears the outbox's transient I/O flag, but does
        # not prove that the previous batch can be read or its ACK committed.
        try:
            batch = self.outbox.batch(self.last_delivered, now_ms())
        except GatewayUnavailable:
            self.replay_error = "未能读取历史补传批次"
            raise
        if not batch["frames"]:
            self.replay_error = None
            return
        sent = {frame["sentAt"] for frame in batch["frames"]}
        try:
            reply = self._post("/internal/telemetry-backfill", batch)
            accepted = reply.get("accepted")
            if (reply.get("ok") is not True or type(reply.get("sentAt")) is not int
                    or reply["sentAt"] != batch["sentAt"] or not isinstance(accepted, list) or not accepted
                    or any(type(at) is not int or at not in sent for at in accepted)
                    or len(set(accepted)) != len(accepted)):
                raise GatewayUnavailable
            review = _point_review(reply, batch, accepted) if self.gateway.mode == "ingest" else None
        except GatewayUnavailable as exc:
            self.replay_error = str(exc) or "客户平台未确认历史补传"
            self.outbox.failed()
            raise
        try:
            self.outbox.confirm(accepted, replay_at=now_ms(), review=review)
        except GatewayUnavailable:
            self.replay_error = "未能保存历史补传回执"
            raise
        self.replay_error = None

    def set_scenario(self, data):
        if (self.gateway.mode != "simulation" or data.get("action") != "setScenario"
                or not isinstance(data.get("scenario"), str) or data["scenario"] not in SCENARIOS):
            raise ValueError
        with self.send_lock:
            self.gateway.validate_request(data, control=True)
            timestamp = data["timestamp"]
            if timestamp < self.command_time or timestamp > now_ms():
                raise ValueError
            if timestamp > self.command_time:
                self.command_time = timestamp
                self.nonces.clear()
            if data["nonce"] in self.nonces:
                raise ValueError
            self.nonces.add(data["nonce"])
            return self.send(data["scenario"])

    def send(self, scenario):
        with self.sample_lock:
            if self.paused:
                raise GatewayUnavailable
            frame = self._sample(scenario)
            self.live = None
        return self._post_live(frame)

    def _sample(self, scenario, readings=None, uploaded_at=None):
        if self.stopping:
            raise GatewayUnavailable
        sent_at = now_ms()
        previous = self.outbox.last_sample if self.outbox else self.last_attempt
        if previous is not None and sent_at <= previous:
            # A device upload or scenario command can coincide with a timer tick.
            time.sleep(0.002)
            sent_at = now_ms()
            if sent_at <= previous:
                raise GatewayUnavailable
        gateway = self.gateway
        # A collision wait can push a borderline device timestamp outside the
        # freshness window. Never acknowledge a batch excluded from its frame.
        if uploaded_at is not None and not 0 <= sent_at - uploaded_at < FRESH_MS:
            raise ValueError
        samples = (gateway.sample(sent_at, scenario) if readings is None else
                   {k: pair for k, pair in readings.items() if 0 <= sent_at - pair[0] < FRESH_MS})
        frame = dict(gatewayId=gateway.instance_id, customerId=gateway.customer_id, mode=gateway.mode,
                     scenario=scenario, sentAt=sent_at, samples=samples)
        if self.binding_digest:
            frame["bindingDigest"] = self.binding_digest
        if gateway.mode == "simulation" and getattr(gateway, "point_table", None) and gateway.point_table.version:
            frame["pointTableVersion"] = gateway.point_table.version
        if gateway.mode == "simulation" and scenario != "offline" and not getattr(gateway, "bindings", ()):
            frame["energy"] = power_balance(samples["in1.p"][1], samples["pv1.p"][1],
                                            samples["ess1.p"][1], samples["ess1.soc"][1])
        if self.outbox:
            # A remote site cannot poll this loopback gateway. Report the queue
            # immediately before this reading, without replaying stale diagnostics.
            report = self.receiver and gateway.mode == "ingest"
            if report:
                status = self._queue_status()
                field_status = {k: status[k] for k in ("pending", "oldestAt", "latestAt", "bytes",
                                                         "replayed", "expired", "lastReplayAt", "retries", "healthy")}
                if self.binding_digest and len(encode(dict(frame, fieldStatus=field_status))) > MAX_FIELD_BYTES:
                    raise GatewayUnavailable("绑定通道帧超过大小限制，未确认采样。")
            self.outbox.append(frame, readings)
            if report:
                frame["fieldStatus"] = field_status
        return frame

    def _post_live(self, frame):
        sent_at = frame["sentAt"]
        with self.stats_lock:
            self.last_attempt = sent_at
            self.attempts += 1
        try:
            reply = self._post("/internal/telemetry", frame)
            if (reply.get("ok") is not True or type(reply.get("sentAt")) is not int
                    or reply["sentAt"] != sent_at):
                raise GatewayUnavailable
        except GatewayUnavailable as exc:
            with self.stats_lock:
                self.failures += 1
                self.live_error = str(exc) or "客户平台未确认实时上报"
                self.awaiting_live = True
            if self.outbox:
                self.check_receiver = True
                self.outbox.failed()
            raise
        if self.outbox:
            self.outbox.confirm([sent_at])
        with self.sample_lock, self.stats_lock:
            self.scenario = frame["scenario"]
            if self.live and self.live["scenario"] != self.scenario:
                # A timer tick captured the old scenario while its command was in flight.
                self.live = None
                self.wake.set()
            self.last_delivered = sent_at
            # Use the live frame the customer actually acknowledged. A table
            # edit during transmission or a backlog receipt cannot advance it.
            self.acknowledged_table = frame.get("pointTableVersion", 0)
            self.live_error = None
            self.check_receiver = False
            self.awaiting_live = False
            self.delivered += 1
        return sent_at

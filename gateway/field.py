"""Run the standalone field gateway with python -m gateway.field."""

import argparse
from dataclasses import dataclass, field, replace
import json
import os
from pathlib import Path
from secrets import token_urlsafe
import sqlite3
import sys
import webbrowser

from gateway.catalog import field_bindings, queue_route
from gateway.client import GatewayUnavailable
from gateway.protocol import decode, key_bytes
from gateway.operation_log import OperationLog, PrintConfig, load_print_config
from gateway.server import GatewayServer
from gateway.transport import Receiver
from service_health import validate_instance_id


DEFAULT_CONFIG = Path("deploy/field.local.json")


def initialize(path, simulation=False):
    config = dict(customerId="station-1", gatewayId="gw-1", mode="simulation" if simulation else "ingest",
                  receiverUrl="http://127.0.0.1:8765", port=8766, intervalMs=2000, secret=token_urlsafe(32))
    if not simulation:
        config["ingestToken"] = token_urlsafe(32)
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        with open(path, "x", encoding="utf-8", opener=lambda name, flags: os.open(name, flags, 0o600)) as stream:
            json.dump(config, stream, ensure_ascii=False, indent=2)
            stream.write("\n")
    except FileExistsError:
        raise ValueError("配置文件已存在，未覆盖。请编辑原配置或指定新文件。") from None


@dataclass(frozen=True)
class FieldConfig:
    customer_id: str
    gateway_id: str
    mode: str
    port: int
    interval_ms: int
    receiver: Receiver
    outbox_path: Path
    secret: str = field(repr=False)
    ingest_token: str | None = field(repr=False)
    bindings: tuple = field(default=(), repr=False)
    printing: PrintConfig | None = field(default=None, repr=False)

    def check(self):
        self.receiver.check(key_bytes(self.secret), self.customer_id, self.gateway_id, self.mode,
                            binding_digest=queue_route(self.bindings))

    def server(self):
        server = GatewayServer(self.port, instance_id=self.gateway_id, customer_id=self.customer_id, mode=self.mode,
                               interval_ms=self.interval_ms, receiver=self.receiver, outbox_path=self.outbox_path,
                               secret=self.secret, ingest_token=self.ingest_token, bindings=self.bindings or None)
        if self.printing:
            try:
                server.operation_log = OperationLog(self.printing)
            except (ValueError, OSError, sqlite3.Error):
                server.print_error = "打印队列无法打开，请检查目录和站点配置。"
        return server


def load_config(path):
    path = Path(path).resolve()
    with path.open("rb") as stream:
        raw = stream.read(16385)
    try:
        if len(raw) > 16384:
            raise ValueError
        data = decode(raw.removeprefix(b"\xef\xbb\xbf"))
    except (ValueError, RecursionError):
        raise ValueError("配置需要 UTF-8 JSON 对象，不能有重复字段，最大 16 KiB。") from None
    required = {"customerId", "gatewayId", "mode", "receiverUrl", "secret"}
    if not required <= data.keys() or data.keys() - required - {
            "port", "intervalMs", "caFile", "ingestToken", "bindings", "operationPrinting"}:
        raise ValueError("配置缺少必要字段或含未知字段，请与 --init 生成的配置核对。")
    customer_id = validate_instance_id(data["customerId"])
    gateway_id = validate_instance_id(data["gatewayId"])
    mode = data["mode"]
    if mode not in ("ingest", "simulation"):
        raise ValueError("mode 需要 ingest 或 simulation。")
    port, interval = data.get("port", 8766), data.get("intervalMs", 2000)
    if type(port) is not int or not 1 <= port <= 65535:
        raise ValueError("port 应为 1 到 65535 的本机端口。")
    if type(interval) is not int or not 200 <= interval < 8000:
        raise ValueError("intervalMs 应为 200 到 7999 之间的整数毫秒。")
    if "bindings" in data and mode != "ingest":
        raise ValueError("现场设备绑定只适用于设备上报模式。")
    bindings = field_bindings(data["bindings"], gateway_id) if "bindings" in data else ()
    key_bytes(data["secret"])
    token = data.get("ingestToken")
    if mode == "ingest" or "ingestToken" in data:
        try:
            key_bytes(token)
        except ValueError:
            raise ValueError("ingestToken 需要 32 至 256 个字母、数字、短横线或下划线。") from None
        if data["secret"] == token:
            raise ValueError("ingestToken 必须与 secret 不同。")
    ca = data.get("caFile")
    if "caFile" in data:
        if not isinstance(ca, str) or not ca.strip() or "\0" in ca:
            raise ValueError("caFile 应为 CA 证书文件路径。")
        ca = str(path.parent / ca)
    receiver = Receiver(data["receiverUrl"], ca)
    if receiver.host in ("localhost", "127.0.0.1") and receiver.port == port:
        raise ValueError("接收端口不能与现场监听端口相同。")
    queue = path.parent / ".runtime" / (path.name + ".sqlite3")
    config = FieldConfig(customer_id, gateway_id, mode, port, interval, receiver, queue, data["secret"], token, bindings)
    if "operationPrinting" in data:
        name = data["operationPrinting"]
        if not isinstance(name, str) or not name.strip() or "\0" in name:
            raise ValueError("operationPrinting 应为本地打印配置文件路径。")
        config = replace(config, printing=load_print_config(path.parent / name, owner=config))
    return config


def main(argv=None):
    parser = argparse.ArgumentParser(description="汇能现场网关 · 本机采集与签名转发")
    parser.add_argument("--config", type=Path, default=DEFAULT_CONFIG, help=f"配置路径，默认 {DEFAULT_CONFIG}")
    action = parser.add_mutually_exclusive_group()
    action.add_argument("--init", action="store_true", help="生成含随机密钥的配置，不覆盖原文件")
    action.add_argument("--check", action="store_true", help="仅执行签名连接测试，不上传测点")
    action.add_argument("--open", action="store_true", help="运行并打开本机状态页")
    parser.add_argument("--simulation", action="store_true", help="与 --init 一起生成仿真配置")
    args = parser.parse_args(argv)
    if args.simulation and not args.init:
        parser.error("--simulation 仅用于 --init，运行模式由配置文件指定。")
    try:
        if args.init:
            initialize(args.config, args.simulation)
            print(f"已创建 {args.config}。请限制配置文件访问权限，并与接收端核对站点、网关、模式和签名密钥。")
            return 0
        config = load_config(args.config)
        if args.check:
            config.check()
            print(f"连接测试通过，签名回执已验证，耗时 {config.receiver.status()['roundTripMs']} ms。")
            return 0
        with config.server() as server:
            url = f"http://127.0.0.1:{server.server_port}/"
            print(f"现场网关 {config.customer_id} / {config.gateway_id} ({config.mode}) → {config.receiver.url}")
            print(f"本机状态页 {url}  按 Ctrl+C 停止。", flush=True)
            if args.open:
                webbrowser.open(url)
            server.serve_forever()
    except KeyboardInterrupt:
        print("现场网关已停止。")
    except (ValueError, GatewayUnavailable) as exc:
        print(f"现场网关错误：{exc}", file=sys.stderr)
        return 1
    except OSError:
        print("现场网关错误：请检查配置文件路径、读写权限及本机端口占用。", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())

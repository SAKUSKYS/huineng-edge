"""Authenticated field upload to a single HTTPS origin or literal loopback."""

from contextlib import closing, suppress
from http.client import HTTPConnection, HTTPException, HTTPSConnection
import ipaddress
import re
from secrets import token_hex
import socket
import ssl
from threading import Lock, Timer
import time
from urllib.parse import urlsplit

from gateway.client import GatewayUnavailable, verified_reply
from gateway.protocol import SIGNATURE, encode, now_ms, signature


PROBE = "/internal/telemetry-probe"


def parse_origin(url):
    invalid = ValueError("接收地址应为 https://主机[:端口]，仅 127.0.0.1 可用 HTTP。请勿包含路径或凭证。")
    if not isinstance(url, str) or not re.fullmatch(r"https?://[A-Za-z0-9.\-:\[\]]+/?", url):
        raise invalid
    try:
        parts = urlsplit(url)
        host, port = parts.hostname, parts.port
    except ValueError:
        raise invalid from None
    secure = parts.scheme == "https"
    if not host or port == 0 or (not secure and host not in ("127.0.0.1", "localhost")):
        raise invalid
    if ":" in host:
        try:
            ipaddress.IPv6Address(host)
        except ValueError:
            raise invalid from None
        authority = f"[{host}]"
    else:
        if len(host) > 253 or not all(re.fullmatch(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?", label)
                                     for label in host.split(".")):
            raise invalid
        authority = host
    if parts.netloc.lower() != authority + (f":{port}" if port else ""):
        raise invalid
    if not secure:
        # Never resolve localhost for a plaintext connection.
        host = authority = "127.0.0.1"
    port = port or (443 if secure else 80)
    return f"{parts.scheme}://{authority}:{port}", host, port, secure


def _interrupt(sock):
    with suppress(OSError):
        sock.shutdown(socket.SHUT_RDWR)


class Receiver:
    def __init__(self, url, ca_file=None):
        self.url, self.host, self.port, self.secure = parse_origin(url)
        self.context = None
        if self.secure:
            try:
                self.context = ssl.create_default_context(cafile=ca_file)
            except (OSError, ValueError):
                raise ValueError("无法读取接收端 CA 证书，请检查 PEM 证书文件。") from None
        elif ca_file is not None:
            raise ValueError("仅 HTTPS 接收地址支持配置 caFile。")
        self.lock = Lock()
        self.probe_lock = Lock()
        self.info = dict(receiverUrl=self.url, secure=self.secure, lastCheckAt=None,
                         lastCheckOk=None, roundTripMs=None, lastError=None)

    def status(self):
        with self.lock:
            return self.info.copy()

    def post(self, path, key, data):
        try:
            return self._request(path, key, data)
        except GatewayUnavailable as exc:
            error = str(exc)
        except ssl.SSLCertVerificationError:
            error = "证书校验失败，请检查接收地址、CA 和系统时间。"
        except ssl.SSLError:
            error = "TLS 握手失败，请检查服务端 HTTPS 配置。"
        except socket.gaierror:
            error = "无法解析接收地址，请检查域名和 DNS。"
        except TimeoutError:
            error = "接收端响应超时，请检查网络和服务状态。"
        except OSError:
            error = "无法连接接收端，请检查网络、端口和服务状态。"
        except (HTTPException, ValueError, TypeError, RecursionError, OverflowError):
            error = "接收端回执格式或签名无效，请核对接收服务和密钥。"
        # Do not echo a remote error body, a URL from a redirect, or a certificate path.
        raise GatewayUnavailable(error)

    def _request(self, path, key, data):
        body = encode(data)
        headers = {"Content-Type": "application/json", "Connection": "close", SIGNATURE: signature(key, body)}
        # Direct HTTP(S)Connection never follows redirects or environment proxies.
        timeout = 4 if self.secure else 2
        conn = (HTTPSConnection(self.host, self.port, timeout=timeout, context=self.context)
                if self.secure else HTTPConnection(self.host, self.port, timeout=timeout))
        with closing(conn):
            conn.connect()
            timer = Timer(timeout, _interrupt, (conn.sock,))
            timer.start()
            try:
                conn.request("POST", path, body=body, headers=headers)
                with conn.getresponse() as response:
                    code = response.status
                    if 300 <= code < 400:
                        raise GatewayUnavailable("已拒绝接收端重定向，请填写最终接收地址。")
                    if code in (401, 403):
                        raise GatewayUnavailable(f"接收端拒绝认证（HTTP {code}），请核对网关密钥和访问权限。")
                    if code in (400, 409):
                        raise GatewayUnavailable(f"接收端拒收（HTTP {code}），请核对站点、网关、模式和两端时钟。")
                    if code != 200:
                        raise GatewayUnavailable(f"接收端返回 HTTP {code}，请核对服务地址和版本。")
                    return verified_reply(response, key, body)
            finally:
                timer.cancel()

    def check(self, key, customer_id, gateway_id, mode, *, binding_digest=None):
        with self.probe_lock:
            started = time.monotonic()
            data = dict(customerId=customer_id, gatewayId=gateway_id, mode=mode,
                        sentAt=now_ms(), nonce=token_hex(16))
            if binding_digest is not None:
                data["bindingDigest"] = binding_digest
            error = None
            try:
                reply = self.post(PROBE, key, data)
                if (reply.get("ok") is not True or reply.get("nonce") != data["nonce"]
                        or type(reply.get("sentAt")) is not int or reply["sentAt"] != data["sentAt"]):
                    raise GatewayUnavailable("接收端探测回执与请求不匹配。")
            except GatewayUnavailable as exc:
                error = str(exc)
            elapsed = round((time.monotonic() - started) * 1000)
            with self.lock:
                self.info.update(lastCheckAt=now_ms(), lastCheckOk=error is None,
                                 lastError=error, roundTripMs=elapsed)
            if error:
                raise GatewayUnavailable(error)

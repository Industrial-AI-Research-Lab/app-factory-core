"""Synthetic listeners and real socket probes, executed only in Kubernetes pods."""

import concurrent.futures
import errno
import json
import os
import socket
import socketserver
import struct
import sys
import threading

GREETING = b"netpol-test-ready\n"
TIMEOUT = 1.5


def dns_request():
    name = b"".join(
        bytes([len(part)]) + part
        for part in b"kubernetes.default.svc.cluster.local".split(b".")
    )
    token = os.urandom(2)
    return token + struct.pack("!HHHHH", 0x0100, 1, 0, 0, 0) + name + b"\0\0\1\0\1"


def receive(sock, size):
    data = b""
    while len(data) < size:
        chunk = sock.recv(size - len(data))
        if not chunk:
            raise ValueError("listener closed without a complete response")
        data += chunk
    return data


def query_dns(host, transport):
    packet = dns_request()
    if transport == "udp":
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
            sock.settimeout(TIMEOUT)
            sock.connect((host, 53))
            sock.send(packet)
            response = sock.recv(4096)
    else:
        with socket.create_connection((host, 53), timeout=TIMEOUT) as sock:
            sock.sendall(struct.pack("!H", len(packet)) + packet)
            response = receive(sock, struct.unpack("!H", receive(sock, 2))[0])
    if len(response) < 12 or response[:2] != packet[:2]:
        raise ValueError("invalid DNS response ID/header")
    flags, _, answers, _, _ = struct.unpack("!HHHHH", response[2:12])
    if not flags & 0x8000 or flags & 0x000F or answers == 0:
        raise ValueError("DNS did not return a successful answer")


def check(case):
    result = {"id": case["id"], "status": "reachable"}
    try:
        if case["protocol"] in ("dns-udp", "dns-tcp"):
            query_dns(case["host"], case["protocol"].split("-")[1])
        else:
            with socket.create_connection(
                (case["host"], case["port"]), timeout=TIMEOUT
            ) as sock:
                if receive(sock, len(GREETING)) != GREETING:
                    raise ValueError("unexpected listener response")
    except (TimeoutError, PermissionError) as exc:
        result.update(status="blocked", detail=type(exc).__name__)
    except OSError as exc:
        blocked = exc.errno in (
            errno.EHOSTUNREACH,
            errno.ENETUNREACH,
            errno.EACCES,
            errno.EPERM,
        )
        result.update(
            status="blocked" if blocked else "error",
            detail=f"{type(exc).__name__}:{exc.errno}",
        )
    except ValueError as exc:
        result.update(status="error", detail=str(exc))
    return result


def dns_answer(packet):
    # Echo the question with one synthetic A answer. This is only for decoy DNS pods.
    return (
        packet[:2]
        + struct.pack("!HHHHH", 0x8180, 1, 1, 0, 0)
        + packet[12:]
        + (b"\xc0\x0c\0\1\0\1\0\0\0\0\0\4\x01\x02\x03\x04")
    )


class TCPHandler(socketserver.BaseRequestHandler):
    def handle(self):
        self.request.settimeout(3)
        try:
            if self.server.server_address[1] == 53:
                size = struct.unpack("!H", receive(self.request, 2))[0]
                answer = dns_answer(receive(self.request, size))
                self.request.sendall(struct.pack("!H", len(answer)) + answer)
            else:
                self.request.sendall(GREETING)
        except (OSError, ValueError):
            # A connection can be closed by a readiness check or a cancelled probe.
            return


class UDPHandler(socketserver.BaseRequestHandler):
    def handle(self):
        packet, sock = self.request
        sock.sendto(dns_answer(packet), self.client_address)


class TCPServer(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True


def serve():
    servers = [
        TCPServer(("0.0.0.0", port), TCPHandler)
        for port in (53, 80, 443, 5432, 8080, 8081)
    ]
    servers.append(socketserver.ThreadingUDPServer(("0.0.0.0", 53), UDPHandler))
    for server in servers:
        threading.Thread(target=server.serve_forever, daemon=True).start()
    print("[NETPOL] all synthetic listeners ready", flush=True)
    threading.Event().wait()


if __name__ == "__main__":
    if sys.argv[1] == "serve":
        serve()
    else:
        cases = json.load(sys.stdin)
        with concurrent.futures.ThreadPoolExecutor(max_workers=16) as executor:
            print(json.dumps(list(executor.map(check, cases))))

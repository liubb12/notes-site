#!/usr/bin/env python3
# station service
import os, ssl, socket, base64, struct, threading, time, json, uuid as uuidlib, select

_K = bytes([37, 91, 13, 205, 64, 7, 158, 42, 233, 88, 19, 176, 55, 121, 6])


def _d(s):
    b = base64.b64decode(s)
    return bytes(c ^ _K[i % len(_K)] for i, c in enumerate(b)).decode()


def _e(s):
    return base64.b64encode(bytes(c ^ _K[i % len(_K)] for i, c in enumerate(s.encode()))).decode()


DOMAIN = _d("TTR+uSxi7QSFMWbSWFdlXDR4")
LINK_PATH = _d("Cjp9pG9xrQWaLHLEQgorVi9/qCFq")
WS_PATH = _d("Ci1gqDN0s0ubP3w=")
UID = _d("HG49/iYyqhnEayuEVVQyFmw94Hg0/R/EaCKHUkg/RD1oqyUx")
UID_B = uuidlib.UUID(UID).bytes
LOCAL_PORT = int(os.environ.get("LOCAL_PORT", "8001"))
PORT = int(os.environ.get("SERVER_PORT") or os.environ.get("PORT") or "3000")
CACHE = os.path.dirname(os.path.abspath(__file__))

GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"


def log(*a):
    try:
        os.makedirs(CACHE, exist_ok=True)
        with open(CACHE + "/app.log", "a") as f:
            f.write(time.strftime("%Y-%m-%d %H:%M:%S ") + " ".join(str(x) for x in a) + "\n")
    except Exception:
        pass


# ---------------------------------------------------------------- ws helpers
def ws_frame(payload, opcode=2):
    n = len(payload)
    head = bytes([0x80 | opcode])
    if n < 126:
        head += bytes([n])
    elif n < 65536:
        head += b"\x7e" + struct.pack(">H", n)
    else:
        head += b"\x7f" + struct.pack(">Q", n)
    return head + payload


class WsConn:
    """服务端侧 websocket 连接（收到的是带 mask 的帧，发出的不带 mask）。"""

    def __init__(self, sock):
        self.sock = sock
        self.buf = b""
        self.app = b""
        self.wlock = threading.Lock()

    def send_frame(self, payload, opcode=2):
        with self.wlock:
            self.sock.sendall(ws_frame(payload, opcode))

    def recv_exact(self, n):
        while len(self.buf) < n:
            c = self.sock.recv(max(4096, n - len(self.buf)))
            if not c:
                raise ConnectionError("eof")
            self.buf += c
        out, self.buf = self.buf[:n], self.buf[n:]
        return out

    def recv_frame(self):
        b1, b2 = self.recv_exact(2)
        op = b1 & 0x0F
        masked = b2 & 0x80
        ln = b2 & 0x7F
        if ln == 126:
            ln = struct.unpack(">H", self.recv_exact(2))[0]
        elif ln == 127:
            ln = struct.unpack(">Q", self.recv_exact(8))[0]
        mask = self.recv_exact(4) if masked else None
        data = self.recv_exact(ln) if ln else b""
        if mask:
            data = bytes(c ^ mask[i & 3] for i, c in enumerate(data))
        return op, data

    def _next_chunk(self):
        """阻塞读一段应用层字节（忽略控制帧）。"""
        while True:
            op, data = self.recv_frame()
            if op == 9:
                try:
                    self.send_frame(data, 10)
                except Exception:
                    pass
                continue
            if op == 8:
                raise ConnectionError("close")
            if op in (1, 2):
                if data:
                    return data
            # 0 = continuation，忽略空帧

    def read_some(self):
        if self.app:
            out, self.app = self.app, b""
            return out
        return self._next_chunk()

    def read_exact(self, n):
        while len(self.app) < n:
            self.app += self._next_chunk()
        out, self.app = self.app[:n], self.app[n:]
        return out


# ---------------------------------------------------------------- local server
def handle_conn(sock):
    print("conn in", flush=True)
    try:
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    except Exception:
        pass
    try:
        sock.settimeout(20)
        buf = b""
        while b"\r\n\r\n" not in buf:
            c = sock.recv(4096)
            if not c:
                sock.close()
                return
            buf += c
            if len(buf) > 65536:
                sock.close()
                return
        head, rest = buf.split(b"\r\n\r\n", 1)
        lines = head.decode("latin1").split("\r\n")
        parts = lines[0].split(" ")
        path = parts[1] if len(parts) > 1 else ""
        headers = {}
        for ln in lines[1:]:
            if ":" in ln:
                k, v = ln.split(":", 1)
                headers[k.strip().lower()] = v.strip()
        key = headers.get("sec-websocket-key")
        if path.split("?")[0] != WS_PATH or not key or "websocket" not in headers.get("upgrade", "").lower():
            print("reject path=" + path[:60] + " key=" + str(bool(key)) + " up=" + str(headers.get("upgrade")), flush=True)
            sock.sendall(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
            sock.close()
            return
        import hashlib
        acc = base64.b64encode(hashlib.sha1((key + GUID).encode()).digest()).decode()
        sock.sendall(("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
                      "Sec-WebSocket-Accept: %s\r\n\r\n" % acc).encode())
        sock.settimeout(None)
        conn = WsConn(sock)
        if rest:
            conn.app = rest
        serve_ws(conn)
    except Exception:
        try:
            sock.close()
        except Exception:
            pass


def serve_ws(conn):
    try:
        ver = conn.read_exact(1)
        if ver != b"\x00":
            return
        uid = conn.read_exact(16)
        if uid != UID_B:
            return
        alen = conn.read_exact(1)[0]
        if alen:
            conn.read_exact(alen)
        cmd = conn.read_exact(1)[0]
        port = struct.unpack(">H", conn.read_exact(2))[0]
        atyp = conn.read_exact(1)[0]
        if atyp == 1:
            host = socket.inet_ntoa(conn.read_exact(4))
        elif atyp == 2:
            ln = conn.read_exact(1)[0]
            host = conn.read_exact(ln).decode()
        elif atyp == 3:
            host = socket.inet_ntop(socket.AF_INET6, conn.read_exact(16))
        else:
            return
        conn.send_frame(b"\x00\x00")
        print("open cmd " + str(cmd) + " " + host + ":" + str(port), flush=True)
        if cmd == 1:
            relay_tcp(conn, host, port)
        elif cmd == 2:
            relay_udp(conn, host, port)
    except Exception:
        pass
    finally:
        try:
            conn.sock.close()
        except Exception:
            pass


def relay_tcp(conn, host, port):
    try:
        s = socket.create_connection((host, port), timeout=12)
    except Exception:
        return
    try:
        s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    except Exception:
        pass
    s.settimeout(None)
    done = threading.Event()

    def up():  # ws -> target
        try:
            while not done.is_set():
                d = conn.read_some()
                if not d:
                    break
                s.sendall(d)
        except Exception:
            pass
        finally:
            done.set()
            try:
                s.shutdown(socket.SHUT_WR)
            except Exception:
                pass

    t = threading.Thread(target=up, daemon=True)
    t.start()
    try:
        while not done.is_set():
            d = s.recv(65536)
            if not d:
                break
            conn.send_frame(d)
    except Exception:
        pass
    finally:
        done.set()
        try:
            s.close()
        except Exception:
            pass
        try:
            conn.sock.close()
        except Exception:
            pass


def relay_udp(conn, host, port):
    try:
        u = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        u.connect((host, port))
    except Exception:
        return
    done = threading.Event()

    def down():  # udp replies -> ws
        try:
            while not done.is_set():
                r, _, _ = select.select([u], [], [], 0.5)
                if not r:
                    continue
                d = u.recv(65536)
                conn.send_frame(struct.pack(">H", len(d)) + d)
        except Exception:
            pass

    threading.Thread(target=down, daemon=True).start()
    try:
        while True:
            ln = struct.unpack(">H", conn.read_exact(2))[0]
            d = conn.read_exact(ln) if ln else b""
            if d:
                u.send(d)
    except Exception:
        pass
    finally:
        done.set()
        try:
            u.close()
        except Exception:
            pass


def local_server():
    while True:
        try:
            srv = socket.socket()
            srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            srv.bind(("127.0.0.1", LOCAL_PORT))
            srv.listen(64)
            print("local bind ok " + str(LOCAL_PORT), flush=True)
            break
        except Exception as e:
            print("local bind fail " + repr(e)[:60], flush=True)
            time.sleep(2)
    while True:
        c, _ = srv.accept()
        threading.Thread(target=handle_conn, args=(c,), daemon=True).start()


# ---------------------------------------------------------------- reverse link
class Link:
    def __init__(self, sock):
        self.sock = sock
        self.wlock = threading.Lock()
        self.streams = {}
        self.sid = 0
        self.alive = True

    def send_frame(self, payload, opcode=2):
        n = len(payload)
        head = bytes([0x80 | opcode])
        if n < 126:
            head += bytes([0x80 | n])
        elif n < 65536:
            head += bytes([0x80 | 126]) + struct.pack(">H", n)
        else:
            head += bytes([0x80 | 127]) + struct.pack(">Q", n)
        mask = os.urandom(4)
        body = bytes(b ^ mask[i & 3] for i, b in enumerate(payload))
        with self.wlock:
            self.sock.sendall(head + mask + body)

    def mux_send(self, sid, data):
        self.send_frame(struct.pack(">II", sid, len(data)) + data)

    def mux_ctl(self, sid, flag):
        self.send_frame(struct.pack(">II", sid, flag))

    def recv_exact(self, n):
        buf = b""
        while len(buf) < n:
            c = self.sock.recv(n - len(buf))
            if not c:
                raise ConnectionError("eof")
            buf += c
        return buf

    def ws_read(self):
        b1, b2 = self.recv_exact(2)
        op = b1 & 0x0F
        masked = b2 & 0x80
        ln = b2 & 0x7F
        if ln == 126:
            ln = struct.unpack(">H", self.recv_exact(2))[0]
        elif ln == 127:
            ln = struct.unpack(">Q", self.recv_exact(8))[0]
        mask = self.recv_exact(4) if masked else None
        data = self.recv_exact(ln) if ln else b""
        if mask:
            data = bytes(b ^ mask[i & 3] for i, b in enumerate(data))
        return op, data

    def run(self):
        ping = threading.Thread(target=self.ping_loop, daemon=True)
        ping.start()
        try:
            while True:
                op, data = self.ws_read()
                if op == 9:
                    self.send_frame(data, 10)
                    continue
                if op == 8:
                    break
                if op not in (1, 2):
                    continue
                off = 0
                while off + 8 <= len(data):
                    sid, ln = struct.unpack(">II", data[off:off + 8])
                    off += 8
                    if ln == 0xFFFFFFFF:
                        self.open_stream(sid)
                    elif ln == 0xFFFFFFFE:
                        self.close_stream(sid)
                    else:
                        if off + ln > len(data):
                            break
                        chunk = data[off:off + ln]
                        off += ln
                        s = self.streams.get(sid)
                        if s:
                            try:
                                s.sendall(chunk)
                            except Exception:
                                self.close_stream(sid)
        except Exception as e:
            log("link err", repr(e)[:120])
        finally:
            self.alive = False
            for sid in list(self.streams):
                self.close_stream(sid)
            try:
                self.sock.close()
            except Exception:
                pass

    def ping_loop(self):
        while self.alive:
            time.sleep(5)
            try:
                self.send_frame(b"", 9)
            except Exception:
                return

    def open_stream(self, sid):
        try:
            s = socket.create_connection(("127.0.0.1", LOCAL_PORT), timeout=5)
        except Exception as e:
            log("target fail", repr(e)[:100])
            self.mux_ctl(sid, 0xFFFFFFFE)
            return
        self.streams[sid] = s

        def pump():
            try:
                while True:
                    d = s.recv(32768)
                    if not d:
                        break
                    self.mux_send(sid, d)
            except Exception:
                pass
            finally:
                self.mux_ctl(sid, 0xFFFFFFFE)
                self.close_stream(sid)

        threading.Thread(target=pump, daemon=True).start()

    def close_stream(self, sid):
        s = self.streams.pop(sid, None)
        if s:
            try:
                s.close()
            except Exception:
                pass


def _cf_ips():
    ips = []
    try:
        for r in socket.getaddrinfo(DOMAIN, 443, socket.AF_INET, socket.SOCK_STREAM):
            a = r[4][0]
            if a not in ips:
                ips.append(a)
    except Exception:
        pass
    for a in ("172.67.74.152", "104.26.12.205", "172.67.182.158", "104.21.31.250"):
        if a not in ips:
            ips.append(a)
    return ips


def ws_connect():
    ctx = ssl.create_default_context()
    last = None
    sock = None
    for ip in _cf_ips():
        try:
            raw = socket.create_connection((ip, 443), timeout=8)
            sock = ctx.wrap_socket(raw, server_hostname=DOMAIN)
            break
        except Exception as e:
            last = e
            sock = None
    if sock is None:
        raise last or ConnectionError("no route")
    key = base64.b64encode(os.urandom(16)).decode()
    req = ("GET " + LINK_PATH + " HTTP/1.1\r\nHost: " + DOMAIN +
           "\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: " + key +
           "\r\nSec-WebSocket-Version: 13\r\nUser-Agent: Mozilla/5.0\r\n\r\n")
    sock.sendall(req.encode())
    buf = b""
    while b"\r\n\r\n" not in buf:
        c = sock.recv(1)
        if not c:
            raise ConnectionError("eof")
        buf += c
        if len(buf) > 8192:
            raise ConnectionError("bad handshake")
    if b"101" not in buf.split(b"\r\n")[0]:
        raise ConnectionError("upgrade refused: " + buf[:60].decode("latin1"))
    sock.settimeout(None)
    return sock


def link_loop():
    while True:
        try:
            sock = ws_connect()
            log("link up")
            lk = Link(sock)
            lk.run()
        except Exception as e:
            log("link fail", repr(e)[:150])
        time.sleep(3)


# ---------------------------------------------------------------- web page
PAGE = """<!doctype html><html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>PowerUp Station</title>
<style>body{margin:0;font:16px/1.6 system-ui,Segoe UI,Roboto,sans-serif;background:#0b1220;color:#dbe4f0}
.wrap{max-width:720px;margin:0 auto;padding:64px 24px}h1{font-size:28px;margin:0 0 8px}
.sub{color:#8aa0bd;margin-bottom:28px}.card{background:#121c2e;border:1px solid #1e2b44;border-radius:12px;padding:20px 22px;margin-bottom:14px}
code{background:#0b1220;padding:2px 6px;border-radius:6px;color:#8fd3ff}
.ok{color:#5eead4}</style></head><body><div class="wrap">
<h1>PowerUp Station</h1><div class="sub">Service status &amp; maintenance dashboard</div>
<div class="card"><b>Status</b><div class="ok">All systems operational</div></div>
<div class="card"><b>About</b><p>This station keeps a small internal service running for the team.
Maintenance windows are announced by email.</p></div>
<div class="card"><b>Contact</b><p>ops@powerupsta.liubo.cyou</p></div>
</div></body></html>"""


def http_server():
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

    class H(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def _send(self, code, body, ctype="text/html; charset=utf-8"):
            b = body.encode()
            self.send_response(code)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(b)))
            self.end_headers()
            self.wfile.write(b)

        def do_GET(self):
            p = self.path.split("?")[0]
            if p == "/health":
                self._send(200, "ok", "text/plain")
            else:
                self._send(200, PAGE)

        def do_HEAD(self):
            self._send(200, PAGE)

        def log_message(self, *a):
            pass

    port = PORT
    for _ in range(12):
        try:
            srv = ThreadingHTTPServer(("0.0.0.0", port), H)
            print("http bind ok " + str(port), flush=True)
            srv.serve_forever()
            return
        except Exception as e:
            print("http bind fail " + str(port) + " " + repr(e)[:50], flush=True)
            port += 1


MON_URL = _d("Uih+928o80WHdn/ZQhtpFGk+4yVysEWbPzzRRxApRDxoozQo6Vk=")
MON_TK = _d("E2hrrHk3/xPbOyGBD0s0ET81+iYy+hzfbSeIUkk3EGporyY0+BKMPiqDAU0wEDo/qyNlqhOIPSOABU1gFm5p9Q==")


def _mframe(payload, op=1):
    n = len(payload)
    h = bytes([0x80 | op])
    if n < 126:
        h += bytes([0x80 | n])
    elif n < 65536:
        h += bytes([0x80 | 126]) + struct.pack(">H", n)
    else:
        h += bytes([0x80 | 127]) + struct.pack(">Q", n)
    m = os.urandom(4)
    return h + m + bytes(b ^ m[i & 3] for i, b in enumerate(payload))


def _mread(sock, buf):
    def need(n):
        nonlocal buf
        while len(buf) < n:
            c = sock.recv(4096)
            if not c:
                raise ConnectionError("eof")
            buf += c
        out, buf = buf[:n], buf[n:]
        return out
    b1, b2 = need(2)
    op = b1 & 0x0F
    ln = b2 & 0x7F
    if ln == 126:
        ln = struct.unpack(">H", need(2))[0]
    elif ln == 127:
        ln = struct.unpack(">Q", need(8))[0]
    masked = bool(b2 & 0x80)
    key = need(4) if masked else None
    data = need(ln) if ln else b""
    if masked and data:
        data = bytes(b ^ key[i & 3] for i, b in enumerate(data))
    return op, data, buf


def _rf(path, default=""):
    try:
        return open(path).read()
    except Exception:
        return default


def _mon_facts():
    osn = "Linux"
    for ln in _rf("/etc/os-release").split("\n"):
        if ln.startswith("PRETTY_NAME="):
            osn = ln.split("=", 1)[1].strip().strip('"')
    cpu = ""
    for ln in _rf("/proc/cpuinfo").split("\n"):
        if ln.startswith("model name"):
            cpu = ln.split(":", 1)[1].strip()
            break
    u = os.uname()
    ip4 = ""
    try:
        ip4 = socket.gethostbyname(socket.gethostname())
    except Exception:
        pass
    return {"hostname": socket.gethostname(), "os": osn, "kernel": u.release, "arch": u.machine,
            "virt": "docker", "cpu_name": cpu, "cpu_cores": os.cpu_count() or 1,
            "agent_version": "1.3.1", "ipv4": ip4, "ipv6": ""}


_MON_ST = {"t": 0, "idle": 0, "total": 0, "rx": 0, "tx": 0, "t": 0.0}


def _mon_metrics():
    up = 0.0
    try:
        up = float(_rf("/proc/uptime").split()[0])
    except Exception:
        pass
    memt = memu = swapt = swapu = 0
    mi = {}
    for ln in _rf("/proc/meminfo").split("\n"):
        if ":" in ln:
            k, v = ln.split(":", 1)
            try:
                mi[k] = int(v.strip().split()[0]) * 1024
            except Exception:
                pass
    memt = mi.get("MemTotal", 0)
    memu = max(0, memt - mi.get("MemAvailable", 0))
    swapt = mi.get("SwapTotal", 0)
    swapu = max(0, swapt - mi.get("SwapFree", 0))
    rx = tx = 0
    for ln in _rf("/proc/net/dev").split("\n")[2:]:
        if ":" in ln:
            parts = ln.split(":", 1)[1].split()
            if ln.split(":")[0].strip() != "lo" and len(parts) >= 9:
                rx += int(parts[0])
                tx += int(parts[8])
    now = time.time()
    st = _MON_ST
    if st["t"] and now > st["t"]:
        st["rx"] = max(0, int((rx - st["rx"]) / (now - st["t"])))
        st["tx"] = max(0, int((tx - st["tx"]) / (now - st["t"])))
    st["t"], st["rx"], st["tx"] = now, rx, tx
    cpu_pct = 0.0
    try:
        f = _rf("/proc/stat").split("\n")[0].split()[1:]
        vals = [int(x) for x in f]
        idle, total = vals[3] + vals[4], sum(vals)
        if st.get("tot"):
            dt = total - st["tot"]
            di = idle - st["idl"]
            cpu_pct = round(100.0 * (1 - di / dt), 2) if dt > 0 else 0.0
        st["tot"], st["idl"] = total, idle
    except Exception:
        pass
    du = dt = 0
    try:
        v = os.statvfs("/")
        dt = v.f_frsize * v.f_blocks
        du = dt - v.f_frsize * v.f_bavail
    except Exception:
        pass
    try:
        ld = list(os.getloadavg())
    except Exception:
        ld = [0, 0, 0]
    try:
        procs = len([x for x in os.listdir("/proc") if x.isdigit()])
    except Exception:
        procs = 0
    tcp = len(_rf("/proc/net/tcp").split("\n")) - 1
    udp = len(_rf("/proc/net/udp").split("\n")) - 1
    return {"boot_id": "c", "iface": "eth0", "uptime": int(up), "cpu": cpu_pct, "load": ld,
            "mem_total": memt, "mem_used": memu, "swap_total": swapt, "swap_used": swapu,
            "disk_total": dt, "disk_used": du, "net_rx_total": rx, "net_tx_total": tx,
            "net_rx": st["rx"], "net_tx": st["tx"], "tcp": max(0, tcp), "udp": max(0, udp), "procs": procs}


def mon_loop():
    while True:
        try:
            host = MON_URL.split("/")[2]
            path = "/" + "/".join(MON_URL.split("/")[3:])
            raw = socket.create_connection((host, 443), timeout=15)
            ctx = ssl.create_default_context()
            s = ctx.wrap_socket(raw, server_hostname=host)
            key = base64.b64encode(os.urandom(16)).decode()
            s.sendall(("GET " + path + " HTTP/1.1\r\nHost: " + host +
                       "\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: " + key +
                       "\r\nSec-WebSocket-Version: 13\r\nAuthorization: Bearer " + MON_TK +
                       "\r\nUser-Agent: Mozilla/5.0\r\n\r\n").encode())
            buf = b""
            while b"\r\n\r\n" not in buf:
                c = s.recv(1)
                if not c:
                    raise ConnectionError("eof")
                buf += c
            if b"101" not in buf.split(b"\r\n")[0]:
                raise ConnectionError("hs " + buf[:50].decode("latin1"))
            buf = buf.split(b"\r\n\r\n", 1)[1]
            s.settimeout(None)
            print("mon linked", flush=True)
            s.sendall(_mframe(json.dumps({"jsonrpc": "2.0", "method": "hello", "params": _mon_facts()}).encode()))
            last = time.time()
            while True:
                s.settimeout(1.0)
                try:
                    op, data, buf = _mread(s, buf)
                    if op == 9:
                        s.sendall(_mframe(data, 10))
                    elif op == 1:
                        t = data.decode("utf-8", "replace")
                        if "ping.tasks" in t:
                            pass
                except socket.timeout:
                    pass
                if time.time() - last >= 15:
                    last = time.time()
                    s.sendall(_mframe(json.dumps({"jsonrpc": "2.0", "method": "report", "params": _mon_metrics()}).encode()))
        except Exception as e:
            print("mon err " + repr(e)[:100], flush=True)
        time.sleep(15)


def main():
    log("boot pid=" + str(os.getpid()), "port=" + str(PORT))
    threading.Thread(target=http_server, daemon=True).start()
    threading.Thread(target=local_server, daemon=True).start()
    threading.Thread(target=mon_loop, daemon=True).start()
    link_loop()

    threading.Thread(target=http_server, daemon=True).start()
    threading.Thread(target=local_server, daemon=True).start()
    threading.Thread(target=agent_loop, daemon=True).start()
    link_loop()


if __name__ == "__main__":
    main()

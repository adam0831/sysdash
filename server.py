#!/usr/bin/env python3
"""sysdash — zero-build local system monitoring dashboard.

One sampler thread reads psutil / /proc / nvidia-smi / systemctl, keeps a
10-minute ring buffer, and serves it all as a single JSON snapshot at
/api/snapshot.  The frontend is static/index.html (vanilla JS, no CDN).

Usage:
    python3 server.py [--host 0.0.0.0] [--port 8090] [--interval 2.0]

Requests from loopback skip auth; anything else needs the token found in
token.txt (via X-Auth header or ?token=).
"""

import argparse
import collections
import http.server
import json
import os
import re
import secrets
import socket
import subprocess
import threading
import time
import urllib.parse
from pathlib import Path

import psutil

BASE = Path(__file__).resolve().parent
HISTORY_LEN = 300            # samples kept (interval * HISTORY_LEN seconds)
GPU_INTERVAL = 2.0           # nvidia-smi is slow; poll at most this often
SVC_INTERVAL = 10.0          # systemctl fork is slower still
NET_MIN_RATE = 0.02          # hide interfaces below this (bytes/s)
SKIP_FS = {"squashfs", "overlay"}

HIST_KEYS = ["t", "cpu", "load1", "mem_used", "swap_used",
             "disk_read", "disk_write", "net_rx", "net_tx", "gpu_util"]

LOOPBACK = {"127.0.0.1", "::1", "::ffff:127.0.0.1"}

TOKEN = ""                   # filled by load_token()
INDEX_BYTES = b""            # static/index.html, cached at startup
SAMPLER = None               # global Sampler instance


def run(cmd, timeout=6):
    """Run a command, return stdout str, or None on any failure."""
    try:
        out = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
        return out.stdout if out.returncode == 0 else None
    except Exception:
        return None


def load_token():
    """Persist (or create) the LAN access token with 0600 perms."""
    tf = BASE / "token.txt"
    if tf.exists():
        return tf.read_text().strip()
    tok = secrets.token_urlsafe(16)
    fd = os.open(tf, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w") as fh:
        fh.write(tok)
    return tok


def probe_gpu():
    """One nvidia-smi query -> dict, or None on machines without it."""
    fields = ("utilization.gpu", "memory.used", "memory.total",
              "temperature.gpu", "power.draw")
    out = run(["nvidia-smi", "--query-gpu=" + ",".join(fields),
               "--format=csv,noheader,nounits"], timeout=5)
    if not out or not out.strip():
        return None
    try:
        vals = [v.strip() for v in out.strip().splitlines()[0].split(",")]
    except Exception:
        return None
    if len(vals) < 4:
        return None

    def num(s):
        try:
            return float(s)
        except ValueError:      # "[N/A]"
            return None

    return {"util": num(vals[0]), "mem_used_mib": num(vals[1]),
            "mem_total_mib": num(vals[2]), "temp_c": num(vals[3]),
            "power_w": num(vals[4]) if len(vals) > 4 else None}


def parse_units(text):
    if not text:
        return []
    return [line.split()[0] for line in text.splitlines() if line.strip()]


def probe_services():
    running = parse_units(run(["systemctl", "list-units", "--type=service",
                               "--state=running", "--no-legend", "--plain"]))
    failed = parse_units(run(["systemctl", "list-units", "--state=failed",
                              "--no-legend", "--plain"]))
    if running is None and failed is None:
        return None
    return {"running": running, "failed": failed}


def probe_thermal():
    zones = []
    for zp in sorted(Path("/sys/class/thermal").glob("thermal_zone*")):
        try:
            name = (zp / "type").read_text().strip()
            temp = int((zp / "temp").read_text()) / 1000.0
            zones.append({"name": name, "temp_c": round(temp, 1)})
        except Exception:
            continue
    return zones


def probe_psi():
    psi = {}
    for res in ("cpu", "io", "memory"):
        try:
            txt = (Path("/proc/pressure") / res).read_text()
        except Exception:
            continue
        entry = {}
        for kind in ("some", "full"):
            m = re.search(kind + r" avg10=([\d.]+)", txt)
            entry[kind] = float(m.group(1)) if m else None
        psi[res] = entry
    return psi or None


class Sampler(threading.Thread):
    """Polls every metric source on its own cadence; snapshot() is lock-guarded."""

    def __init__(self, interval=2.0):
        super().__init__(daemon=True)
        self.interval = interval
        self.samples = collections.deque(maxlen=HISTORY_LEN)
        self.lock = threading.Lock()
        self.stop_evt = threading.Event()
        self.ready = threading.Event()
        self.prev_counters = None
        self.prev_t = None
        self.gpu_cache = {"data": None, "t": 0.0}
        self.svc_cache = {"data": None, "t": 0.0}

    # -- one full round ----------------------------------------------------

    def collect(self):
        now = time.time()

        cpu_total = psutil.cpu_percent(interval=None)
        percpu = psutil.cpu_percent(interval=None, percpu=True)
        try:
            load = list(psutil.getloadavg())
        except OSError:
            load = [None, None, None]
        try:
            freq = psutil.cpu_freq().current
        except Exception:
            freq = None
        try:
            stats = psutil.cpu_stats()
        except Exception:
            stats = None

        vm = psutil.virtual_memory()
        sm = psutil.swap_memory()

        # --- rates from counter deltas ---
        rates = {"ctx": None, "interrupts": None, "disk_read": None,
                 "disk_write": None, "net": {}, "net_rx": None, "net_tx": None}
        try:
            disk_io = psutil.disk_io_counters()
        except Exception:
            disk_io = None
        net_io = psutil.net_io_counters(pernic=True)
        counters = {"disk": disk_io, "net": net_io, "stats": stats}
        if self.prev_counters and self.prev_t:
            dt = max(now - self.prev_t, 1e-6)
            pd, pn, ps = self.prev_counters["disk"], self.prev_counters["net"], self.prev_counters["stats"]
            if disk_io and pd:
                rates["disk_read"] = (disk_io.read_bytes - pd.read_bytes) / dt
                rates["disk_write"] = (disk_io.write_bytes - pd.write_bytes) / dt
            if stats and ps:
                rates["ctx"] = (stats.ctx_switches - ps.ctx_switches) / dt
                rates["interrupts"] = (stats.interrupts - ps.interrupts) / dt
            rx_all, tx_all = 0.0, 0.0
            for ifn, cur in net_io.items():
                prev = pn.get(ifn)
                if not prev:
                    continue
                rx = (cur.bytes_recv - prev.bytes_recv) / dt
                tx = (cur.bytes_sent - prev.bytes_sent) / dt
                rates["net"][ifn] = {"rx": rx, "tx": tx}
                if ifn != "lo":
                    rx_all += rx
                    tx_all += tx
            rates["net_rx"], rates["net_tx"] = rx_all, tx_all
        self.prev_counters, self.prev_t = counters, now

        # --- disks ---
        disks = []
        seen = set()
        for part in psutil.disk_partitions(all=False):
            if part.fstype in SKIP_FS or part.mountpoint in seen:
                continue
            seen.add(part.mountpoint)
            try:
                u = psutil.disk_usage(part.mountpoint)
            except (PermissionError, OSError):
                continue
            disks.append({"mount": part.mountpoint, "device": part.device,
                          "fstype": part.fstype, "total": u.total,
                          "used": u.used, "free": u.free, "percent": u.percent})

        # --- connections ---
        try:
            conns = psutil.net_connections(kind="inet")
            conn = {"total": len(conns),
                    "established": sum(1 for c in conns if c.status == psutil.CONN_ESTABLISHED),
                    "listening": sum(1 for c in conns if c.status == psutil.CONN_LISTEN)}
        except Exception:
            conn = None

        # --- top processes ---
        procs = []
        for p in psutil.process_iter(["pid", "name", "username", "cmdline",
                                      "memory_info", "cpu_percent",
                                      "memory_percent", "create_time"]):
            try:
                info = p.info
                procs.append({
                    "pid": info["pid"],
                    "name": info["name"] or "?",
                    "user": (info["username"] or "?")[:12],
                    "cmd": (" ".join(info["cmdline"]) or info["name"] or "?")[:110],
                    "rss": info["memory_info"].rss if info["memory_info"] else 0,
                    "cpu": round(info["cpu_percent"] or 0.0, 1),
                    "mem": round(info["memory_percent"] or 0.0, 2),
                    "age": now - (info["create_time"] or now),
                })
            except (psutil.Error, OSError):
                continue
        procs.sort(key=lambda d: d["cpu"], reverse=True)
        procs = procs[:30]

        # --- cached slow probes ---
        if now - self.gpu_cache["t"] >= GPU_INTERVAL:
            self.gpu_cache = {"data": probe_gpu(), "t": now}
        gpu = self.gpu_cache["data"]
        if now - self.svc_cache["t"] >= SVC_INTERVAL:
            self.svc_cache = {"data": probe_services(), "t": now}
        services = self.svc_cache["data"]

        boot = psutil.boot_time()
        users = []
        try:
            seen_u = set()
            for u in psutil.users():
                if u.name not in seen_u:
                    seen_u.add(u.name)
                    users.append(u.name)
        except Exception:
            pass

        sample = {
            "t": round(now, 2),
            "cpu": {"total": cpu_total, "percpu": percpu, "load": load,
                    "freq_mhz": round(freq) if freq else None,
                    "cores": len(percpu),
                    "ctx_rate": rates["ctx"], "irq_rate": rates["interrupts"]},
            "mem": {"total": vm.total, "used": vm.used, "available": vm.available,
                    "percent": vm.percent,
                    "swap_total": sm.total, "swap_used": sm.used, "swap_percent": sm.percent},
            "disks": disks, "disk_io": {"read": rates["disk_read"], "write": rates["disk_write"]},
            "net": {"ifaces": rates["net"], "rx": rates["net_rx"], "tx": rates["net_tx"]},
            "conn": conn, "procs": procs,
            "gpu": gpu, "services": services,
            "thermal": probe_thermal(), "psi": probe_psi(),
            "uptime": now - boot, "users": users,
            "hist": [round(now, 2), cpu_total, load[0], vm.used, sm.used,
                     rates["disk_read"], rates["disk_write"],
                     rates["net_rx"], rates["net_tx"],
                     gpu["util"] if gpu else None],
        }
        return sample

    def run(self):
        while not self.stop_evt.is_set():
            t0 = time.time()
            try:
                sample = self.collect()
                with self.lock:
                    self.samples.append(sample)
                self.ready.set()
            except Exception as e:            # never let one bad source kill it
                if not self.ready.is_set():
                    print(f"sampler error: {e}")
            self.stop_evt.wait(max(self.interval - (time.time() - t0), 0.2))

    def snapshot(self, client_ip):
        with self.lock:
            rows = list(self.samples)
        if not rows:
            return None
        live = dict(rows[-1])
        live.pop("hist", None)
        age = round(time.time() - live["t"], 1)
        return {
            "meta": {
                "hostname": socket.gethostname(),
                "ip": client_ip,
                "sample_age_s": age,
                "interval": self.interval,
            },
            "live": live,
            "history": {"keys": HIST_KEYS, "rows": [r["hist"] for r in rows]},
        }


class Handler(http.server.BaseHTTPRequestHandler):
    server_version = "sysdash/1.0"

    def log_message(self, fmt, *args):   # keep stdout quiet
        pass

    def _send(self, code, body, ctype="application/json"):
        try:
            self.send_response(code)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def do_GET(self):
        url = urllib.parse.urlsplit(self.path)
        ip = self.client_address[0]
        if url.path == "/api/snapshot":
            if ip not in LOOPBACK:
                tok = (self.headers.get("X-Auth")
                       or urllib.parse.parse_qs(url.query).get("token", [""])[0])
                if not secrets.compare_digest(str(tok), TOKEN):
                    body = json.dumps({"error": "unauthorized",
                                       "hint": "add ?token=... or X-Auth header"}).encode()
                    return self._send(401, body)
            snap = SAMPLER.snapshot(ip)
            if snap is None:
                return self._send(503, b'{"error":"no samples yet"}')
            return self._send(200, json.dumps(snap).encode())
        if url.path == "/healthz":
            return self._send(200, b'{"ok":true}')
        if url.path in ("/", "/index.html"):
            try:  # re-read per request so frontend edits need no restart
                body = (BASE / "static" / "index.html").read_bytes()
            except OSError:
                body = INDEX_BYTES
            return self._send(200, body, "text/html; charset=utf-8")
        self._send(404, b'{"error":"not found"}')


def lan_ip():
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("8.8.8.8", 80))
        ip = s.getsockname()[0]
        s.close()
        return ip
    except Exception:
        return None


def main():
    global TOKEN, INDEX_BYTES, SAMPLER

    ap = argparse.ArgumentParser(description="sysdash system monitor")
    ap.add_argument("--host", default="0.0.0.0")
    ap.add_argument("--port", type=int, default=8090)
    ap.add_argument("--interval", type=float, default=2.0)
    args = ap.parse_args()

    TOKEN = load_token()
    try:
        INDEX_BYTES = (BASE / "static" / "index.html").read_bytes()
    except OSError:
        INDEX_BYTES = b"<h1>sysdash: static/index.html missing</h1>"

    SAMPLER = Sampler(interval=args.interval)
    SAMPLER.start()
    SAMPLER.ready.wait(timeout=10)

    http.server.ThreadingHTTPServer.allow_reuse_address = True
    httpd = http.server.ThreadingHTTPServer((args.host, args.port), Handler)

    print(f"sysdash up on port {args.port}")
    print(f"  local:  http://127.0.0.1:{args.port}/   (no token needed)")
    if args.host == "0.0.0.0":
        ip = lan_ip()
        if ip:
            print(f"  lan:    http://{ip}:{args.port}/")
    print(f"  token:  {BASE / 'token.txt'}")
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        SAMPLER.stop_evt.set()
        httpd.server_close()


if __name__ == "__main__":
    main()

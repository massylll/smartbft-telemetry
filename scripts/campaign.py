#!/usr/bin/env python3
# Massyl Benarab

from __future__ import annotations
import argparse, gzip, json, math, os, random, re, shlex, shutil, socket, subprocess, sys
import signal, threading, time, traceback, urllib.error, urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from collections import Counter, defaultdict
from pathlib import Path

TC_IMAGE = os.environ.get("TC_IMAGE", "nicolaka/netshoot:latest")
CHANNEL, CC = "mychannel", "basic"
ONSETS = {"early": 25, "mid": 45, "late": 65}
LOADS = {"low": 2.0, "moderate": 6.0, "high": 15.0}

FEATURES = [
    ("Committed height", "consensus_BFT_committed_block_number", "B"),
    ("Ledger height", "ledger_blockchain_height", "B"),
    ("Proposal sequence", "consensus_smartbft_view_proposal_sequence", "B"),
    ("View decisions", "consensus_smartbft_view_decisions", "B"),
    ("Phase code", "consensus_smartbft_view_phase", "L"),
    ("Is leader", "consensus_BFT_is_leader", "L"),
    ("Leader ID (view)", "consensus_smartbft_view_leader_id", "G"),
    ("Leader ID (cluster)", "consensus_BFT_leader_id", "G"),
    ("View number", "consensus_smartbft_view_number", "G"),
    ("Cluster size", "consensus_BFT_cluster_size", "M"),
    ("Pool depth", "consensus_smartbft_pool_count_of_elements", "B"),
    ("Pool arrivals (cum.)", "consensus_smartbft_pool_count_of_elements_all", "B"),
    ("Pool timeout 2-step", "consensus_smartbft_pool_count_timeout_two_step", "B"),
    ("Leader-forward count", "consensus_smartbft_pool_count_leader_forward_request", "B"),
    ("Pool fail-add", "consensus_smartbft_pool_count_of_fail_add_request", "B"),
    ("Pool delete", "consensus_smartbft_pool_count_of_delete_request", "B"),
    ("Pool latency", "consensus_smartbft_pool_latency_of_elements", "B"),
    ("Batch processing latency", "consensus_smartbft_view_latency_batch_processing", "B"),
    ("Batch save latency", "consensus_smartbft_view_latency_batch_save", "B"),
    ("Batch count", "consensus_smartbft_view_count_batch_all", "B"),
    ("Tx count", "consensus_smartbft_view_count_txs_all", "B"),
    ("Batch size", "consensus_smartbft_view_size_batch", "B"),
    ("Blacklist count", "consensus_smartbft_blacklist_count", "G"),
    ("Node in blacklist", "consensus_smartbft_node_id_in_blacklist", "G"),
    ("View-change current", "consensus_smartbft_viewchange_current_view", "G"),
    ("View-change next", "consensus_smartbft_viewchange_next_view", "G"),
    ("View-change real", "consensus_smartbft_viewchange_real_view", "G"),
    ("Consensus reconfig", "consensus_smartbft_consensus_reconfig", "G/M"),
    ("Sync latency", "consensus_smartbft_consensus_latency_sync", "B"),
    ("WAL file count", "consensus_smartbft_wal_count_of_files", "B"),
    ("Egress queue length", "cluster_comm_egress_queue_length", "B"),
    ("Egress queue capacity", "cluster_comm_egress_queue_capacity", "M"),
    ("Egress stream count", "cluster_comm_egress_stream_count", "B"),
    ("Ingress stream count", "cluster_comm_ingress_stream_count", "B"),
    ("Message send time", "cluster_comm_msg_send_time", "B"),
    ("Broadcast enqueue latency", "broadcast_enqueue_duration", "B"),
    ("Broadcast validate latency", "broadcast_validate_duration", "B"),
    ("Broadcast processed count", "broadcast_processed_count", "B"),
    ("Deliver blocks sent", "deliver_blocks_sent", "B"),
    ("Ledger commit time", "ledger_blockstorage_commit_time", "B"),
    ("Goroutines", "go_goroutines", "B"),
    ("CPU seconds", "process_cpu_seconds_total", "B"),
    ("RSS memory", "process_resident_memory_bytes", "B"),
]
PREFIXES = ("consensus_", "ledger_", "cluster_comm_", "broadcast_", "deliver_",
            "go_goroutines", "go_threads", "process_cpu_seconds_total",
            "process_resident_memory_bytes", "process_open_fds")

H, CM = "ledger_blockchain_height", "consensus_BFT_committed_block_number"
LEADER, NEXT = "consensus_BFT_is_leader", "consensus_smartbft_viewchange_next_view"
CNT = {"height": H, "committed": CM, "vc_next": NEXT, "cpu": "process_cpu_seconds_total",
       "pool_timeout": "consensus_smartbft_pool_count_timeout_two_step",
       "forward": "consensus_smartbft_pool_count_leader_forward_request"}
GAU = {"pool_depth": "consensus_smartbft_pool_count_of_elements",
       "egress_len": "cluster_comm_egress_queue_length", "goroutines": "go_goroutines",
       "blacklist": "consensus_smartbft_blacklist_count"}
LAT = {"pool_lat": "consensus_smartbft_pool_latency_of_elements",
       "batch_lat": "consensus_smartbft_view_latency_batch_processing"}

FAULT_MODEL = {
    "normal":           dict(cls="Normal", kind="none", roles=("proposer", "validator")),
    "failure_stop":     dict(cls="Failure-stop", kind="stop", roles=("proposer", "validator")),
    "crash":            dict(cls="Crash", kind="pause", roles=("proposer", "validator")),
    "msg_omission":     dict(cls="Omission", kind="netem_loss", roles=("proposer", "validator"), lam=(10, 80), unit="pct"),
    "selective_drop":   dict(cls="Omission", kind="ipt_drop", roles=("proposer", "validator")),
    "slow_messaging":   dict(cls="Timing", kind="netem_delay", roles=("proposer", "validator"), lam=(100, 1500), unit="ms"),
    "preprepare_delay": dict(cls="Timing", kind="gate", gate="witness_preprop_delay", roles=("proposer",)),
    "incorrect_batch":  dict(cls="Incorrect computation", kind="gate", gate="witness_bad_batch", roles=("proposer",)),
    "equivocation":     dict(cls="Authenticated Byzantine", kind="gate", gate="witness_equ", roles=("proposer",)),
    "network_flooding": dict(cls="Byzantine", kind="flood", roles=("proposer", "validator"), lam=(4, 64), unit="conns"),
}
GATES = sorted({b["gate"] for b in FAULT_MODEL.values() if "gate" in b} | {"witness_reorder"})

T_DROP, T_UP, T_SILENT = 0.80, 1.50, 0.80
SYMPTOM_REGISTRY = {
    "normal": ["quiet"],
    "failure_stop": ["target_refused", "view_change_on_live"],
    "crash": ["target_timeout", "view_change_on_live"],
    "msg_omission": ["throughput_drop", "pool_stress", "latency_up", "view_change_on_live"],
    "selective_drop": ["throughput_drop", "pool_stress", "latency_up", "view_change_on_live"],
    "slow_messaging": ["throughput_drop", "latency_up", "pool_stress"],
    "preprepare_delay": ["throughput_drop", "latency_up", "pool_stress"],
    "incorrect_batch": ["view_change_on_live", "pool_stress", "throughput_drop", "blacklist"],
    "equivocation": ["view_change_on_live", "pool_stress", "throughput_drop", "blacklist"],
    "network_flooding": ["target_cpu_up", "throughput_drop", "latency_up"],
}


def log(msg): print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


def to_str(x): return x.decode(errors="replace") if isinstance(x, bytes) else (x or "")


def run_cmd(cmd, timeout=60, env=None):
    try:
        return subprocess.run(cmd, capture_output=True, text=True, timeout=timeout, env=env)
    except subprocess.TimeoutExpired as e:
        return subprocess.CompletedProcess(cmd, 124, to_str(e.stdout), to_str(e.stderr) + "TIMEOUT")
    except FileNotFoundError as e:
        return subprocess.CompletedProcess(cmd, 127, "", str(e))


def write_json(obj, path):
    tmp = Path(str(path) + ".tmp")
    tmp.write_text(json.dumps(obj, indent=2, default=str))
    tmp.replace(path)


def mean(xs):
    xs = [x for x in xs if x is not None]
    return sum(xs) / len(xs) if xs else None


def ratio(a, b):
    return None if a is None or b is None or b == 0 else a / b


LINE = re.compile(r'^([A-Za-z_:][A-Za-z0-9_:]*)(\{.*\})?\s+(\S+)(?:\s+-?\d+)?$')


def parse_prometheus(text):
    out = {}
    for line in text.splitlines():
        if not line or line[0] == "#":
            continue
        m = LINE.match(line)
        if not m:
            continue
        name, labels, val = m.groups()
        if name.endswith("_bucket") or not name.startswith(PREFIXES):
            continue
        try:
            out[name + (labels or "")] = float(val)
        except ValueError:
            pass
    return out


def metric_sum(m, base):
    tot = None
    for k, v in m.items():
        if k == base or k.startswith(base + "{"):
            tot = (tot or 0.0) + v
    return tot


def has_metric_family(m, base): return any(k.startswith(base) for k in m)


def classify_episode(e):
    s = repr(e).lower()
    if isinstance(e, ConnectionRefusedError) or "refused" in s: return "refused"
    if isinstance(e, (socket.timeout, TimeoutError)) or "timed out" in s: return "timeout"
    if "reset" in s or "remotedisconnected" in s or "eof" in s: return "reset"
    return "other"


def fetch_metrics(url, timeout):
    t0 = time.time()
    try:
        with urllib.request.urlopen(url, timeout=timeout) as r:
            body = r.read().decode("utf-8", "replace")
        return True, body, "ok", t0, time.time()
    except Exception as e:
        return False, "", classify_episode(e), t0, time.time()


def docker(*a, timeout=60): return run_cmd(["docker", *a], timeout)
def container_state(c): return docker("inspect", "-f", "{{.State.Status}}", c, timeout=15).stdout.strip() or "missing"


def container_ip(c):
    r = docker("inspect", "-f", "{{range .NetworkSettings.Networks}}{{.IPAddress}} {{end}}", c, timeout=15)
    p = r.stdout.split()
    return p[0] if p else None


def sidecar(c, *cmd, timeout=60):
    return docker("run", "--rm", "--net", f"container:{c}", "--cap-add", "NET_ADMIN", TC_IMAGE, *cmd, timeout=timeout)


def tc_show(c): return sidecar(c, "tc", "qdisc", "show", "dev", "eth0").stdout
def network_clean(c): return sidecar(c, "sh", "-c", "tc qdisc del dev eth0 root 2>/dev/null; iptables -F OUTPUT 2>/dev/null; true")


def set_gate(c, g, v):
    r = docker("exec", c, "bash", "-c", f"echo {v} > /tmp/{g} && cat /tmp/{g}", timeout=15)
    return r.returncode == 0 and r.stdout.strip() == str(v)


def gate_present(c, g):
    r = docker("exec", c, "bash", "-c",
               'grep -c -- "$0" "$(command -v orderer || echo /usr/local/bin/orderer)"', g, timeout=20)
    try:
        return int(r.stdout.strip().splitlines()[-1]) > 0
    except Exception:
        return False


def orderer_names():
    r = docker("ps", "-a", "--format", "{{.Names}}")
    names = [n for n in r.stdout.split() if re.fullmatch(r"orderer\d*\.example\.com", n)]
    return sorted(names, key=lambda n: int(re.sub(r"\D", "", n.split(".")[0]) or 1))


def published_ports(c):
    out = set()
    for line in docker("port", c, timeout=15).stdout.splitlines():
        m = re.match(r"^(\d+)/tcp -> .*:(\d+)$", line.strip())
        if m: out.add((int(m.group(1)), int(m.group(2))))
    return sorted(out)


def discover_endpoints():
    eps = {}
    for c in orderer_names():
        if container_state(c) != "running":
            raise SystemExit(f"{c} is not running; start the network first")
        ports, met = published_ports(c), None
        for cp, hp in ports:
            ok, body, *_ = fetch_metrics(f"http://127.0.0.1:{hp}/metrics", 2.0)
            if ok and "consensus_BFT" in body:
                met = (cp, hp); break
        if not met:
            raise SystemExit(f"no Prometheus endpoint found for {c} among published ports {ports}")
        listen = None
        for cp, hp in ports:
            if (cp, hp) == met or cp % 100 == 53: continue
            try:
                socket.create_connection(("127.0.0.1", hp), 1.5).close(); listen = hp; break
            except OSError: pass
        short = c.split(".")[0]
        eps[short] = {"container": c, "metrics": f"http://127.0.0.1:{met[1]}/metrics", "listen": listen}
    return eps


class Config:
    def __init__(self, a):
        self.out = Path(a.out).expanduser().resolve()
        for d in ("metrics", "manifests", "logs", "load"): (self.out / d).mkdir(parents=True, exist_ok=True)
        self.net = Path(a.net).expanduser().resolve()
        self.post_s = getattr(a, "post", 45)
        self.reset_cmd = getattr(a, "reset_cmd", None)
        self.strict = getattr(a, "strict_symptom", False)
        j = lambda n, d: json.load(open(self.out / n)) if (self.out / n).exists() else d
        self.eps, self.caps, self.calib = j("endpoints.json", {}), j("capabilities.json", {}), j("calibration.json", {})
        o = self.net / "organizations"
        self.ord_ca = o / "ordererOrganizations/example.com/orderers/orderer.example.com/msp/tlscacerts/tlsca.example.com-cert.pem"
        if not self.ord_ca.exists(): self.ord_ca = o / "ordererOrganizations/example.com/tlsca/tlsca.example.com-cert.pem"
        self.p1 = o / "peerOrganizations/org1.example.com/peers/peer0.org1.example.com/tls/ca.crt"
        self.p2 = o / "peerOrganizations/org2.example.com/peers/peer0.org2.example.com/tls/ca.crt"

    def peer_env(self):
        e = dict(os.environ)
        e.update({"PATH": f"{self.net.parent / 'bin'}:{e.get('PATH', '')}", "FABRIC_CFG_PATH": str(self.net.parent / "config"),
                  "CORE_PEER_TLS_ENABLED": "true", "CORE_PEER_LOCALMSPID": "Org1MSP",
                  "CORE_PEER_TLS_ROOTCERT_FILE": str(self.p1), "CORE_PEER_ADDRESS": "localhost:7051",
                  "CORE_PEER_MSPCONFIGPATH": str(self.net / "organizations/peerOrganizations/org1.example.com/users/Admin@org1.example.com/msp"),
                  "FABRIC_LOGGING_SPEC": "error"})
        return e


class TelemetryCollector:
    def __init__(self, eps, path, period=1.0, timeout=1.5):
        self.eps, self.period, self.timeout = eps, period, timeout
        self.stop, self.lock = threading.Event(), threading.Lock()
        self.latest, self.latest_ok = {}, {}
        self.f, self.threads = gzip.open(path, "wt"), []

    def _loop(self, name, url):
        nxt = time.time()
        while not self.stop.is_set():
            ok, body, kind, t0, t1 = fetch_metrics(url, self.timeout)
            rec = {"t": round(t0, 3), "dt": round(t1 - t0, 3), "o": name, "ok": ok, "kind": kind,
                   "m": parse_prometheus(body) if ok else {}}
            with self.lock:
                self.latest[name] = rec
                if ok: self.latest_ok[name] = rec
                self.f.write(json.dumps(rec, separators=(",", ":")) + "\n")
            nxt += self.period
            d = nxt - time.time()
            if d < -self.period: nxt = time.time()
            elif d > 0: self.stop.wait(d)

    def start(self):
        for n, ep in self.eps.items():
            t = threading.Thread(target=self._loop, args=(n, ep["metrics"]), daemon=True); t.start(); self.threads.append(t)

    def close(self):
        self.stop.set()
        for t in self.threads: t.join(timeout=5)
        with self.lock: self.f.close()

    def frerun_cmd(self, name, age=4.0):
        r = self.latest_ok.get(name)
        return r if r and r["t"] > time.time() - age else None

    def leader(self):
        L = [n for n in self.eps if (r := self.frerun_cmd(n)) and (metric_sum(r["m"], LEADER) or 0) >= 1]
        return L[0] if len(L) == 1 else None

    def view(self, name):
        r = self.frerun_cmd(name, 6.0)
        return metric_sum(r["m"], NEXT) if r else None


def take_snapshot(C):
    out = {}
    for n, ep in C.eps.items():
        ok, body, *_ = fetch_metrics(ep["metrics"], 2.0)
        out[n] = parse_prometheus(body) if ok else None
    return out


class Workload:
    MAX_INFLIGHT = 64

    def __init__(self, C, level, path, tag):
        self.C, self.level, self.tag, self.rate = C, level, tag, LOADS[level]
        self.env, self.stop, self.lock = C.peer_env(), threading.Event(), threading.Lock()
        self.f = open(path, "w"); self.pool = ThreadPoolExecutor(max_workers=self.MAX_INFLIGHT)
        self.ok = self.fail = self.dropped = self.sched = self.inflight = 0; self.thread = None

    def _invoke(self, i):
        C = self.C
        order = list(C.eps.items()); random.shuffle(order)
        payload = json.dumps({"function": "CreateAsset", "Args": [f"ld_{self.tag}_{i}_{random.randrange(10**6)}", "blue", "1", "bg", "1"]})
        for o, ep in order[:2]:
            cmd = ["peer", "chaincode", "invoke", "-o", f"localhost:{ep['listen'] or 7050}",
                   "--ordererTLSHostnameOverride", ep["container"], "--tls", "--cafile", str(C.ord_ca),
                   "-C", CHANNEL, "-n", CC, "--waitForEvent=false",
                   "--peerAddresses", "localhost:7051", "--tlsRootCertFiles", str(C.p1),
                   "--peerAddresses", "localhost:9051", "--tlsRootCertFiles", str(C.p2), "-c", payload]
            if run_cmd(cmd, timeout=12, env=self.env).returncode == 0: return True, o
        return False, o

    def _one(self, i, ts):
        t0 = time.time(); ok, o = self._invoke(i); t1 = time.time()
        with self.lock:
            self.inflight -= 1; self.ok += ok; self.fail += (not ok)
            if not self.f.closed: self.f.write(json.dumps({"ts": round(ts, 3), "t0": round(t0, 3), "t1": round(t1, 3), "ok": ok, "via": o}) + "\n")

    def _sched_loop(self):
        rng, nxt, i = random.Random(), time.time(), 0
        while not self.stop.is_set():
            nxt += rng.expovariate(self.rate)
            if self.stop.wait(max(0.0, nxt - time.time())): break
            i += 1
            with self.lock:
                self.sched += 1
                if self.inflight >= self.MAX_INFLIGHT: self.dropped += 1; continue
                self.inflight += 1
            self.pool.submit(self._one, i, nxt)

    def start(self):
        self.thread = threading.Thread(target=self._sched_loop, daemon=True); self.thread.start()

    def alive(self): return self.thread is not None and self.thread.is_alive() and not self.stop.is_set()

    def stats(self):
        with self.lock: return {"target_tps": self.rate, "scheduled": self.sched, "ok": self.ok, "fail": self.fail, "dropped": self.dropped}

    def close(self):
        self.stop.set()
        if self.thread: self.thread.join(timeout=5)
        self.pool.shutdown(wait=True, cancel_futures=True)
        with self.lock: self.f.close()


def force_clean(C):
    for n, ep in C.eps.items():
        c = ep["container"]; st = container_state(c)
        if st == "paused": docker("unpause", c)
        elif st in ("exited", "created"): docker("start", c)
    time.sleep(1)
    for n, ep in C.eps.items():
        c = ep["container"]
        if container_state(c) != "running": continue
        network_clean(c)
        for g in GATES: set_gate(c, g, 0)


def wait_for_ready(C, timeout=240):
    t_end, last = time.time() + timeout, None
    while time.time() < t_end:
        snap = take_snapshot(C)
        if all(v is not None for v in snap.values()):
            hs = [metric_sum(m, H) for m in snap.values()]
            nl = sum(1 for m in snap.values() if (metric_sum(m, LEADER) or 0) >= 1)
            if None not in hs and max(hs) - min(hs) <= 3 and nl == 1:
                return {"heights": dict(zip(snap, hs)),
                        "next_view": {n: metric_sum(m, NEXT) for n, m in snap.items()},
                        "leader": [n for n, m in snap.items() if (metric_sum(m, LEADER) or 0) >= 1][0]}
            last = f"heights={hs} leaders={nl}"
        else:
            last = "unreachable: " + ",".join(n for n, v in snap.items() if v is None)
        time.sleep(2)
    raise RuntimeError(f"cluster not ready after {timeout}s ({last})")


class FloodInjector:
    def __init__(self, port, n):
        self.port, self.n, self.stop = port, n, threading.Event()
        self.conns = self.bytes = 0; self.lock = threading.Lock(); self.threads = []

    def _w(self):
        junk = os.urandom(2048)
        while not self.stop.is_set():
            try:
                s = socket.create_connection(("127.0.0.1", self.port), 1.0); s.sendall(junk); s.close()
                with self.lock: self.conns += 1; self.bytes += len(junk)
            except OSError: time.sleep(0.01)

    def start(self):
        for _ in range(self.n):
            t = threading.Thread(target=self._w, daemon=True); t.start(); self.threads.append(t)

    def close(self):
        self.stop.set()
        for t in self.threads: t.join(timeout=3)


def inject_fault(C, E, ctx):
    spec, t, tc = FAULT_MODEL[E["behaviour"]], ctx["target_c"], ctx["target"]
    kind, D, lam = spec["kind"], int(round(E["duration_s"])), E["lambda"]
    if kind == "none": return {"ok": True, "mechanism": "none"}
    if kind == "stop":
        r = docker("stop", "-t", "10", t, timeout=40); st = container_state(t)
        return {"ok": st == "exited", "mechanism": "docker stop", "state": st, "rc": r.returncode}
    if kind == "pause":
        r = docker("pause", t); st = container_state(t)
        return {"ok": st == "paused", "mechanism": "docker pause", "state": st, "rc": r.returncode}
    if kind in ("netem_loss", "netem_delay"):
        sub = ["loss", "--percent", str(int(lam))] if kind == "netem_loss" else ["delay", "--time", str(int(lam)), "--jitter", str(max(1, int(lam * 0.1)))]
        cmd = ["pumba", "--log-level", "info", "netem", "--duration", f"{D}s", "--tc-image", TC_IMAGE, *sub, t]
        ctx["pumba_log"] = open(ctx["logdir"] / "pumba.log", "w")
        ctx["pumba"] = subprocess.Popen(cmd, stdout=ctx["pumba_log"], stderr=subprocess.STDOUT)
        time.sleep(3.5)
        q = tc_show(t); want = "loss" if kind == "netem_loss" else "delay"
        alive = ctx["pumba"].poll() is None
        return {"ok": ("netem" in q and want in q), "mechanism": " ".join(cmd[:3] + sub), "qdisc": q.strip()[:200], "pumba_alive": alive}
    if kind == "ipt_drop":
        peers = [(n, container_ip(e["container"])) for n, e in C.eps.items() if n != tc]
        pn, pip = random.choice(peers); ctx["ipt_ip"], ctx["ipt_peer"] = pip, pn
        r = sidecar(t, "iptables", "-I", "OUTPUT", "-d", pip, "-j", "DROP")
        rules = sidecar(t, "iptables", "-S", "OUTPUT").stdout
        return {"ok": r.returncode == 0 and pip in rules, "mechanism": f"iptables DROP egress -> {pn}", "peer_ip": pip}
    if kind == "gate":
        ok = set_gate(t, spec["gate"], 1)
        return {"ok": ok, "mechanism": f"gate {spec['gate']}=1"}
    if kind == "flood":
        port = C.eps[tc]["listen"]
        ctx["flood"] = FloodInjector(port, int(lam)); ctx["flood"].start(); time.sleep(2)
        return {"ok": ctx["flood"].conns > 0, "mechanism": f"flood {int(lam)} threads -> :{port}", "conns_2s": ctx["flood"].conns}
    return {"ok": False, "mechanism": f"unknown kind {kind}"}


def recover(C, E, ctx):
    spec, t, tc = FAULT_MODEL[E["behaviour"]], ctx["target_c"], ctx["target"]
    kind, det = spec["kind"], {}
    if kind == "stop":
        docker("start", t); det["state"] = container_state(t)
    elif kind == "pause":
        docker("unpause", t); det["state"] = container_state(t)
    elif kind in ("netem_loss", "netem_delay"):
        p = ctx.get("pumba")
        if p:
            try: p.wait(timeout=20)
            except subprocess.TimeoutExpired: p.terminate()
            ctx["pumba_log"].close()
        network_clean(t) if "netem" in tc_show(t) else None
        det["qdisc_clear"] = "netem" not in tc_show(t)
    elif kind == "ipt_drop":
        sidecar(t, "iptables", "-D", "OUTPUT", "-d", ctx["ipt_ip"], "-j", "DROP")
        det["rule_clear"] = ctx["ipt_ip"] not in sidecar(t, "iptables", "-S", "OUTPUT").stdout
    elif kind == "gate":
        det["gate_clear"] = set_gate(t, spec["gate"], 0)
    elif kind == "flood":
        f = ctx.get("flood")
        if f: f.close(); det.update(conns=f.conns, bytes=f.bytes)
    return det


def load_metric_rows(path):
    rows = defaultdict(list)
    with gzip.open(path, "rt") as f:
        for line in f:
            try: r = json.loads(line)
            except ValueError: continue
            rows[r["o"]].append(r)
    for v in rows.values(): v.sort(key=lambda r: r["t"])
    return rows


def window_stats(rs_all, a, b):
    rs = [r for r in rs_all if a <= r["t"] < b]
    ok = [r for r in rs if r["ok"]]
    st = {"n": len(rs), "ok_frac": (len(ok) / len(rs)) if rs else 0.0,
          "err": dict(Counter(r["kind"] for r in rs if not r["ok"])), "scrape_ms_p95": None}
    if rs:
        lat = sorted(r["dt"] for r in rs); st["scrape_ms_p95"] = round(1000 * lat[int(0.95 * (len(lat) - 1))], 1)
    if len(ok) >= 2:
        dt = ok[-1]["t"] - ok[0]["t"]; st["dt"] = round(dt, 2)

        def dlt(name):
            x, y = metric_sum(ok[0]["m"], name), metric_sum(ok[-1]["m"], name)
            return None if x is None or y is None or y < x else y - x
        for k, name in CNT.items():
            d = dlt(name); st["d_" + k] = d; st["r_" + k] = (d / dt) if (d is not None and dt > 0) else None
        for k, name in GAU.items():
            vs = [v for v in (metric_sum(r["m"], name) for r in ok) if v is not None]; st["max_" + k] = max(vs) if vs else None
        for k, name in LAT.items():
            ds, dc = dlt(name + "_sum"), dlt(name + "_count"); st["lat_" + k] = (ds / dc) if (ds is not None and dc) else None
    return st


def view_change_latency(rows, live, ton):
    best = None
    for o in live:
        ok = [r for r in rows.get(o, []) if r["ok"]]
        base = [metric_sum(r["m"], NEXT) for r in ok if r["t"] <= ton]
        if not base or base[-1] is None: continue
        for r in ok:
            v = metric_sum(r["m"], NEXT) if r["t"] > ton else None
            if v is not None and v > base[-1]:
                best = (r["t"] - ton) if best is None else min(best, r["t"] - ton); break
    return best


def analyse_episode(C, E, tgt, ev, mpath, injection, revert, symptom_strict=False):
    rows = load_metric_rows(mpath)
    t0, ton, toff, tend = ev["t_scrape0"] + 5, ev["t_on"], ev["t_off"], ev["t_end"] + 1
    W = {"pre": (t0, ton), "act": (ton, toff), "post": (toff, tend)}
    S = {o: {w: window_stats(rows.get(o, []), *rng) for w, rng in W.items()} for o in C.eps}
    live = [o for o in C.eps if o != tgt]
    g = lambda o, w, k: S[o][w].get(k)
    live_mean = lambda w, k: mean([g(o, w, k) for o in live])
    full = {o: window_stats(rows.get(o, []), t0, tend) for o in C.eps}

    hygiene = all(S[o]["pre"]["ok_frac"] >= 0.95 and (g(o, "pre", "d_height") or 0) > 0 for o in C.eps)
    coverage = all(full[o]["ok_frac"] >= 0.90 for o in live)
    kinds = FAULT_MODEL[E["behaviour"]]["kind"]
    if kinds == "none": inj_ok = True
    else: inj_ok = bool(injection.get("ok"))
    rec_ok = True
    if kinds in ("stop", "pause"): rec_ok = revert.get("state") == "running"
    elif kinds in ("netem_loss", "netem_delay"): rec_ok = bool(revert.get("qdisc_clear"))
    elif kinds == "ipt_drop": rec_ok = bool(revert.get("rule_clear"))
    elif kinds == "gate": rec_ok = bool(revert.get("gate_clear"))
    if ev.get("t_recovered") is None: rec_ok = False

    tact = S[tgt]["act"]
    tr_ref = (tact["err"].get("refused", 0) + tact["err"].get("reset", 0)) / tact["n"] if tact["n"] else 0
    tr_to = tact["err"].get("timeout", 0) / tact["n"] if tact["n"] else 0
    thr = ratio(live_mean("act", "r_height"), live_mean("pre", "r_height"))
    up = lambda k: any((g(o, "act", "r_" + k) or 0) > 0 and ((g(o, "pre", "r_" + k) or 0) == 0 or
                       g(o, "act", "r_" + k) / g(o, "pre", "r_" + k) >= T_UP) for o in live)
    lat_up = any((ratio(g(o, "act", "lat_" + k), g(o, "pre", "lat_" + k)) or 0) >= T_UP for o in live for k in LAT)
    vcl = view_change_latency(rows, live, ton)
    vc_live = any((g(o, w, "d_vc_next") or 0) > 0 for o in live for w in ("act", "post"))
    cpu = ratio(g(tgt, "act", "r_cpu"), g(tgt, "pre", "r_cpu"))
    flags = {"throughput_drop": thr is not None and thr < T_DROP, "pool_stress": up("pool_timeout") or up("forward"),
             "latency_up": lat_up, "view_change_on_live": vc_live,
             "blacklist": any((g(o, w, "max_blacklist") or 0) > 0 for o in live for w in ("act", "post")),
             "target_refused": tr_ref >= T_SILENT, "target_timeout": tr_to >= T_SILENT,
             "target_cpu_up": cpu is not None and cpu >= T_UP,
             "quiet": (not vc_live) and all(S[o]["act"]["ok_frac"] >= 0.95 for o in C.eps) and not (thr is not None and thr < T_DROP)}
    reg = SYMPTOM_REGISTRY[E["behaviour"]]
    obs = any(flags[k] for k in reg)
    status = ("PASS" if hygiene and coverage and inj_ok and rec_ok else
              "REJECT_HYGIENE" if not hygiene else "REJECT_COVERAGE" if not coverage else
              "REJECT_INJECTION" if not inj_ok else "REJECT_RECOVERY")
    if status == "PASS" and symptom_strict and not obs: status = "REJECT_NO_SYMPTOM"
    return {"status": status, "hygiene_ok": hygiene, "coverage_ok": coverage, "injection_verified": inj_ok,
            "recovered": rec_ok, "symptom_observed": obs, "registered": reg, "flags": flags,
            "vc_latency_s": vcl, "throughput_ratio": thr, "target_err_act": tact["err"], "stats": S}


GRPC_RE = re.compile(r"Received SubConn state update.*?ConnectivityState:(\w+)(?:.*?Addr:(\S*?)\s+ServerName)?")
KW = {"view_change": r"view.?change", "heartbeat": r"heartbeat", "complain": r"complain", "leader": r"leader",
      "timeout": r"timeout|timed out", "conn_fail": r"connection (refused|reset|closed)|transport is closing|TRANSIENT_FAILURE|unavailable",
      "sync": r"\bsync", "forward": r"forward", "abort": r"abort", "blacklist": r"blacklist"}
KW = {k: re.compile(v, re.I) for k, v in KW.items()}
TS_RE = re.compile(r"^(\d{4}-\d\d-\d\d)T(\d\d:\d\d:\d\d)(?:\.(\d+))?Z\s?(.*)$")


def parse_log_edges(text):
    ev = []
    for line in text.splitlines():
        m = TS_RE.match(line)
        if not m: continue
        d, hms, frac, msg = m.groups()
        try: t = datetime.fromisoformat(f"{d}T{hms}.{(frac or '0')[:6].ljust(6, '0')}+00:00").timestamp()
        except ValueError: continue
        g = GRPC_RE.search(msg)
        if g: ev.append({"t": t, "type": "grpc_" + g.group(1).lower(), "detail": g.group(2) or ""}); continue
        for k, rx in KW.items():
            if rx.search(msg): ev.append({"t": t, "type": "kw_" + k, "detail": msg[:160]})
    return ev


def log_edge_summary(logdir, eps, ev):
    W = {"pre": (ev["t_scrape0"], ev["t_on"]), "act": (ev["t_on"], ev["t_off"]), "post": (ev["t_off"], ev["t_end"] + 1)}
    out = {}
    for n in eps:
        p = logdir / f"{n}.log.gz"
        if not p.exists(): continue
        edges = parse_log_edges(gzip.open(p, "rt").read())
        with gzip.open(logdir / f"{n}.edges.jsonl.gz", "wt") as f:
            for e in edges: f.write(json.dumps(e) + "\n")
        out[n] = {w: dict(Counter(e["type"] for e in edges if a <= e["t"] < b)) for w, (a, b) in W.items()}
        first = {}
        for e in edges:
            if e["t"] >= ev["t_on"] and e["type"] not in first and e["type"] != "kw_leader": first[e["type"]] = round(e["t"] - ev["t_on"], 2)
        out[n]["first_after_onset_s"] = first
    return out


def cmd_logscan(C, a):
    ep = a.episode or sorted(p.name for p in (C.out / "logs").iterdir() if p.is_dir())[-1]
    for p in sorted((C.out / "logs" / ep).glob("*.log.gz")):
        cnt = Counter()
        for line in gzip.open(p, "rt"):
            m = TS_RE.match(line)
            msg = m.group(4) if m else line
            cnt[re.sub(r"0x[0-9a-f]+|\b\d+(\.\d+)?\b", "#", msg)[:170]] += 1
        print(f"\n=== {ep} / {p.name.split('.')[0]}  ({sum(cnt.values())} lines, {len(cnt)} templates)")
        for t, c in cnt.most_common(a.top): print(f"{c:>6}  {t}")


def execute_episode(C, E, attempt):
    ep, beh = E["episode_id"], E["behaviour"]
    spec = FAULT_MODEL[beh]
    logdir = C.out / "logs" / ep; logdir.mkdir(parents=True, exist_ok=True)
    mpath = C.out / "metrics" / f"{ep}.jsonl.gz"
    ev, ctx, man = {}, {"logdir": logdir}, {"episode_id": ep, "attempt": attempt, "status": "FAIL"}
    sc = load = None; injection, revert = {}, {}
    try:
        force_clean(C)
        if C.reset_cmd:
            r = run_cmd(shlex.split(C.reset_cmd), timeout=1800)
            if r.returncode: raise RuntimeError(f"reset_cmd rc={r.returncode}: {r.stderr[-300:]}")
        base = wait_for_ready(C); man["baseline"] = base
        load = Workload(C, E["load"], C.out / "load" / f"{ep}.jsonl", ep); load.start(); time.sleep(8)
        if not load.alive(): raise RuntimeError("load generator died")
        sc = TelemetryCollector(C.eps, mpath); ev["t_scrape0"] = time.time(); sc.start()
        while time.time() < ev["t_scrape0"] + E["warmup_s"]: time.sleep(0.5)

        leader = sc.leader()
        if leader is None: raise RuntimeError("no unique leader at onset")
        validators = [n for n in C.eps if n != leader]
        tgt = leader if E["role"] == "proposer" else random.Random(f"{E['seed']}-{ep}").choice(validators)
        ctx.update(target=tgt, target_c=C.eps[tgt]["container"])
        nv0 = {o: sc.view(o) for o in C.eps}
        ev["t_on"] = time.time(); ev["leader_at_onset"] = leader
        injection = inject_fault(C, E, ctx); ev["t_inject_verified"] = time.time()
        log(f"  ONSET {ep}: target={tgt} role={E['role']} inject_ok={injection.get('ok')} [{injection.get('mechanism')}]")

        t_act = ev["t_on"] + E["duration_s"]
        while time.time() < t_act: time.sleep(0.5)
        if beh in ("failure_stop", "crash") and E["role"] == "proposer":
            cap = time.time() + 30
            while time.time() < cap and not any((sc.view(o) or 0) > (nv0[o] or 0) for o in C.eps if o != tgt): time.sleep(0.5)
        ev["t_off"] = time.time()
        revert = recover(C, E, ctx); ev["t_reverted"] = time.time()

        t_post = time.time() + C.post_s; ev["t_recovered"] = None
        while time.time() < t_post:
            if ev["t_recovered"] is None and sc.frerun_cmd(tgt, 3.0): ev["t_recovered"] = time.time()
            time.sleep(0.5)
        ev["t_end"] = time.time()
        sc.close(); sc = None; load.close()
        man["load_stats"] = load.stats(); load = None

        for n, e in C.eps.items():
            r = docker("logs", "--timestamps", "--since", str(int(ev["t_scrape0"]) - 5), e["container"], timeout=120)
            with gzip.open(logdir / f"{n}.log.gz", "wt") as f: f.write(r.stdout + r.stderr)
        v = analyse_episode(C, E, tgt, ev, mpath, injection, revert, C.strict)
        v["log_edges"] = log_edge_summary(logdir, C.eps, ev)
        man.update(status=v.pop("status"), verification=v, injection=injection, revert=revert, events=ev)
    except Exception as e:
        man.update(status="FAIL", error=repr(e), trace=traceback.format_exc()[-1500:], events=ev, injection=injection)
        log(f"  ERROR {ep}: {e!r}")
    finally:
        try:
            if "flood" in ctx: ctx["flood"].close()
            if sc: sc.close()
            if load: load.close()
        finally:
            force_clean(C)
    man["meta"] = {"meta_n": E["n"], "meta_behaviour": beh, "meta_class": spec["cls"], "meta_target_role": E["role"],
                   "meta_target_container": ctx.get("target_c"), "meta_lambda": E["lambda"], "meta_lambda_unit": E.get("unit"),
                   "meta_onset": E["onset"], "meta_warmup_s": E["warmup_s"], "meta_duration_s": E["duration_s"],
                   "meta_load": E["load"], "meta_seed": E["seed"], "meta_order_index": E["order_index"],
                   "meta_mechanism": spec["kind"], "meta_tc_image": TC_IMAGE}
    write_json(man, C.out / "manifests" / f"{ep}.json")
    v = man.get("verification", {})
    log(f"=> {ep} {man['status']} cls={spec['cls']} inj={v.get('injection_verified')} hyg={v.get('hygiene_ok')} "
        f"rec={v.get('recovered')} symptom={v.get('symptom_observed')} flags={[k for k, x in v.get('flags', {}).items() if x]} "
        f"vc_lat={v.get('vc_latency_s')} thr={None if v.get('throughput_ratio') is None else round(v['throughput_ratio'], 2)}")
    return man


def cmd_preflight(C, a):
    res, hard_fail = [], False

    def chk(name, ok, detail="", hard=False):
        nonlocal hard_fail
        tag = "  OK " if ok else ("FAIL " if hard else "WARN ")
        print(f"[{tag}] {name} {detail}"); res.append({"check": name, "ok": ok, "detail": detail})
        hard_fail |= (not ok and hard)
    caps = {b: {"enabled": False, "why": "not tested"} for b in FAULT_MODEL}
    caps["normal"] = {"enabled": True, "why": "no mechanism"}

    for tool in ("docker", "pumba"):
        chk(f"tool:{tool}", shutil.which(tool) is not None, shutil.which(tool) or "", hard=(tool == "docker"))
    chk("tool:peer", shutil.which("peer", path=C.peer_env()["PATH"]) is not None, "", hard=True)
    r = docker("pull", TC_IMAGE, timeout=300); chk(f"pull {TC_IMAGE}", r.returncode == 0, r.stderr[-120:])

    C.eps = discover_endpoints(); write_json(C.eps, C.out / "endpoints.json")
    for n, e in C.eps.items(): chk(f"endpoint {n}", True, f"{e['metrics']} listen={e['listen']}")
    force_clean(C); base = wait_for_ready(C); chk("cluster ready", True, str(base["heights"]))

    probe = Workload(C, "low", C.out / "load" / "probe.jsonl", "probe"); okp, via = probe._invoke(0); probe.close()
    chk("open-loop invoke (--waitForEvent=false) accepted", okp, f"via={via}", hard=True)
    load = Workload(C, "moderate", C.out / "load" / "preflight.jsonl", "pf"); load.start(); time.sleep(8)
    s1 = take_snapshot(C); time.sleep(20); s2 = take_snapshot(C); load.close()
    chk("load moves height", all(metric_sum(s2[o], H) > metric_sum(s1[o], H) for o in C.eps), str(load.stats()), hard=True)
    print("\n  feature coverage (present / moving under moderate load):")
    inv = {}
    for lname, base_name, cls_ in FEATURES:
        pres = any(has_metric_family(s2[o], base_name) for o in C.eps)
        mov = any(metric_sum(s2[o], base_name) != metric_sum(s1[o], base_name) for o in C.eps if metric_sum(s2[o], base_name) is not None)
        inv[base_name] = {"name": lname, "class": cls_, "present": pres, "moving": mov}
        print(f"    {'Y' if pres else '-'} {'M' if mov else '.'}  [{cls_:>3}] {lname:<28} {base_name}")
    write_json(inv, C.out / "feature_inventory_preflight.json")
    print("    (Y=exposed, M=changed in 20 s; fault-only features such as blacklist/view-change may legitimately be '.')\n")

    ld = base["leader"]; F = [n for n in C.eps if n != ld][-1]; Fc = C.eps[F]["container"]
    load = Workload(C, "low", C.out / "load" / "preflight2.jsonl", "pf2"); load.start()
    docker("pause", Fc); ok, _, kind, *_ = fetch_metrics(C.eps[F]["metrics"], 2.0); docker("unpause", Fc)
    caps["crash"] = {"enabled": kind == "timeout", "why": f"paused scrape kind={kind}"}; chk("pause -> scrape TIMEOUT", kind == "timeout", kind)
    docker("stop", "-t", "10", Fc); ok, _, kind, *_ = fetch_metrics(C.eps[F]["metrics"], 2.0); docker("start", Fc)
    caps["failure_stop"] = {"enabled": kind in ("refused", "reset"), "why": f"stopped scrape kind={kind}"}; chk("stop -> scrape REFUSED/RESET", kind in ("refused", "reset"), kind)
    wait_for_ready(C)
    ip = container_ip(C.eps[ld]["container"])
    rtt = lambda: (re.search(r"= [\d.]+/([\d.]+)/", sidecar(Fc, "ping", "-c", "3", "-W", "2", ip).stdout) or [None, None])[1]
    r0 = rtt()
    for kname, sub, want in (("netem_delay", ["delay", "--time", "300"], "delay"), ("netem_loss", ["loss", "--percent", "30"], "loss")):
        p = subprocess.Popen(["pumba", "--log-level", "info", "netem", "--duration", "10s", "--tc-image", TC_IMAGE, *sub, Fc],
                             stdout=open(C.out / "logs" / f"pf_{kname}.log", "w"), stderr=subprocess.STDOUT)
        time.sleep(3.5); q = tc_show(Fc); r1 = rtt() if kname == "netem_delay" else None
        p.wait(timeout=30); cleared = "netem" not in tc_show(Fc)
        okm = (want in q) and cleared and (kname != "netem_delay" or (r0 and r1 and float(r1) > float(r0) + 150))
        chk(f"pumba {kname}", bool(okm), f"qdisc='{q.strip()[:60]}' rtt {r0}->{r1}ms cleared={cleared}")
        for b, bs in FAULT_MODEL.items():
            if bs["kind"] == kname: caps[b] = {"enabled": bool(okm), "why": "pumba+tc verified"}
    rr = sidecar(Fc, "iptables", "-I", "OUTPUT", "-d", ip, "-j", "DROP"); seen = ip in sidecar(Fc, "iptables", "-S", "OUTPUT").stdout
    sidecar(Fc, "iptables", "-D", "OUTPUT", "-d", ip, "-j", "DROP")
    caps["selective_drop"] = {"enabled": rr.returncode == 0 and seen, "why": rr.stderr[-80:]}; chk("iptables DROP via sidecar", rr.returncode == 0 and seen, rr.stderr[-80:])
    for n, e in C.eps.items():
        try: socket.create_connection(("127.0.0.1", e["listen"]), 1.5).close(); okc = True
        except Exception: okc = False
        chk(f"flood port {n}", okc, str(e["listen"]))
    caps["network_flooding"] = {"enabled": all(e["listen"] for e in C.eps.values()), "why": "listen ports reachable"}
    load.close()

    for b, bs in FAULT_MODEL.items():
        if bs["kind"] != "gate": continue
        g = bs["gate"]
        inbin = {n: gate_present(e["container"], g) for n, e in C.eps.items()}
        rt = {n: set_gate(e["container"], g, 0) for n, e in C.eps.items()}
        okg = all(inbin.values()) and all(rt.values())
        caps[b] = {"enabled": okg, "why": f"literal in binary={inbin}"}
        chk(f"gate {g}", okg, f"in_binary={inbin}")
    write_json(caps, C.out / "capabilities.json")
    C.caps = caps
    cfgx = C.net / "configtx" / "configtx.yaml"
    if cfgx.exists():
        print("\n  SmartBFT timeouts in configtx.yaml (they bound every hold/λ choice):")
        for l in cfgx.read_text().splitlines():
            if re.search(r"(Timeout|Interval|Heartbeat|Collect|BatchTimeout|DecisionsPerLeader|RequestBatch)", l): print("   ", l.strip())
    print("\n  capabilities:", {b: v["enabled"] for b, v in caps.items()})
    write_json(res, C.out / "preflight.json")
    force_clean(C)
    if hard_fail: sys.exit("PREFLIGHT HARD FAILURE")
    disabled = [b for b, v in caps.items() if not v["enabled"]]
    if disabled: print(f"\n  !! disabled behaviours (their classes will be missing/thin unless fixed): {disabled}")


def cmd_calibrate(C, a):
    ts = []
    for rep in range(a.reps):
        force_clean(C); wait_for_ready(C)
        load = Workload(C, "moderate", C.out / "load" / f"calib{rep}.jsonl", f"cal{rep}"); load.start(); time.sleep(15)
        snap = take_snapshot(C); ld = [n for n, m in snap.items() if m and (metric_sum(m, LEADER) or 0) >= 1][0]
        nv0 = {n: metric_sum(m, NEXT) for n, m in snap.items() if m}
        docker("pause", C.eps[ld]["container"]); t0 = time.time(); det = None
        while time.time() - t0 < a.cap:
            s = take_snapshot(C)
            if any(m and n != ld and (metric_sum(m, NEXT) or 0) > (nv0.get(n) or 0) for n, m in s.items()): det = time.time() - t0; break
            time.sleep(1)
        docker("unpause", C.eps[ld]["container"]); load.close()
        log(f"calibrate rep {rep}: leader {ld} frozen, view-change after {det}s"); ts.append(det)
    got = [t for t in ts if t]
    hold = int(math.ceil(1.3 * max(got))) + 10 if got else 75
    write_json({"t_detect": ts, "hold_fs": hold}, C.out / "calibration.json"); log(f"hold_fs={hold}s")
    force_clean(C); wait_for_ready(C)


def latin_hypercube(rng, lo, hi, k):
    a, b = math.log(lo), math.log(hi); xs = [math.exp(a + (b - a) * (i + rng.random()) / k) for i in range(k)]; rng.shuffle(xs); return xs


def balanced_sample(rng, items, k):
    out = []
    while len(out) < k: p = list(items); rng.shuffle(p); out += p
    return out[:k]


def cmd_manifest(C, a):
    rng = random.Random(a.seed); hold = C.calib.get("hold_fs", 75)
    enabled = [b for b in FAULT_MODEL if C.caps.get(b, {}).get("enabled")]
    skipped = [b for b in FAULT_MODEL if b not in enabled]
    if skipped: print(f"!! excluded (failed preflight): {skipped}")
    eps = []
    for b in enabled:
        spec = FAULT_MODEL[b]; k = a.per_behaviour * (a.normal_mult if b == "normal" else 1)
        roles, ons, lds = balanced_sample(rng, spec["roles"], k), balanced_sample(rng, list(ONSETS), k), balanced_sample(rng, list(LOADS), k)
        lam = latin_hypercube(rng, *spec["lam"], k) if "lam" in spec else [None] * k
        for i in range(k):
            if spec["kind"] in ("stop", "pause"): dur = hold * rng.uniform(1.0, 1.4)
            else: dur = rng.uniform(25, 45)
            eps.append({"episode_id": f"{b}_{roles[i][:3]}_{ons[i]}_{lds[i]}_n{a.n}_{i:03d}_s{a.seed}", "behaviour": b,
                        "class": spec["cls"], "role": roles[i], "onset": ons[i], "warmup_s": ONSETS[ons[i]], "load": lds[i],
                        "lambda": None if lam[i] is None else round(lam[i], 2), "unit": spec.get("unit"),
                        "duration_s": round(dur, 1), "n": a.n, "seed": a.seed})
    rng.shuffle(eps)
    for i, e in enumerate(eps): e["order_index"] = i
    write_json(eps, C.out / "episodes.json")
    mins = sum(e["warmup_s"] + e["duration_s"] + C.post_s + 45 for e in eps) / 60
    print(f"{len(eps)} episodes, {dict(Counter(e['class'] for e in eps))}, ~{mins:.0f} min")


def cmd_run(C, a):
    eps = json.load(open(C.out / (a.manifest or "episodes.json")))
    if a.only: eps = [e for e in eps if e["behaviour"] in a.only.split(",")]
    if a.limit: eps = eps[:a.limit]
    done = 0
    for i, E in enumerate(eps):
        mp = C.out / "manifests" / f"{E['episode_id']}.json"
        prev = json.load(open(mp)) if mp.exists() else {}
        if prev.get("status") == "PASS": continue
        att = prev.get("attempt", 0)
        for _ in range(a.attempts):
            att += 1; log(f"[{i + 1}/{len(eps)}] {E['episode_id']} attempt {att}")
            m = execute_episode(C, E, att)
            if m["status"] == "PASS": break
        done += 1
        if done % 4 == 0: cmd_audit(C, a, brief=True)
    cmd_audit(C, a)


def cmd_audit(C, a, brief=False):
    ms = [json.load(open(p)) for p in sorted((C.out / "manifests").glob("*.json"))]
    st = Counter((m["meta"]["meta_class"], m["status"]) for m in ms if "meta" in m)
    print("\n--- audit: class x status ---")
    for (c, s), n in sorted(st.items()): print(f"  {c:<26}{s:<20}{n}")
    if brief: return
    by = defaultdict(list)
    for m in ms:
        if m["status"] == "PASS": by[m["meta"]["meta_behaviour"]].append(m["verification"])
    print("--- PASS episodes: symptom observed rate per behaviour (hypothesis check, not a filter) ---")
    for b, vs in sorted(by.items()):
        print(f"  {b:<20} n={len(vs):<3} symptom={mean([float(v['symptom_observed']) for v in vs]):.2f} "
              f"vc_lat_mean={mean([v['vc_latency_s'] for v in vs])}")
    cell = Counter((m["meta"]["meta_class"], m["meta"]["meta_target_role"], m["meta"]["meta_load"]) for m in ms if m["status"] == "PASS")
    print(f"--- PASS cells (class,role,load): {len(cell)} distinct; min={min(cell.values()) if cell else 0}")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out", required=True)
    ap.add_argument("--net", default=os.environ.get("NET", "~/qda-eval/fabric3/fabric-samples/test-network"))
    ap.add_argument("--post", type=int, default=45)
    sp = ap.add_subparsers(dest="cmd", required=True)
    sp.add_parser("preflight")
    c = sp.add_parser("calibrate"); c.add_argument("--reps", type=int, default=2); c.add_argument("--cap", type=int, default=150)
    m = sp.add_parser("manifest"); m.add_argument("--per-behaviour", type=int, default=3); m.add_argument("--normal-mult", type=int, default=2)
    m.add_argument("--seed", type=int, default=42); m.add_argument("--n", type=int, default=4)
    r = sp.add_parser("run"); r.add_argument("--manifest"); r.add_argument("--only"); r.add_argument("--limit", type=int)
    r.add_argument("--attempts", type=int, default=2); r.add_argument("--reset-cmd"); r.add_argument("--strict-symptom", action="store_true")
    sp.add_parser("audit")
    l = sp.add_parser("logscan"); l.add_argument("--episode"); l.add_argument("--top", type=int, default=40)
    a = ap.parse_args(); C = Config(a)
    for sg in (signal.SIGHUP, signal.SIGTERM):
        signal.signal(sg, lambda *_: (_ for _ in ()).throw(KeyboardInterrupt()))
    if a.cmd != "preflight" and not C.eps: sys.exit("run `preflight` first")
    try:
        {"preflight": cmd_preflight, "calibrate": cmd_calibrate, "manifest": cmd_manifest, "run": cmd_run, "audit": cmd_audit, "logscan": cmd_logscan}[a.cmd](C, a)
    except KeyboardInterrupt:
        log("interrupted: cleaning up"); force_clean(C)


if __name__ == "__main__":
    main()

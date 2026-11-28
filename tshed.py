#!/usr/bin/env python3
"""tshed - a minimal priority-queue scheduler for long jobs: one server, N hosts, ssh in between.

One file, stdlib only (python >= 3.12 plus zstd: stdlib from 3.14, else pyzstd/zstandard or the zstd binary):

  server   ~/.tinyshed/server.db   mirror of every host's jobs + hosts + ingested events
  host     ~/.tinyshed/host.db     AUTHORITATIVE queue + event log (sqlite, WAL)

The server only ever talks to a host by running `tinyshed.py rpc` over ssh (JSON in, JSON out): one
round trip delivers new jobs/cancels, pulls events after a cursor and reads resources. Every operation
is idempotent, so a lost connection just means "try again later"; meanwhile the host's agent keeps
draining its own queue. Hosts can also phone home (`ssh server tinyshed.py ingest`) to push events.

Each job runs under a watchdog process (taskset pinning, runtime timeout, RSS limit, stdout/stderr
capture, retry with backoff) that is detached from the agent, so agents can be upgraded mid-job.
Jobs claim cores, RAM and GPUs (a share of one, or several); the agent fits running jobs' claims to their use.

Progress checkpoints: a job writes `DONE/TOTAL message` to $TINYSHED_PROGRESS (or runs `tshed progress`);
--stall kills a job that stops checkpointing, --expect sets the timeout to twice the expected runtime.
`tshed progress --count N --unit tok` (or `N tok` in $TINYSHED_COUNT) reports a cumulative counter: tshed shows its rate.

Callbacks: put functions in ~/.tinyshed/hooks.py (server and/or host), each taking one event dict:
  OnJobQueued OnJobStart OnJobCompletion OnJobError OnJobTimeout OnJobOOM OnJobStalled OnJobLost OnJobCancel
  OnJobProgress OnJobPaused OnJobResumed OnJobAdjusted OnJobReleased OnJobReallocated  OnCriticalDisk (~ or /tmp under 2G free)
  OnHostDown OnHostUp (server only)   OnEvent (everything)
"""
import argparse, bisect, contextlib, fcntl, glob, importlib, io, json, math, os, re, shlex, shutil, signal, sqlite3, subprocess, sys, tempfile, threading, time, traceback, uuid

VERSION = "0.5"
HOME = os.path.abspath(os.path.expanduser(os.environ.get("TINYSHED_HOME") or "~/.tinyshed"))
SELF = os.path.abspath(__file__)
OUT = sys.stdout
FAILURES = ("error", "timeout", "oom", "stalled", "lost")
TERMINAL = ("done", "cancelled") + FAILURES
HOOKS = {"queued": "OnJobQueued", "start": "OnJobStart", "done": "OnJobCompletion", "error": "OnJobError",
         "timeout": "OnJobTimeout", "oom": "OnJobOOM", "stalled": "OnJobStalled", "lost": "OnJobLost", "cancelled": "OnJobCancel",
         "progress": "OnJobProgress", "paused": "OnJobPaused", "resumed": "OnJobResumed", "host_down": "OnHostDown",
         "host_up": "OnHostUp", "critical_disk": "OnCriticalDisk", "adjust": "OnJobAdjusted",
         "released": "OnJobReleased", "reallocated": "OnJobReallocated"}
# job fields that travel server -> host, with defaults
# stall: None = derived from expect once the job reports a total, 0 = off
# stall_off: a live toggle that overrides stall without losing the submitted limit; stall_on_log: unused (output always counts)
# gpus: GPUs claimed (a share of one below 1, else a whole count); vram_mb: per GPU, 0 = the claimed share of its memory
# adjust: 0 = keep the claims as submitted (no fitting to measured usage)
SPEC = dict(name=None, cmd=None, cwd=None, env=None, prio=0, cpus=1, mem_mb=0, timeout=0, retries=0,
            retry_on="error,lost", retry_delay=30, created=None, expect=0, stall=None, stall_on_log=0, stall_off=0, trace_lines=0, work=0,
            owner=None, origin=None, gpus=0, vram_mb=0, adjust=1)  # owner: who submitted (owner_origin); origin: JSON of where from
PROGRESS_EVERY = 30  # seconds: a changed checkpoint becomes a `progress` event at most this often
RATE_WINDOW = 60  # seconds of running time a job's current rate (tshed progress --count) is measured over
DISK_MIN_GB = 2  # free space on ~ or /tmp below this is critical (OnCriticalDisk)
DISK_REWARN_S = 3600  # while a path stays critical, re-emit the event at most this often


class Fail(Exception):
    """An error to show the user as one line, without a traceback."""


def P(*parts):
    return os.path.join(HOME, *parts)


# ───────────────────────────────────────────────────────────────── shared: sqlite, hooks

def connect(name, schema):
    os.makedirs(P("logs"), exist_ok=True)
    db = sqlite3.connect(P(name), timeout=30, isolation_level=None)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA journal_mode=WAL")
    db.executescript(schema)
    return db


@contextlib.contextmanager
def tx(db):
    db.execute("BEGIN IMMEDIATE")
    try:
        yield db
        db.execute("COMMIT")
    except BaseException:
        if db.in_transaction:
            db.execute("ROLLBACK")
        raise


_hooks, _hooks_mtime, _hook_lock, ECHO = {}, None, threading.Lock(), False


def fire(ev):
    """Run the callback(s) for an event. Hook output and tracebacks go to ~/.tinyshed/hooks.log."""
    global _hooks, _hooks_mtime
    if ECHO:
        OUT.write("%s %-10s %-10s %s\n" % (time.strftime("%H:%M:%S"), ev["kind"], ev.get("host") or "-", ev.get("job") or ""))
        OUT.flush()
    path = P("hooks.py")
    with _hook_lock:
        mtime = os.path.getmtime(path) if os.path.exists(path) else None
        if mtime is None:
            return
        with open(P("hooks.log"), "a") as log, contextlib.redirect_stdout(log), contextlib.redirect_stderr(log):
            try:
                if mtime != _hooks_mtime:  # (re)load on change, so long-lived daemons pick up edits
                    _hooks, _hooks_mtime = {}, mtime
                    with open(path) as f:
                        exec(compile(f.read(), path, "exec"), _hooks)
                for name in (HOOKS.get(ev["kind"]), "OnEvent"):
                    if name in _hooks:
                        _hooks[name](ev)
            except Exception:
                traceback.print_exc()


_zmod = False


class _ZstandardAdapter:
    """Adapt python-zstandard (ZstdCompressor/ZstdDecompressor) to the compression.zstd/pyzstd module interface."""
    __name__ = "zstandard"

    def __init__(self, mod):
        self._m = mod

    def compress(self, raw):
        return self._m.ZstdCompressor().compress(raw)

    def decompress(self, blob):
        with self._m.ZstdDecompressor().stream_reader(io.BytesIO(blob)) as r:
            return r.read()

    def open(self, path, mode="rb"):
        return self._m.open(path, mode)


def zmod():
    """A zstd implementation: stdlib (python >= 3.14), pyzstd or zstandard; None means use the zstd binary."""
    global _zmod
    if _zmod is False:
        for name in ("compression.zstd", "pyzstd", "zstandard"):
            try:
                m = importlib.import_module(name)
                _zmod = _ZstandardAdapter(m) if not hasattr(m, "compress") and hasattr(m, "ZstdCompressor") else m
                break
            except ImportError:
                pass
        else:
            if not shutil.which("zstd"):
                sys.exit("tshed: zstd is required: python >= 3.14, or `pip install pyzstd` / `zstandard`, or the zstd binary on PATH")
            _zmod = None
    return _zmod


def pack(obj):
    """JSON -> zstd blob: how every stored job/event payload is kept."""
    raw, z = json.dumps(obj, separators=(",", ":")).encode(), zmod()
    return z.compress(raw) if z else subprocess.run(["zstd", "-qc"], input=raw, capture_output=True, check=True).stdout


def unpack(blob):
    if isinstance(blob, str):  # rows written before compression
        return json.loads(blob)
    z = zmod()
    return json.loads(z.decompress(bytes(blob)) if z else subprocess.run(["zstd", "-dqc"], input=bytes(blob), capture_output=True, check=True).stdout)


@contextlib.contextmanager
def zopen(path):
    """Readable stream of a .zst file's decompressed bytes."""
    z = zmod()
    if z:
        with z.open(path, "rb") as f:
            yield f
        return
    if not os.path.exists(path):
        raise FileNotFoundError(path)
    p = subprocess.Popen(["zstd", "-dqc", path], stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
    try:
        yield p.stdout
    finally:
        if p.stdout:
            p.stdout.close()
        if p.poll() is None:
            p.terminate()
        p.wait()


def compress_log(jid):
    """A job reached a final state: its log will never be appended to again, so keep it as ID.log.zst."""
    src, dst = P("logs", jid + ".log"), P("logs", jid + ".log.zst")
    try:
        z = zmod()
        with open(src, "rb") as i:
            if z:
                with z.open(dst + ".tmp", "wb") as o:
                    shutil.copyfileobj(i, o, 1 << 20)
            else:
                with open(dst + ".tmp", "wb") as o:
                    subprocess.run(["zstd", "-qc"], stdin=i, stdout=o, check=True)
        os.replace(dst + ".tmp", dst)
        os.remove(src)
    except (OSError, subprocess.SubprocessError):
        with contextlib.suppress(OSError):
            os.remove(dst + ".tmp")
        pass  # no log, or compression failed: the plain log stays


TAIL_BYTES = 2000  # the end of the log a job's final event carries


def log_tail(jid, n=TAIL_BYTES):
    """Last n bytes of a job's log, live (plain) or finished (zstd)."""
    path, buf = P("logs", jid + ".log"), b""
    try:
        if os.path.exists(path):
            with open(path, "rb") as f:
                f.seek(0, 2)
                f.seek(max(0, f.tell() - n))
                buf = f.read()
        else:
            with zopen(path + ".zst") as f:
                for chunk in iter(lambda: f.read(1 << 20), b""):
                    buf = (buf + chunk)[-n:]
    except (OSError, EOFError):
        pass
    return buf.decode("utf-8", "replace")


def dur(s):
    """'90', '90s', '30m', '2h', '1d' -> seconds"""
    s = str(s).strip().lower()
    mult = {"s": 1, "m": 60, "h": 3600, "d": 86400}.get(s[-1:])
    return float(s[:-1]) * mult if mult else float(s)


def size(s):
    """'500', '500M', '8G' -> MB"""
    s = str(s).strip().upper().rstrip("B")
    mult = {"K": 1 / 1024, "M": 1, "G": 1024, "T": 1024 * 1024}.get(s[-1:])
    return int(float(s[:-1]) * mult) if mult else int(float(s))


_STEP = re.compile(r"(\d+(?:\.\d+)?)(?:/(\d+(?:\.\d+)?)|(%))$")


def parse_progress(s):
    """A checkpoint line: 'DONE/TOTAL message', 'PCT% message' or just a message -> (done, total, message).
    done/total are None when the first word is not a step."""
    head, _, rest = (s or "").strip().partition(" ")
    m = _STEP.match(head)
    if not m or (m[2] and float(m[2]) <= 0):
        return None, None, (s or "").strip()
    return float(m[1]), float(m[2]) if m[2] else 100.0, rest.strip()


def parse_count(s):
    """A counter line 'NUMBER [UNIT]' (tshed progress --count, $TINYSHED_COUNT) -> (count, unit or None);
    None when it does not start with a finite number."""
    head, _, unit = (s or "").strip().partition(" ")
    try:
        n = float(head)
    except ValueError:
        return None
    return (n, unit.strip()[:16] or None) if math.isfinite(n) else None


class Rate:
    """Throughput of a cumulative counter against running time (the watchdog's clock, pauses left out): `now` over
    the last RATE_WINDOW s (or all of it, if shorter), `avg` from the first count to the latest. A counter that
    goes down (the job started counting again) starts over."""

    def __init__(self, window=None):
        self.window, self.first, self.recent = window or RATE_WINDOW, None, []

    def add(self, t, n):
        if self.recent and n < self.recent[-1][1]:
            self.first, self.recent = None, []
        if self.first is None:
            self.first = (t, n)
        self.recent.append((t, n))
        while len(self.recent) > 1 and self.recent[1][0] <= t - self.window:  # recent[0]: the newest one a window back
            self.recent.pop(0)

    @staticmethod
    def _per(a, b):
        return (b[1] - a[1]) / (b[0] - a[0]) if b[0] - a[0] >= 1 else None

    @property
    def now(self):
        return self._per(self.recent[0], self.recent[-1]) if self.recent else None

    @property
    def avg(self):
        return self._per(self.first, self.recent[-1]) if self.recent else None


# ───────────────────────────────────────────────────────────────── host: state

HOST_SCHEMA = """
CREATE TABLE IF NOT EXISTS jobs(
  id TEXT PRIMARY KEY, name TEXT, cmd TEXT, cwd TEXT, env TEXT, prio INT, cpus INT, mem_mb INT, timeout REAL,
  retries INT, retry_on TEXT, retry_delay REAL, created REAL,
  state TEXT, attempt INT DEFAULT 0, not_before REAL DEFAULT 0, cores TEXT, pid INT, rc INT,
  started REAL, ended REAL, peak_mb INT, cancel INT DEFAULT 0, force INT DEFAULT 0,
  expect REAL DEFAULT 0, stall REAL, stall_on_log INT DEFAULT 0, stall_off INT DEFAULT 0, progress TEXT, beat REAL, trace_lines INT DEFAULT 0,
  pause INT DEFAULT 0, paused_at REAL, paused_s REAL DEFAULT 0, work INT DEFAULT 0, owner TEXT, origin TEXT,
  gpus REAL DEFAULT 0, vram_mb INT DEFAULT 0, adjust INT DEFAULT 1, gpu TEXT, mem_claim INT,
  cnt REAL, cnt_unit TEXT, rate REAL, rate_avg REAL);
CREATE INDEX IF NOT EXISTS jobs_queue ON jobs(state, prio DESC, created);
CREATE TABLE IF NOT EXISTS events(id INTEGER PRIMARY KEY AUTOINCREMENT, ts REAL, job TEXT, kind TEXT, data TEXT);
CREATE TABLE IF NOT EXISTS meta(k TEXT PRIMARY KEY, v TEXT);
CREATE TABLE IF NOT EXISTS withdrawn(id TEXT PRIMARY KEY, gen INT);
"""
GEN_FINAL = 1 << 62  # a withdrawn generation that no submit can outbid: the job was cancelled before it got here


def hdb():
    db = connect("host.db", HOST_SCHEMA)
    have = {r[1] for r in db.execute("PRAGMA table_info(jobs)")}
    for col, decl in (("force", "INT DEFAULT 0"), ("name", "TEXT"),  # v0.2 queues predate these
                      ("expect", "REAL DEFAULT 0"), ("stall", "REAL"), ("stall_on_log", "INT DEFAULT 0"),  # and these
                      ("stall_off", "INT DEFAULT 0"),
                      ("progress", "TEXT"), ("beat", "REAL"), ("trace_lines", "INT DEFAULT 0"),
                      ("pause", "INT DEFAULT 0"), ("paused_at", "REAL"), ("paused_s", "REAL DEFAULT 0"), ("work", "INT DEFAULT 0"),
                      ("owner", "TEXT"), ("origin", "TEXT"),
                      ("gpus", "REAL DEFAULT 0"), ("vram_mb", "INT DEFAULT 0"), ("adjust", "INT DEFAULT 1"), ("gpu", "TEXT"), ("mem_claim", "INT"),
                      ("cnt", "REAL"), ("cnt_unit", "TEXT"), ("rate", "REAL"), ("rate_avg", "REAL")):  # throughput (progress --count)
        if col not in have:
            try:
                db.execute("ALTER TABLE jobs ADD COLUMN %s %s" % (col, decl))
            except sqlite3.OperationalError as e:  # another process migrated first
                if "duplicate" not in str(e):
                    raise
    if not meta(db, "epoch"):  # identifies this incarnation of the event log
        db.execute("INSERT OR IGNORE INTO meta VALUES('epoch',?)", (uuid.uuid4().hex,))
    return db


def meta(db, k, v=None):
    if v is not None:
        db.execute("INSERT OR REPLACE INTO meta VALUES(?,?)", (k, str(v)))
    r = db.execute("SELECT v FROM meta WHERE k=?", (k,)).fetchone()
    return r and r[0]


def load_cfg():
    try:
        with open(P("config.json")) as f:
            return json.load(f)
    except (OSError, ValueError):
        return {}


def parse_cores(s):
    if not isinstance(s, str) or not s.strip():
        raise ValueError("empty core list")
    out = []
    for part in s.split(","):
        if "-" in part:
            a, _, b = part.partition("-")
            if not b:
                raise ValueError("bad range %r" % part)
            lo, hi = int(a), int(b)
            if lo < 0 or lo > hi:
                raise ValueError("bad range %r" % part)
            out += range(lo, hi + 1)
        else:
            v = int(part)
            if v < 0:
                raise ValueError("bad core %r" % part)
            out.append(v)
    return list(dict.fromkeys(out))


def host_cores(cfg):
    if cfg.get("cores"):
        return parse_cores(cfg["cores"])
    aff = getattr(os, "sched_getaffinity", None)  # linux only
    return sorted(aff(0)) if aff else list(range(os.cpu_count() or 1))


def used_cores(db):
    used = set()
    for r in db.execute("SELECT cores FROM jobs WHERE state='running' AND cores IS NOT NULL"):
        used.update(parse_cores(r[0]))
    return used


GPU_STEP = 0.05  # GPU shares are fitted to usage in steps of 5% of one GPU
MEM_STEP = 100  # MB: RAM and VRAM claims are fitted to usage in steps of this
EPS = 1e-6  # float slack when comparing GPU shares (0.1 + 0.2 must fit in 0.3)
_gpu_inv = [0.0, {}, {}]  # (when, {index: memory MB}, {index: its PCI-local CPUs}): nvidia-smi is too slow to ask every second


def nvidia_smi(*args):
    """nvidia-smi's output, or '' where there is none or it fails."""
    if not shutil.which("nvidia-smi"):
        return ""
    try:
        r = subprocess.run(["nvidia-smi", *args], capture_output=True, text=True, timeout=10)
        return r.stdout if r.returncode == 0 else ""
    except (OSError, subprocess.SubprocessError):
        return ""


APPLE_GPU_MEM = 0.75  # of RAM: about what Metal lets GPU allocations reach on Apple Silicon (recommendedMaxWorkingSetSize)


def ioreg_gpu():
    """ioreg's GPU accelerator entry (Apple Silicon's AGX), or '' where there is none."""
    if sys.platform != "darwin":
        return ""
    try:
        return subprocess.run(["ioreg", "-r", "-d", "1", "-c", "IOAccelerator"], capture_output=True, text=True, timeout=5).stdout
    except (OSError, subprocess.SubprocessError):
        return ""


def apple_util(text):
    """The Apple GPU's utilization from its driver's counters (ioreg, no root): Device − Renderer − Tiler Utilization %,
    the part of the device's busy time that is not the graphics pipeline, at least 0; None without the counters."""
    u = {k: int(v) for k, v in re.findall(r'"(Device|Renderer|Tiler) Utilization %" *= *(\d+)', text or "")}
    return max(0, u["Device"] - u.get("Renderer", 0) - u.get("Tiler", 0)) if "Device" in u else None


def parse_apple_gpu(text, ram_mb):
    """An Apple Silicon GPU as status lists GPUs, from ioreg (no root): index 0, 'Apple M4 Pro (20-core GPU)', its
    utilization (apple_util), the memory GPU work has in use and APPLE_GPU_MEM of RAM as its total (memory is unified);
    None when ioreg shows no utilization (an Intel Mac's GPU, or none)."""
    util = apple_util(text)
    if util is None:
        return None
    model = re.search(r'"model" = "([^"]+)"', text)
    ncore = re.search(r'"gpu-core-count" = (\d+)', text)
    used = re.search(r'"In use system memory"=(\d+)', text)
    name = (model[1] if model else "Apple GPU") + (" (%s-core GPU)" % ncore[1] if ncore else "")
    return dict(index=0, name=name, util=util, mem_used=int(used[1]) >> 20 if used else None,
                mem_total=int(ram_mb * APPLE_GPU_MEM) if ram_mb else None, power=None)


def ioreg_gpu_clients():
    """ioreg's GPU user clients (one per Metal device a process opened), or '' off macOS."""
    if sys.platform != "darwin":
        return ""
    try:
        return subprocess.run(["ioreg", "-r", "-l", "-w", "0", "-c", "AGXDeviceUserClient"], capture_output=True, text=True,
                              timeout=5).stdout
    except (OSError, subprocess.SubprocessError):
        return ""


def parse_agx_clients(text):
    """{client id: (pid, GPU time in ns)} from ioreg's AGXDeviceUserClient entries (one per Metal device a process
    opened): the entry's `id 0x…`, its creator ("pid 396, WindowServer") and the GPU time its command queues have
    accumulated, whether listed inside AppUsage or as accumulatedGPUTime lines of their own."""
    out = {}
    for blk in re.split(r"\+-o ", text or "")[1:]:
        cid, pid = re.search(r"id (0x[0-9a-fA-F]+)", blk.split("\n", 1)[0]), re.search(r'"IOUserClientCreator" = "pid (\d+)', blk)
        if cid and pid:
            out[cid[1]] = (int(pid[1]), sum(int(x) for x in re.findall(r'"accumulatedGPUTime" *= *(\d+)', blk)))
    return out


_agx = [None]  # the previous GPU-time sample (monotonic time, {client id: (pid, ns)}): per-process use is the change since


def apple_gpu_procs():
    """gpu_procs() for Apple Silicon: ({0: [util %, memory in use MB]}, [[pid, sid, 0, MB, util %]]). A process's
    util is the GPU time its clients accumulated since the previous call over the time between them (each client
    diffed on its own; one new since then counts all of its time), in % of the GPU; memory in use is split by those
    shares. The first call has nothing to diff: no processes."""
    ag = apple_gpu()
    if not ag:
        return {}, []
    t, now = time.monotonic(), parse_agx_clients(ioreg_gpu_clients())
    prev, _agx[0] = _agx[0], (t, now)
    gpus = {0: [ag["util"], ag["mem_used"]]}
    if prev is None or t - prev[0] < 0.2:
        return gpus, []
    used = {}
    for cid, (pid, ns) in now.items():
        old = prev[1].get(cid)
        used[pid] = used.get(pid, 0) + max(0, ns - (old[1] if old and old[0] == pid else 0))
    span, tot = (t - prev[0]) * 1e9, sum(used.values())
    sids = pid_sids(set(used))
    return gpus, [[pid, sids.get(pid), 0, round((ag["mem_used"] or 0) * ns / tot) if tot else 0, round(100 * ns / span, 1)]
                  for pid, ns in sorted(used.items())]


def apple_host():
    """Whether this machine has an Apple Silicon GPU tshed can read (then every job gets a GPU%, -g or not)."""
    return apple_util(ioreg_gpu()) is not None


def apple_gpu():
    try:
        ram = os.sysconf("SC_PHYS_PAGES") * os.sysconf("SC_PAGE_SIZE") >> 20
    except (OSError, ValueError):
        ram = None
    return parse_apple_gpu(ioreg_gpu(), ram)


def gpu_inventory(cfg):
    """{index: memory MB} of the GPUs jobs may claim: every NVIDIA GPU (else an Apple Silicon GPU, index 0), or only
    config `gpus` ("0-1", "" = none). Asked of nvidia-smi / ioreg at most once a minute."""
    if time.time() - _gpu_inv[0] > 60:
        out = nvidia_smi("--query-gpu=index,memory.total,pci.bus_id", "--format=csv,noheader,nounits")
        inv, local = {}, {}
        if not out and (ag := apple_gpu()):
            inv[0] = ag["mem_total"] or VRAM_UNKNOWN
        for line in out.splitlines():
            f = [x.strip() for x in line.split(",")]
            if len(f) == 3 and f[0].isdigit() and f[1].isdigit():
                inv[int(f[0])] = int(f[1])
                dom, _, rest = f[2].lower().partition(":")  # nvidia-smi: 00000000:09:00.0, sysfs: 0000:09:00.0
                with contextlib.suppress(OSError, ValueError):
                    with open("/sys/bus/pci/devices/%s:%s/local_cpulist" % (dom[-4:], rest)) as fh:
                        local[int(f[0])] = set(parse_cores(fh.read().strip()))
        if not inv and _gpu_inv[1] and not out:  # transient nvidia-smi failure: keep previous cache briefly
            _gpu_inv[0] = time.time() - 55
        else:
            _gpu_inv[:] = [time.time(), inv, local]
    inv = _gpu_inv[1]
    if cfg.get("gpus") is not None:
        allowed = set(parse_cores(cfg["gpus"])) if cfg["gpus"] else set()
        inv = {i: m for i, m in inv.items() if i in allowed}
    return inv


def gpu_local_cpus(index):
    """The CPUs on the same NUMA node / PCIe root as GPU index (all of them on single-socket desktops), or None."""
    return _gpu_inv[2].get(index)


_topo = [0.0, None, {}]  # (when, the CPU set it covers, topology)


def cpu_topology(cfg):
    """{cpu: (physical core, L3 group, speed rank)} for the CPUs jobs may use, from sysfs (Linux): the core is its
    lowest SMT sibling, the L3 group the lowest CPU sharing its last-level cache (an AMD CCX/CCD), the rank
    amd_pstate's preferred-core ranking, else cpu_capacity (big.LITTLE, Intel P/E cores), else the top clock.
    {} where sysfs says nothing (macOS, some VMs): every CPU is then its own core in one group, as before.
    Re-read every 10 minutes."""
    cores = tuple(host_cores(cfg))
    if _topo[1] == cores and time.time() - _topo[0] < 600:
        return _topo[2]
    base, out = "/sys/devices/system/cpu/cpu%d/", {}
    read = lambda path: open(path).read().strip()
    for c in cores:
        try:
            core = min(parse_cores(read(base % c + "topology/thread_siblings_list")))
        except (OSError, ValueError):
            out = {}
            break
        l3, lvl = None, -1
        for idx in sorted(glob.glob(base % c + "cache/index*")):
            with contextlib.suppress(OSError, ValueError):
                lv = int(read(idx + "/level"))
                if lv > lvl:
                    l3, lvl = min(parse_cores(read(idx + "/shared_cpu_list"))), lv
        rank = 0
        for name in ("cpufreq/amd_pstate_prefcore_ranking", "cpu_capacity", "cpufreq/cpuinfo_max_freq"):
            with contextlib.suppress(OSError, ValueError):
                rank = int(read(base % c + name))
                break
        out[c] = (core, l3 if l3 is not None else 0, rank)
    _topo[:] = [time.time(), cores, out]
    return out


SMT_MODES = ("spread", "pair")  # config.json "smt": one thread per physical core first (default), or both threads of a core


def smt_pair(cfg):
    """Whether this host places jobs on both threads of a core before the next core (config.json `"smt": "pair"`)."""
    return cfg.get("smt") == "pair"


def cpu_list(cpus):
    """[0, 1, 2, 12, 13] -> '0-2,12-13'"""
    out, run = [], []
    for c in sorted(cpus):
        if run and c == run[-1] + 1:
            run.append(c)
        else:
            run and out.append(run)
            run = [c]
    run and out.append(run)
    return ",".join("%d-%d" % (r[0], r[-1]) if len(r) > 1 else "%d" % r[0] for r in out)


def pick_cores(need, free, topo, fast=True, pack=True, local=None, pair=False):
    """Which of the free CPUs a job of `need` CPUs gets, greedily (no solver), best first:
    1. distinct physical cores that are wholly free (no other job on a sibling thread), from as few L3 groups as
       possible: the group that fits the job most tightly (pack), or the fastest group that fits (not pack: GPU jobs,
       whose feeder threads want fast cores and an L3 of their own); a job bigger than any group takes whole groups first;
       pair (the host's `"smt": "pair"`): every thread of each such core, both of one before the next, so a job fills
       an L3 group's threads (0-7,16-23 on a 16-core Zen) before it spills into the next group;
    2. then the other threads of the cores it took (it shares a core with itself);
    3. last, threads on cores another job already uses.
    fast: the faster cores first (a group's speed is its best core's rank), else the slower ones (CPU-only jobs on a GPU
    host leave the fast cores to GPU jobs). local: the CPUs near the job's GPU, used if enough of them are free.
    Without topology every CPU is a core of its own in one group: the free CPUs in order, as before."""
    free = list(free)
    idle = set(free)  # whether a core is wholly free is judged on every free CPU, not just the ones near the GPU
    if local:
        near = [c for c in free if c in local]
        if len(near) >= need:
            free = near
    need = min(need, len(free))
    info = lambda c: topo.get(c) or (("cpu", c), 0, 0)
    fs, members = set(free), {}
    for c in set(topo) | idle:
        members.setdefault(info(c)[0], []).append(c)
    sign = -1 if fast else 1
    order = lambda c: (sign * info(c)[2], c)
    whole = {k: min((x for x in m if x in fs), key=order) for k, m in members.items() if all(x in idle for x in m) and any(x in fs for x in m)}
    groups = {}
    for k, first in whole.items():  # per core: its best free thread, and with pair its other free threads after it
        ths = [first] + (sorted((x for x in members[k] if x in fs and x != first), key=order) if pair else [])
        groups.setdefault(info(first)[1], []).append(ths)
    for g, cs in groups.items():  # a group's CPUs, fastest core first; its size is counted in CPUs
        groups[g] = [x for ths in sorted(cs, key=lambda ths: order(ths[0])) for x in ths]
    speed = {g: sign * max(info(c)[2] for c in cs) for g, cs in groups.items()}
    picked, left = [], need
    while left and groups:
        fits = [g for g in groups if len(groups[g]) >= left]
        if fits:  # the rest fits in one group
            g = min(fits, key=lambda g: (len(groups[g]), speed[g], g) if pack else (speed[g], len(groups[g]), g))
            picked += groups.pop(g)[:left]
            break
        g = min(groups, key=lambda g: (-len(groups[g]), speed[g], g))  # too big for any group: whole groups, largest first
        picked += groups[g]
        left -= len(groups.pop(g))
    used_groups = {info(c)[1] for c in picked}
    own = sorted((c for c in fs if c not in picked and info(c)[0] in {info(p)[0] for p in picked}), key=order)
    rest = sorted((c for c in fs if c not in picked and c not in own), key=lambda c: (info(c)[1] not in used_groups, order(c)))
    return (picked + own + rest)[:need]


def shrink_cores(mine, want, topo, busy, pair=False):
    """The `want` CPUs a job keeps of `mine` when its core claim is cut: one thread per physical core before both
    threads of one (pair: every thread of a core before the next core), in the L3 groups it used most, its busiest
    cores first. busy: {cpu: busy ticks in the window}."""
    info = lambda c: topo.get(c) or (("cpu", c), 0, 0)
    group_use, by_core = {}, {}
    for c in mine:
        group_use[info(c)[1]] = group_use.get(info(c)[1], 0) + busy.get(c, 0)
        by_core.setdefault(info(c)[0], []).append(c)
    threads = [sorted(cs, key=lambda c: (-busy.get(c, 0), c)) for cs in by_core.values()]
    threads.sort(key=lambda cs: (-group_use[info(cs[0])[1]], -sum(busy.get(c, 0) for c in cs), cs[0]))
    if pair:
        return sorted([c for cs in threads for c in cs][:want])
    keep = [cs[0] for cs in threads][:want]
    keep += sorted((c for cs in threads for c in cs[1:]), key=lambda c: (-group_use[info(c)[1]], -busy.get(c, 0), c))[:want - len(keep)]
    return sorted(keep)


def host_mem_mb(cfg):
    """RAM that -m claims may add up to: config `mem` ("120G"), else the machine's physical memory; None if unknown."""
    if cfg.get("mem"):
        return size(cfg["mem"])
    try:
        return os.sysconf("SC_PHYS_PAGES") * os.sysconf("SC_PAGE_SIZE") >> 20
    except (OSError, ValueError):
        return None


def gpu_claims(db):
    """{GPU index: [share, VRAM MB]} claimed by running and paused jobs (a paused job keeps its GPU memory)."""
    out = {}
    for r in db.execute("SELECT gpu FROM jobs WHERE state IN ('running','paused') AND gpu IS NOT NULL"):
        for idx, share, vram in json.loads(r[0]):
            c = out.setdefault(idx, [0.0, 0])
            c[0] += share
            c[1] += vram
    return out


def mem_claimed(db):
    return db.execute("SELECT coalesce(sum(mem_claim),0) FROM jobs WHERE state IN ('running','paused')").fetchone()[0]


def gpu_free(db, inv):
    """{index: [free share, free VRAM MB, total VRAM MB]} of the claimable GPUs."""
    claims = gpu_claims(db)
    return {i: [1.0 - claims.get(i, [0, 0])[0], total - claims.get(i, [0, 0])[1], total] for i, total in inv.items()}


def gpu_vram(want, vram_mb, total):
    """VRAM a claim takes on one GPU of total MB: --vram, else the claimed share of the GPU's memory; never more than it has."""
    return min(vram_mb or round(min(want, 1.0) * total), total)


def fit_gpus(want, vram_mb, free, force=False):
    """GPUs for a claim, picked greedily (no solver) from free = {index: [free share, free VRAM, total VRAM]}.
    A share below 1 goes to the first GPU by index with that much share and VRAM left, so small claims pack together
    and whole GPUs stay whole; N GPUs take the first N that no job claims any of. Returns [[index, share, VRAM MB]],
    or None if it does not fit now. force: the least claimed GPUs, fit or not."""
    if not free:
        return None
    n = 1 if want < 1 else (min(int(round(want)), len(free)) if force else int(round(want)))
    share = min(want, 1.0)
    if force:
        picked = sorted(free, key=lambda i: (-free[i][0], i))[:n]
    else:
        picked = [i for i in sorted(free) if free[i][0] >= share - EPS and free[i][1] >= gpu_vram(want, vram_mb, free[i][2])][:n]
        if len(picked) < n:
            return None
    return [[i, share, gpu_vram(want, vram_mb, free[i][2])] for i in picked]


def take_gpus(free, gpu):
    for i, share, vram in gpu or ():
        free[i][0] -= share
        free[i][1] -= vram


def check_cfg(cfg):
    """Reject a config that would break the agent before it reaches disk."""
    if not isinstance(cfg, dict):
        raise Fail("config must be a JSON object")
    def _bool(k):
        if k in cfg and not isinstance(cfg[k], bool):
            raise ValueError("must be true or false")
    def _down_after(c):
        if c.get("down_after") is not None:
            v = float(c["down_after"])
            if not math.isfinite(v) or v < 0:
                raise ValueError("must be >= 0")
    for key, check in (("cores", lambda c: host_cores(c) or (_ for _ in ()).throw(ValueError("no cores"))),
                       ("gpus", lambda c: c.get("gpus") and parse_cores(c["gpus"])),
                       ("mem", lambda c: c.get("mem") and size(c["mem"])), ("slack", slack),
                       ("auto_reallocate", lambda c: _bool("auto_reallocate")),
                       ("reallocate_queued", lambda c: _bool("reallocate_queued")),
                       ("down_after", _down_after),
                       ("smt", lambda c: c.get("smt") in (None,) + SMT_MODES or (_ for _ in ()).throw(ValueError("must be %s" % " or ".join(SMT_MODES))))):
        try:
            check(cfg)
        except (AttributeError, TypeError, ValueError) as e:
            raise Fail("bad config %s: %s" % (key, e))
    return cfg


def save_cfg(cfg):
    """Atomically replace this machine's config.json; the agent reloads it every second."""
    check_cfg(cfg)
    path, tmp = P("config.json"), P("config.json.tmp")
    with open(tmp, "w") as f:
        json.dump(cfg, f, indent=2, sort_keys=True)
        f.write("\n")
    os.replace(tmp, path)
    return cfg


def edit_cfg(cfg, label, put, run=subprocess.call):
    """Open cfg as JSON in $EDITOR; validate and put() it on save. Returns (ok, message)."""
    ed = shlex.split(os.environ.get("VISUAL") or os.environ.get("EDITOR") or "vi")
    fd, path = tempfile.mkstemp(prefix="tshed-config-", suffix=".json")
    with os.fdopen(fd, "w") as f:
        f.write("// tshed config - edit and save; // lines are ignored\n"
                "// host keys: name, cores (e.g. \"0-15\"), home ({\"dest\",\"cmd\"} or null), gpus (\"0-1\"), mem (\"120G\"), slack (0.2)\n"
                "// server keys: auto_reallocate (bool, default true), down_after (seconds, default 600), reallocate_queued (bool, default true)\n")
        json.dump(cfg, f, indent=2, sort_keys=True)
        f.write("\n")
    with open(path) as f:
        before = f.read()
    rc = run(ed + [path])
    if isinstance(rc, int) and rc:
        return False, "editor exited %d; config not changed (your edit is at %s)" % (rc, path)
    with open(path) as f:
        after = f.read()
    if after == before:
        os.unlink(path)
        return True, "config unchanged (%s)" % label
    body = "\n".join(l for l in after.splitlines() if not l.lstrip().startswith("//"))
    try:
        put(check_cfg(json.loads(body)))
    except Exception as e:
        return False, "config not saved: %s; your edit is at %s" % (e, path)
    os.unlink(path)
    return True, "saved config (%s)" % label


def emit(db, jid, kind, extra=None):
    """Append an event carrying a full snapshot of the job row. Call inside tx()."""
    row = db.execute("SELECT * FROM jobs WHERE id=?", (jid,)).fetchone()
    if not row:
        return None
    data = dict(row)
    data.update(extra or {})
    return log_event(db, jid, kind, data)


def log_event(db, jid, kind, data):
    """Insert one event row (jid None for host-level events) and return it as hooks see it. Call inside tx()."""
    ts = time.time()
    eid = db.execute("INSERT INTO events(ts,job,kind,data) VALUES(?,?,?,?)", (ts, jid, kind, pack(data))).lastrowid
    return dict(host=load_cfg().get("name"), eid=eid, ts=ts, job=jid, kind=kind, data=data)


def transition(db, jid, kind, extra=None, **cols):
    """Atomically update a job and log the event, then run host-side hooks."""
    with tx(db):
        if cols:
            db.execute("UPDATE jobs SET %s WHERE id=?" % ",".join(k + "=?" for k in cols), list(cols.values()) + [jid])
        ev = emit(db, jid, kind, extra)
    if ev:
        fire(ev)


def finish(db, jid, kind, rc=None, peak_mb=None, **extra):
    """End an attempt: requeue with backoff if the failure is retryable, else make it final."""
    j = db.execute("SELECT * FROM jobs WHERE id=?", (jid,)).fetchone()
    if j["cancel"] and kind != "done":
        kind = "cancelled"
    now = time.time()
    cols = dict(state=kind, rc=rc, ended=now, pid=None, cores=None, gpu=None, mem_claim=None, peak_mb=peak_mb)
    final = not (kind in FAILURES and kind in j["retry_on"].split(",") and j["attempt"] <= j["retries"])
    if not final:
        cols.update(state="queued", not_before=now + j["retry_delay"] * 2 ** (j["attempt"] - 1))
    transition(db, jid, kind, dict(extra, final=final), **cols)
    if final:
        compress_log(jid)


def events_after(db, after, limit=500):
    return [dict(eid=r["id"], ts=r["ts"], job=r["job"], kind=r["kind"], data=unpack(r["data"]))
            for r in db.execute("SELECT * FROM events WHERE id>? ORDER BY id LIMIT ?", (after, limit))]


# ───────────────────────────────────────────────────────────────── host: watchdog (one per running job)

def session_usage(sids, swap=False):
    """{sid: [RSS MB, CPU seconds]} summed over every process whose session id is in sids (shared
    pages counted per process). Linux CPU includes reaped children (cutime/cstime); macOS sees only
    live processes.
    swap: also [..., swapped-out MB] (Linux VmSwap; 0 elsewhere): memory the job holds that RSS misses."""
    sids = {str(s) for s in sids}
    out = {s: [0, 0.0, 0] for s in sids}
    if not sids:
        return out
    if os.path.isdir("/proc/self"):
        page, hz = os.sysconf("SC_PAGE_SIZE"), os.sysconf("SC_CLK_TCK")
        for pid in os.listdir("/proc"):
            if pid.isdigit():
                try:
                    with open("/proc/%s/stat" % pid) as f:
                        # after comm: [0]=state [3]=session [11..14]=utime stime cutime cstime [21]=rss pages
                        fields = f.read().rsplit(")", 1)[1].split()
                    if fields[3] in sids:
                        u = out[fields[3]]
                        u[0] += int(fields[21]) * page
                        u[1] += sum(int(x) for x in fields[11:15]) / hz
                        if swap:
                            with open("/proc/%s/status" % pid) as f:
                                u[2] += next((int(l.split()[1]) for l in f if l.startswith("VmSwap:")), 0) << 10
                except (OSError, IndexError, ValueError):
                    pass
        return {k: [int(v[0]) >> 20, v[1]] + ([int(v[2]) >> 20] if swap else []) for k, v in out.items()}
    try:  # macOS / BSD: ps has no session column; getsid() per process
        ps = subprocess.run(["ps", "-axo", "pid=,rss=,time="], capture_output=True, text=True, timeout=10).stdout
        for line in ps.splitlines():
            p = line.split()
            if len(p) < 3:
                continue
            try:
                sid = str(os.getsid(int(p[0])))
            except (OSError, ValueError):
                continue
            if sid in sids:
                u = out[sid]
                u[0] += int(p[1])
                d, _, hms = p[2].rpartition("-")  # [[dd-]hh:]mm:ss.ss
                secs = 0.0
                for part in hms.split(":"):
                    secs = secs * 60 + float(part)
                u[1] += secs + int(d or 0) * 86400
    except (OSError, ValueError, IndexError, subprocess.SubprocessError):
        pass
    return {k: [int(v[0]) >> 10, v[1]] + ([0] if swap else []) for k, v in out.items()}


def session_rss_mb(sids):
    return sum(v[0] for v in session_usage(sids).values())


def tree_rss_mb(sid):
    """Summed RSS of every process in the job's session (shared pages are counted per process)."""
    return session_rss_mb({sid})


def job_usage(db):
    """Live usage of running jobs: ({id: [CPU% of its assigned cores or None, RSS MB]}, summed RSS MB,
    sum of their RAM claims MB (-m, or what it was fitted to) or None if any set no -m). CPU% = CPU-seconds delta since
    the previous status() call / (elapsed * cores assigned); the baseline lives in host.db meta."""
    rows = db.execute("SELECT id, pid, cores, cpus, coalesce(mem_claim, mem_mb) AS mem_mb FROM jobs "
                      "WHERE state IN ('running','paused')").fetchall()  # paused: RAM still held
    reserved = None if any(not r["mem_mb"] for r in rows) else sum(r["mem_mb"] for r in rows)
    use = session_usage({r["pid"] for r in rows if r["pid"]})
    now = time.time()
    try:
        prev = json.loads(meta(db, "jobcpu") or "{}")
    except ValueError:
        prev = {}
    jobs, base = {}, {}
    for r in rows:
        rss, cpu = use.get(str(r["pid"]), [0, 0.0]) if r["pid"] else [0, 0.0]
        ncores = len(parse_cores(r["cores"])) if r["cores"] else max(1, r["cpus"] or 1)
        pct, b = None, prev.get(r["id"])
        if b and b[2] == r["pid"]:
            span, dcpu = now - b[0], cpu - b[1]
            if 0 <= span < 0.5:  # too soon for a reading: keep the old baseline and value
                pct, b2 = b[3], b
            elif span <= 300:
                pct, b2 = round(max(0.0, 100 * dcpu / (span * ncores)), 1), None
            else:
                b2 = None
        else:
            b2 = None
        base[r["id"]] = b2 or [now, cpu, r["pid"], pct]
        jobs[r["id"]] = [pct, rss]
    meta(db, "jobcpu", json.dumps(base))
    return jobs, sum(v[1] for v in jobs.values()), reserved


def proc_sessions():
    """[(pid, session id)] of every live (not zombie) process we can see. A job is its session: the watchdog starts
    it with setsid, and job control (`set -m`, `cmd &` in an interactive shell) only makes new process groups inside
    it, so the session, not the process group, is what accounting, pause/resume and kills agree on."""
    out = []
    if os.path.isdir("/proc/self"):
        for pid in os.listdir("/proc"):
            if pid.isdigit():
                with contextlib.suppress(OSError, IndexError):
                    with open("/proc/%s/stat" % pid) as f:
                        fields = f.read().rsplit(")", 1)[1].split()  # [0]=state [3]=session
                    if fields[0] != "Z":
                        out.append((int(pid), int(fields[3])))
        return out
    try:  # macOS / BSD: ps has no session id column, getsid() does
        ps = subprocess.run(["ps", "-axo", "pid=,stat="], capture_output=True, text=True, timeout=10).stdout
    except (OSError, subprocess.SubprocessError):
        return out
    for line in ps.splitlines():
        p = line.split()
        if len(p) >= 2 and not p[1].startswith("Z"):
            with contextlib.suppress(OSError, ValueError):
                out.append((int(p[0]), os.getsid(int(p[0]))))
    return out


def session_pids(sid):
    return [pid for pid, s in proc_sessions() if s == sid]


def signal_session(sid, sig):
    """Send sig to every process of a job's session (each process group in it too). Returns how many it reached."""
    n = 0
    with contextlib.suppress(OSError):  # the leader's group first: the common case, and race-free for it
        os.killpg(sid, sig)  # not counted: a zombie leader (not yet reaped) still takes signals
    for pid in session_pids(sid):
        with contextlib.suppress(OSError):
            os.kill(pid, sig)
            n += 1
    return n


def kill_session(sid, tries=50):
    """SIGKILL the whole session until nothing of it is left (a process may fork while we look). True if it is gone."""
    for _ in range(tries):
        if not signal_session(sid, signal.SIGKILL):
            return True
        time.sleep(0.02)
    return not session_pids(sid)


def kill_group(p, grace=10):
    """TERM (then KILL after grace) every process of the job's session, not just its first process group."""
    signal_session(p.pid, signal.SIGTERM)
    signal_session(p.pid, signal.SIGCONT)  # a paused job handles TERM only once it runs again
    end = time.monotonic() + grace
    with contextlib.suppress(subprocess.TimeoutExpired):
        p.wait(timeout=grace)
    while time.monotonic() < end and session_pids(p.pid):  # the leader is gone, others may still be exiting
        time.sleep(0.1)
    kill_session(p.pid)
    p.wait()


# --trace-lines: every bash process of the job (BASH_ENV is read by each non-interactive bash) records the
# command it is about to run in run/ID.where/PID. Subshells skip it (BASHPID != $$); $? survives a DEBUG trap
# by itself, $_ is restored by hand; a failed write (or set -e) never affects the script.
TRACE_BASH = r"""# tshed --trace-lines (see tshed where); sources the job's own BASH_ENV first
[ -n "$TINYSHED_BASH_ENV" ] && . "$TINYSHED_BASH_ENV"
set -T
trap '_tshed_u=$_; [ "$BASHPID" = "$$" ] && { printf "%s:%s\t%s\t%.300s\n" "${BASH_SOURCE[0]:-bash -c}" "$LINENO" "${FUNCNAME[*]}" "$BASH_COMMAND" > "$TINYSHED_WHERE/$$"; } 2>/dev/null || :; : "$_tshed_u"' DEBUG
"""


def host_bin():
    """~/.tinyshed/bin on the host: a `tshed` shim (so jobs can call `tshed progress` whatever their PATH holds)
    and the --trace-lines BASH_ENV file. Rewritten only when they differ, atomically."""
    files = {"tshed": "#!/bin/sh\nexec %s %s \"$@\"\n" % (shlex.quote(sys.executable), shlex.quote(P("tinyshed.py"))),
             "trace.bash": TRACE_BASH}
    os.makedirs(P("bin"), exist_ok=True)
    for name, body in files.items():
        path = P("bin", name)
        with contextlib.suppress(OSError):
            with open(path) as f:
                if f.read() == body:
                    continue
        with open(path + ".%d" % os.getpid(), "w") as f:
            f.write(body)
        os.chmod(f.name, 0o755)
        os.replace(f.name, path)
    return P("bin")


def job_cwd(j):
    """A job's working directory on this host: -C (default ~), or inside its staged work dir (--git/--push)."""
    if j["work"]:
        return os.path.normpath(os.path.join(P("work", j["id"]), os.path.expanduser(j["cwd"] or ".")))
    return os.path.expanduser(j["cwd"] or "~")


def repin(sid, cores):
    """Move every thread of a job's session to new cores (a resumed job gets whatever cores are free). Linux only."""
    setaff = getattr(os, "sched_setaffinity", None)
    if not setaff or not cores:
        return
    want = set(parse_cores(cores))
    for pid in os.listdir("/proc"):
        if pid.isdigit():
            with contextlib.suppress(OSError, IndexError, ValueError):
                with open("/proc/%s/stat" % pid) as f:
                    if f.read().rsplit(")", 1)[1].split()[3] != str(sid):
                        continue
                for tid in os.listdir("/proc/%s/task" % pid):
                    with contextlib.suppress(OSError):
                        setaff(int(tid), want)


def stall_limit(j):
    """Seconds without a checkpoint or output (counted from the start until the first) before the job is stalled;
    0 = no limit. --stall if given, else a quarter of --expect and at least 20 min, else none. stall_off overrides it."""
    if j.get("stall_off"):
        return 0
    if j.get("stall") is not None:
        return j["stall"]
    return max(1200, j["expect"] / 4) if j.get("expect") else 0


def run_job(jid):
    """The watchdog. Inherits a held flock on run/<jid>.lock from the agent: lock released == watchdog dead."""
    db = hdb()
    j = db.execute("SELECT * FROM jobs WHERE id=?", (jid,)).fetchone()
    if j["cancel"]:
        return finish(db, jid, "cancelled")
    stop = []
    signal.signal(signal.SIGTERM, lambda *a: stop.append(1))
    logp, prog, trace = P("logs", jid + ".log"), P("run", jid + ".progress"), P("run", jid + ".where")
    with open(logp, "ab") as log:
        _run_job_body(db, j, jid, stop, log, prog, trace)


def _run_job_body(db, j, jid, stop, log, prog, trace):
    gpu = json.loads(j["gpu"]) if j["gpu"] else []
    gpu_ids = ",".join(str(g) for g, _, _ in gpu)
    log.write(("=== tshed %s attempt %d cores=%s%s %s ===\n" % (jid, j["attempt"], j["cores"], " gpus=" + gpu_ids if gpu else "",
                                                             time.strftime("%F %T"))).encode())
    log.flush()
    cntp = P("run", jid + ".count")
    for f in (prog, cntp):  # a new attempt starts without checkpoints, counts or traces
        with contextlib.suppress(OSError):
            os.remove(f)
    shutil.rmtree(trace, ignore_errors=True)
    cmd = ["bash", "-c", j["cmd"]]
    if j["cores"] and shutil.which("taskset"):
        cmd = ["taskset", "-c", j["cores"]] + cmd
    env = dict(os.environ, **json.loads(j["env"] or "{}"))
    env.update(TINYSHED_JOB=jid, TINYSHED_ATTEMPT=str(j["attempt"]), TINYSHED_CORES=j["cores"] or "", TINYSHED_PROGRESS=prog,
               TINYSHED_COUNT=cntp)
    if gpu:  # its GPUs, numbered as nvidia-smi numbers them (PCI bus order, not CUDA's default fastest-first)
        env.update(CUDA_DEVICE_ORDER="PCI_BUS_ID", CUDA_VISIBLE_DEVICES=gpu_ids, TINYSHED_GPUS=gpu_ids)
    if j["owner"]:  # a job that submits jobs submits them as its own owner
        env["TINYSHED_OWNER"] = j["owner"]
    with contextlib.suppress(OSError):
        env["PATH"] = host_bin() + os.pathsep + env.get("PATH", os.defpath)
        if j["trace_lines"]:
            os.makedirs(trace, exist_ok=True)
            env.update(TINYSHED_WHERE=trace, TINYSHED_BASH_ENV=env.get("BASH_ENV", ""), BASH_ENV=P("bin", "trace.bash"))
    try:
        p = subprocess.Popen(cmd, stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT, env=env,
                             cwd=job_cwd(j), start_new_session=True)
    except OSError as e:
        log.write(("tshed: cannot start: %s\n" % e).encode())
        log.flush()
        return finish(db, jid, "error", rc=127, tail=str(e))
    transition(db, jid, "start", pid=p.pid, progress=None, beat=None, cnt=None, cnt_unit=None, rate=None, rate_avg=None)
    deadline = time.monotonic() + j["timeout"] if j["timeout"] else None
    kind, why, peak, rss, tick, paused_at = None, "", 0, 0, 0, None
    beat, seen, logsize = time.monotonic(), None, os.fstat(log.fileno()).st_size  # last checkpoint, progress file identity
    line, saved_at = None, 0.0  # checkpoint text
    count, unit, cseen, rate, paused_total = None, None, None, Rate(), 0.0  # counter, its file's identity, throughput
    snap = lambda: (line, count, unit, rate.now, rate.avg)
    saved = snap()  # the last recorded one
    live = {k: j[k] for k in ("stall", "stall_off", "expect", "mem_mb")}  # stall and RSS limits; `stall`/`claim` change them live

    def record():
        nonlocal saved, saved_at
        saved, saved_at = snap(), time.monotonic()
        transition(db, jid, "progress", progress=line, beat=time.time(), cnt=count, cnt_unit=unit, rate=rate.now, rate_avg=rate.avg)

    def poll():  # a checkpoint = any write to the progress file or the counter file
        nonlocal seen, beat, line, cseen, count, unit
        with contextlib.suppress(OSError):
            st = os.stat(cntp)
            if (st.st_mtime_ns, st.st_ino, st.st_size) != cseen:
                cseen, beat = (st.st_mtime_ns, st.st_ino, st.st_size), time.monotonic()
                with open(cntp, errors="replace") as f:
                    c = parse_count(f.read(256))
                if c:  # anything else (a torn write) is still a heartbeat
                    count, unit = c
                    rate.add(time.monotonic() - paused_total, count)
        with contextlib.suppress(OSError):
            st = os.stat(prog)
            if (st.st_mtime_ns, st.st_ino, st.st_size) != seen:
                seen, beat = (st.st_mtime_ns, st.st_ino, st.st_size), time.monotonic()
                with open(prog, errors="replace") as f:
                    text = " ".join(f.read(4096).split())[:200]
                if text:  # empty: a torn write or a bare `touch`, still a heartbeat
                    line = text

    while kind is None:
        try:
            p.wait(timeout=1)
            break
        except subprocess.TimeoutExpired:
            tick += 1
        poll()
        if tick % 2 == 0:  # `tshed stall` updates these in host.db; pick it up within ~2s
            r = db.execute("SELECT stall, stall_off, mem_mb FROM jobs WHERE id=?", (jid,)).fetchone()
            if r:
                live.update(stall=r["stall"], stall_off=r["stall_off"], mem_mb=r["mem_mb"])
        n = os.fstat(log.fileno()).st_size  # output counts as a checkpoint: a job that prints is not stalled
        if n != logsize:
            logsize, beat = n, time.monotonic()
        if snap() != saved and (time.monotonic() - saved_at >= PROGRESS_EVERY or (saved[3] is None and rate.now is not None)):  # a first rate at once
            record()
        limit = stall_limit(live)
        if stop:
            kind = "cancelled"
        elif paused_at is not None:  # stopped: no clocks run; wait for cancel or for the agent to hand back cores
            if tick % 2 == 0:
                r = db.execute("SELECT cancel, state, cores FROM jobs WHERE id=?", (jid,)).fetchone()
                if r["cancel"]:
                    kind = "cancelled"
                elif r["state"] == "running":  # resumed: the agent assigned cores
                    repin(p.pid, r["cores"])
                    signal_session(p.pid, signal.SIGCONT)
                    d = time.monotonic() - paused_at
                    deadline, beat, paused_at, paused_total = deadline and deadline + d, beat + d, None, paused_total + d
                    log.write(("=== tshed: resumed after %.0fs, cores=%s %s ===\n" % (d, r["cores"], time.strftime("%F %T"))).encode())
                    log.flush()
        elif deadline and time.monotonic() > deadline:
            kind, why = "timeout", ": ran %.0fs" % j["timeout"]
        elif limit and time.monotonic() - beat > limit:
            kind, why = "stalled", ": no checkpoint or output for %.0fs" % (time.monotonic() - beat)
        elif tick % 2 == 0:
            if live["mem_mb"] or tick % 10 == 0:
                rss = tree_rss_mb(p.pid)
                peak = max(peak, rss)
            r = db.execute("SELECT cancel, pause FROM jobs WHERE id=?", (jid,)).fetchone()
            if live["mem_mb"] and rss > live["mem_mb"]:
                kind = "oom"
            elif r["cancel"]:
                kind = "cancelled"
            elif r["pause"]:  # stop the whole group and give the cores back to the scheduler
                signal_session(p.pid, signal.SIGSTOP)
                paused_at = time.monotonic()
                transition(db, jid, "paused", state="paused", cores=None, paused_at=time.time())
                log.write(("=== tshed: paused %s ===\n" % time.strftime("%F %T")).encode())
                log.flush()
    if kind:
        log.write(("=== tshed: killing job (%s%s) ===\n" % (kind, why)).encode())
        log.flush()
        kill_group(p)
    else:
        kind = "done" if p.returncode == 0 else "error"
        kill_session(p.pid)  # no stragglers outlive the job, whatever process group they moved to
    poll()
    if snap() != saved:  # the final event carries the last checkpoint and rate
        record()
    finish(db, jid, kind, rc=p.returncode, peak_mb=peak, tail=log_tail(jid))
    shutil.rmtree(trace, ignore_errors=True)  # only meaningful while the job runs


# ───────────────────────────────────────────────────────────────── host: agent (the local scheduler)

def detach(args, **kw):
    with open(P("agent.log"), "ab") as log:
        return subprocess.Popen([sys.executable, SELF] + args, stdin=subprocess.DEVNULL, stdout=log, stderr=log,
                                start_new_session=True, **kw)


def try_lock(path):
    """Return a locked file object, or None if another process holds the lock."""
    os.makedirs(os.path.dirname(path), exist_ok=True)
    f = open(path, "a+")
    try:
        fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
        return f
    except OSError:
        f.close()
        return None


def agent_alive():
    f = try_lock(P("agent.lock"))
    if f:
        f.close()
    return not f


def reconcile(db):
    """A 'running' job whose watchdog lock is free has lost its watchdog (crash, kill -9, reboot)."""
    for j in db.execute("SELECT id FROM jobs WHERE state IN ('running','paused')").fetchall():
        f = try_lock(P("run", j["id"] + ".lock"))
        if not f:
            continue
        with f:
            j = db.execute("SELECT * FROM jobs WHERE id=?", (j["id"],)).fetchone()
            if j["state"] not in ("running", "paused"):  # the watchdog finished normally in the meantime
                continue
            if j["pid"]:  # kill the orphaned job, but only if a pid in its session provably still is our job (linux)
                tag = ("TINYSHED_JOB=" + j["id"]).encode()
                for pid in [j["pid"]] + [p for p in session_pids(j["pid"]) if p != j["pid"]]:
                    try:
                        with open("/proc/%d/environ" % pid, "rb") as e:
                            if tag in e.read().split(b"\0"):
                                kill_session(j["pid"])
                                break
                    except (OSError, TypeError):
                        pass
            finish(db, j["id"], "lost", tail=log_tail(j["id"]))


def schedule(db, cfg, kids):
    """Strict priority order over cores, RAM (-m) and GPUs (-g, --vram): highest prio first, FIFO within a priority.
    A job that does not fit is never overtaken on what it waits for: it holds back the free cores and RAM it needs and,
    while its GPUs are not free, no job behind it gets a GPU. Jobs behind it may use what is left over.
    Forced jobs (`tshed edit --force`) go first and start at once: idle cores first, then they share busy ones;
    RAM and GPUs are overcommitted if need be."""
    cores = host_cores(cfg)
    used = used_cores(db)
    free = [c for c in cores if c not in used]
    ram = host_mem_mb(cfg)
    ram_free = ram - mem_claimed(db) if ram else None
    inv = gpu_inventory(cfg)
    gfree, gpu_blocked, topo = gpu_free(db, inv), False, cpu_topology(cfg)

    def pick(n, gpu_job, gpu=None):  # GPU jobs: the fastest cores near their GPU; CPU jobs: packed, slow end first on GPU hosts
        local = set.union(*[gpu_local_cpus(g) or set(cores) for g, _, _ in gpu]) if gpu else None
        return pick_cores(n, free, topo, fast=gpu_job or not inv, pack=not gpu_job, local=local, pair=smt_pair(cfg))
    for j in db.execute("SELECT id, cpus, mem_mb, gpus, vram_mb, force, state FROM jobs WHERE cancel=0 AND ((state='queued' AND "
                        "(force=1 OR not_before<=?)) OR (state='paused' AND pause=0)) ORDER BY force DESC, prio DESC, created, id",
                        (time.time(),)).fetchall():
        need = min(max(1, j["cpus"]), len(cores))
        if j["state"] == "paused":  # resume: it kept its RAM and GPUs; its watchdog (holding the lock) re-pins and continues it
            held = db.execute("SELECT gpu FROM jobs WHERE id=?", (j["id"],)).fetchone()[0]
            mine = pick(need, bool(j["gpus"]), json.loads(held) if held else None)
            free = [c for c in free if c not in mine]
            if len(mine) < need:  # not enough: the cores it got are held back for it
                continue
            with tx(db):
                n = db.execute("UPDATE jobs SET state='running', cores=?, paused_s=coalesce(paused_s,0)+?-paused_at, paused_at=NULL "
                               "WHERE id=? AND state='paused' AND pause=0 AND cancel=0",
                               (",".join(map(str, sorted(mine))), time.time(), j["id"])).rowcount
                ev = emit(db, j["id"], "resumed") if n else None
            if ev:
                fire(ev)
            continue
        mem = min(j["mem_mb"] or 0, ram) if ram else 0
        gpu = None
        if j["gpus"]:
            if not inv or (not j["force"] and j["gpus"] >= 1 and int(round(j["gpus"])) > len(inv)):
                continue  # never runs here (no GPUs, or too few allowed): it waits without holding anything back
            if j["force"] or not gpu_blocked:
                gpu = fit_gpus(j["gpus"], j["vram_mb"], gfree, force=bool(j["force"]))
        fits = need <= len(free) and (ram_free is None or mem <= ram_free) and (not j["gpus"] or gpu is not None)
        if not fits and not j["force"]:  # hold back what it needs; it starts once all of it is there
            held = pick(need, bool(j["gpus"]), gpu)
            free = [c for c in free if c not in held]
            if ram_free is not None:
                ram_free = max(0, ram_free - mem)
            if gpu:
                take_gpus(gfree, gpu)
            elif j["gpus"]:
                gpu_blocked = True
            continue
        f = try_lock(P("run", j["id"] + ".lock"))
        if not f:  # previous attempt's watchdog is still exiting
            continue
        with f:
            mine = pick(need, bool(j["gpus"]), gpu)
            mine += [c for c in cores if c not in free][:need - len(mine)]  # forced: busy cores make up the rest
            free = [c for c in free if c not in mine]
            with tx(db):
                n = db.execute("UPDATE jobs SET state='running', attempt=attempt+1, cores=?, gpu=?, mem_claim=?, started=?, ended=NULL, "
                               "rc=NULL, pid=NULL, force=0, pause=0, paused_at=NULL, paused_s=0 WHERE id=? AND state='queued' AND cancel=0",
                               (",".join(map(str, sorted(mine))), json.dumps(gpu) if gpu else None, mem or None, time.time(), j["id"])).rowcount
            if n:  # the watchdog inherits the held lock
                if ram_free is not None:
                    ram_free -= mem
                take_gpus(gfree, gpu)
                kids.append(detach(["_run", j["id"]], pass_fds=[f.fileno()]))


ADJUST_EVERY = 2  # s between usage samples of running jobs
ADJUST_WINDOW = 120  # s of samples after which a job's claims are fitted to its peak usage
ADJUST_SETTLE = 10  # s after an adjustment before sampling resumes (migrated threads, refilled caches)
ADJUST_MIN_SAMPLES = 10  # a window with fewer samples (a busy or restarted agent) decides nothing
SLACK = 0.2  # default headroom (config `slack`): a claim is fitted to peak / (1 - slack)
GPU_SEEN_MB = 256  # a job counts as using its GPU once it holds this much VRAM there (a CUDA context) or any utilization


def slack(cfg):
    v = cfg.get("slack")
    v = SLACK if v is None else float(v)
    if not 0 <= v < 1:
        raise ValueError("slack must be at least 0 and below 1")
    return v


def ceil_step(x, step):
    return math.ceil(x / step - 1e-9) * step


def pid_sids(pids):
    """{pid: its session id as a string} (Linux; elsewhere its process group, as session_usage)."""
    out = {}
    if os.path.isdir("/proc/self"):
        for pid in pids:
            with contextlib.suppress(OSError, IndexError):
                with open("/proc/%d/stat" % pid) as f:
                    out[pid] = f.read().rsplit(")", 1)[1].split()[3]
        return out
    with contextlib.suppress(OSError, ValueError, subprocess.SubprocessError):
        ps = subprocess.run(["ps", "-axo", "pid=,pgid="], capture_output=True, text=True, timeout=10).stdout
        for line in ps.splitlines():
            p = line.split()
            if len(p) == 2 and int(p[0]) in pids:
                out[int(p[0])] = p[1]
    return out


def gpu_procs():
    """What nvidia-smi says about each GPU and each process on one: ({index: [util %, memory used MB]},
    [[pid, session id, GPU index, VRAM MB, SM % or None]]). Per-process SM % comes from `nvidia-smi pmon`
    (about a second; None where the GPU or driver does not report it)."""
    num = lambda x: int(x) if x.isdigit() else None
    gpus, by_uuid, mem, sm = {}, {}, {}, {}
    for line in nvidia_smi("--query-gpu=index,uuid,utilization.gpu,memory.used", "--format=csv,noheader,nounits").splitlines():
        f = [x.strip() for x in line.split(",")]
        if len(f) == 4 and f[0].isdigit():
            gpus[int(f[0])], by_uuid[f[1]] = [num(f[2]), num(f[3])], int(f[0])
    if not gpus:  # Apple Silicon: per process from the driver's GPU-time counters
        return apple_gpu_procs()
    for line in nvidia_smi("--query-compute-apps=pid,gpu_uuid,used_memory", "--format=csv,noheader,nounits").splitlines():
        f = [x.strip() for x in line.split(",")]
        if len(f) == 3 and f[0].isdigit() and f[1] in by_uuid:
            key = (int(f[0]), by_uuid[f[1]])
            mem[key] = mem.get(key, 0) + (num(f[2]) or 0)
    for line in nvidia_smi("pmon", "-c", "1", "-s", "u").splitlines():  # gpu pid type sm mem enc dec … command
        f = line.split()
        if len(f) >= 4 and not line.startswith("#") and f[0].isdigit() and f[1].isdigit():
            sm[(int(f[1]), int(f[0]))] = num(f[3])
    sids = pid_sids({pid for pid, _ in set(mem) | set(sm)})
    return gpus, [[pid, sids.get(pid), g, mem.get((pid, g), 0), sm.get((pid, g))] for pid, g in sorted(set(mem) | set(sm))]


def job_gpu_usage(jobs, gpus, procs, holders=None):
    """{job id: {GPU index: [util % or None, VRAM MB]}} from a gpu_procs() sample; jobs = {id: (session id, its GPU
    assignment)}, holders = {GPU index: how many jobs claim it} (default: counted from jobs). A job's use is what its
    processes do; a process pmon shows '-' for is idle, if pmon reports SM % for any process on that GPU. Where the
    GPU's own readings can only be the job's (it alone claims the GPU and no other process loads it), they stand in
    for what nvidia-smi cannot say per process: inside a container it sees no pids, some GPUs report no SM %.
    Otherwise the job's utilization there stays None and its GPU share is not fitted."""
    by_sid = {str(sid): jid for jid, (sid, _) in jobs.items()}
    out, seen, measured, load = {}, set(), set(), {}  # load: GPU -> jobs (None = not tshed's) whose processes use it
    for pid, sid, g, mb, pct in procs:
        seen.add(g)
        jid = by_sid.get(str(sid))
        if pct is not None:
            measured.add(g)  # pmon reports SM % on this GPU: a process it shows '-' for did not run a kernel
        if (pct or 0) > 0 or mb >= GPU_SEEN_MB:
            load.setdefault(g, set()).add(jid)
        if jid is None:
            continue
        u = out.setdefault(jid, {}).setdefault(g, [None, 0])
        u[1] += mb
        if pct is not None:
            u[0] = (u[0] or 0) + pct
    claimants = {}
    for jid, (_, gpu) in jobs.items():
        for g, _, _ in gpu:
            claimants.setdefault(g, []).append(jid)
    for g, js in claimants.items():
        alone = len(js) == 1 and (holders or {}).get(g, 1) == 1 and g in gpus and load.get(g, set()) <= {js[0]}
        u = out.get(js[0], {}).get(g) if len(js) == 1 else None
        if u is None and g not in seen and alone:  # nothing visible on this GPU (a container): its readings are the job's
            out.setdefault(js[0], {})[g] = [gpus[g][0], gpus[g][1] or 0]
        for jid in js:
            u = out.get(jid, {}).get(g)
            if u is not None and u[0] is None:
                if g in measured:  # idle in pmon's sample
                    u[0] = 0
                elif alone:  # no per-process SM % here, and nothing else loads this GPU: the GPU's is the job's
                    u[0] = gpus[g][0]
    return out


GPU_REPORT_EVERY = 5  # s between the GPU samples behind each job's GPU% (status, ls, dashboard)


def gpu_holders(db):
    """{GPU index: how many jobs hold it}: every running or paused job with a GPU, --no-adjust ones too."""
    holders = {}
    for (gpu,) in db.execute("SELECT gpu FROM jobs WHERE state IN ('running','paused') AND gpu IS NOT NULL"):
        for g in {x[0] for x in json.loads(gpu)}:
            holders[g] = holders.get(g, 0) + 1
    return holders


def gpu_alloc_pct(gpu, use):
    """A job's GPU utilization as a percent of what it claims: the utilization of its GPUs (each in % of the whole GPU)
    summed, over the shares it holds of them. 20% on a 0.25 share is 80; 150 on two whole GPUs is 75. Only GPUs whose
    utilization is known count; None if none is."""
    known = [(use[g][0], share) for g, share, _ in gpu if g in use and use[g][0] is not None and share > 0]
    return round(sum(p for p, _ in known) / sum(sh for _, sh in known), 1) if known else None


def report_gpus(db, st):
    """While GPU jobs run (on Apple Silicon: any job): every GPU_REPORT_EVERY s, each one's GPU% from the latest GPU
    sample (taken in the background, shared with adjust), into host.db meta `jobgpu`, which status() reads. A job with
    a GPU claim: gpu_alloc_pct, in % of its share; one without (Apple): its processes' utilization, in % of the GPU."""
    apple = apple_host()
    rows = db.execute("SELECT id, pid, gpu FROM jobs WHERE state='running' AND pid IS NOT NULL" + ("" if apple else " AND gpu IS NOT NULL")).fetchall()
    if not rows:
        if st.pop("gpu_reported", None):
            meta(db, "jobgpu", "{}")
        return
    now = time.time()
    if now - st.get("gpu_rep_at", 0) >= GPU_REPORT_EVERY:
        st["gpu_rep_at"] = now
        sample_gpus_bg(st)
    sample = st.get("gpu")
    if not sample or sample[0] <= st.get("gpu_reported", 0):
        return
    st["gpu_reported"] = sample[0]
    claims = {r["id"]: (r["pid"], json.loads(r["gpu"])) for r in rows if r["gpu"]}
    use = job_gpu_usage(claims, sample[1], sample[2], gpu_holders(db))
    out = {jid: gpu_alloc_pct(gpu, use.get(jid, {})) for jid, (_, gpu) in claims.items()}
    by_sid = {}
    for _, sid, _, _, pct in sample[2]:
        if pct is not None:
            by_sid[str(sid)] = by_sid.get(str(sid), 0.0) + pct
    for r in rows:
        if not r["gpu"]:  # Apple, no claim: what its processes use, of the whole GPU (None until per-process readings exist)
            out[r["id"]] = round(by_sid.get(str(r["pid"]), 0.0), 1) if sample[2] else None
    meta(db, "jobgpu", json.dumps(dict(at=sample[0], jobs=out)))


def sample_gpus_bg(st):
    """Take a GPU sample in a thread (pmon blocks for a second); adjust() uses the latest one."""
    if st.get("gpu_busy"):
        return
    st["gpu_busy"] = True

    def go():
        try:
            st["gpu"] = (time.time(),) + gpu_procs()
        except Exception:
            traceback.print_exc()
        finally:
            st["gpu_busy"] = False
    threading.Thread(target=go, daemon=True).start()


def fitted(peak, step, floor):
    return max(floor, ceil_step(peak, step))


def adjust(db, cfg, st, ticks=None):
    """Fit running jobs' claims to what they use. Every ADJUST_EVERY s each job's CPU (cores busy), RSS and, per GPU,
    utilization and VRAM are sampled; after ADJUST_WINDOW s each claim larger than peak / (1 - slack) is cut to that:
    cores (re-pinned, keeping the cores the job used most), RAM and VRAM (in MEM_STEP MB) and GPU share (in GPU_STEP).
    Then the peaks restart, ADJUST_SETTLE s later. RAM and VRAM claims also grow back as soon as use passes them, up
    to what was submitted; cores and GPU share only shrink. A job submitted with --no-adjust is left alone."""
    now = time.time()
    if now - st.get("at", 0) < ADJUST_EVERY:
        return
    st["at"] = now
    win = st.setdefault("jobs", {})
    rows = {r["id"]: r for r in db.execute("SELECT id, pid, cores, cpus, mem_mb, mem_claim, gpus, vram_mb, gpu, paused_s "
                                            "FROM jobs WHERE state='running' AND pid IS NOT NULL AND adjust=1")}
    for jid in [k for k in win if k not in rows]:
        del win[jid]
    if not rows:
        return
    if any(r["gpu"] for r in rows.values()):
        sample_gpus_bg(st)
    use = session_usage({r["pid"] for r in rows.values()}, swap=True)
    gsample = st.get("gpu")
    fresh = gsample and gsample[0] > st.get("gpu_used", 0) and now - gsample[0] < 30
    if fresh:
        st["gpu_used"] = gsample[0]
        claims = {jid: (r["pid"], json.loads(r["gpu"])) for jid, r in rows.items() if r["gpu"]}
        gpu_use = job_gpu_usage(claims, gsample[1], gsample[2], gpu_holders(db))  # every holder counts, --no-adjust and paused too
    else:
        gpu_use = {}
    try:
        k = slack(cfg)
    except (TypeError, ValueError):  # a hand-edited config.json: keep fitting with the default
        k = SLACK
    inv = gpu_inventory(cfg) if any(r["gpu"] for r in rows.values()) else {}
    for jid, r in rows.items():
        rss, cpu_s, swapped = use.get(str(r["pid"]), [0, 0.0, 0])
        rss += swapped  # what the job holds: with zram, swapped pages still take RAM, and they come back when touched
        w = win.get(jid)
        if not w or w["key"] != (r["pid"], r["paused_s"]):  # new, restarted or resumed since: a fresh window
            win[jid] = dict(key=(r["pid"], r["paused_s"]), start=now, skip=0, prev=(now, cpu_s), cpu=0.0, rss=0, gpu={}, vram={},
                            n=0, ticks=None)
            continue
        (t0, c0), w["prev"] = w["prev"], (now, cpu_s)
        rate = max(0.0, (cpu_s - c0) / (now - t0)) if 0.5 <= now - t0 <= 300 else None  # cores busy since the last sample
        gpu = json.loads(r["gpu"]) if r["gpu"] else []
        g_use = gpu_use.get(jid, {})
        grow = {}  # memory claims follow use upwards at once, up to what was submitted
        if r["mem_claim"] and rss > r["mem_claim"]:
            want = min(r["mem_mb"], fitted(rss / (1 - k), MEM_STEP, MEM_STEP))
            if want > r["mem_claim"]:
                grow["mem_claim"] = want
        new = []
        for g, share, vram in gpu:
            used = g_use.get(g, [None, 0])[1]
            if used > vram:
                vram = max(vram, min(gpu_vram(r["gpus"], r["vram_mb"], inv.get(g, vram)), fitted(used / (1 - k), MEM_STEP, MEM_STEP)))
            new.append([g, share, vram])
        if new != gpu:
            grow["gpu"] = json.dumps(new)
        if grow:
            set_claims(db, jid, r, "grow", grow, dict(rss_mb=rss, vram_mb={g: u[1] for g, u in g_use.items()}))
            w["rss"] = max(w["rss"], rss)
            for g, (_, mb) in g_use.items():
                w["vram"][g] = max(w["vram"].get(g, 0), mb)
            continue  # the row changed under this window: read it afresh next time
        if now < w["skip"]:
            continue
        if w["ticks"] is None:  # per-core counters at the window's start: which of its cores the job used
            w["ticks"] = ticks = ticks if ticks is not None else per_core_ticks()
        if rate is not None:
            w["cpu"] = max(w["cpu"], rate)
        w["rss"] = max(w["rss"], rss)
        for g, (pct, mb) in g_use.items():
            if pct is not None:
                w["gpu"][g] = max(w["gpu"].get(g, 0), pct)
            w["vram"][g] = max(w["vram"].get(g, 0), mb)
        w["n"] += 1
        if now - w["start"] < ADJUST_WINDOW:
            continue
        if w["n"] >= ADJUST_MIN_SAMPLES:
            upd = {}
            mine = parse_cores(r["cores"]) if r["cores"] else []
            want = max(1, math.ceil(w["cpu"] / (1 - k) - 1e-9))
            if want < len(mine):
                ticks = ticks if ticks is not None else per_core_ticks()
                d = lambda c, i: ticks.get(c, [0, 0])[i] - w["ticks"].get(c, [0, 0])[i]
                keep = shrink_cores(mine, want, cpu_topology(cfg), {c: d(c, 0) - d(c, 1) for c in mine}, pair=smt_pair(cfg))
                upd["cores"] = ",".join(map(str, keep))
            if r["mem_claim"]:
                want = fitted(w["rss"] / (1 - k), MEM_STEP, MEM_STEP)
                if want < r["mem_claim"]:
                    upd["mem_claim"] = want
            new = []
            for g, share, vram in gpu:
                if w["vram"].get(g, 0) >= GPU_SEEN_MB or w["gpu"].get(g, 0) > 0:  # only once the job is seen using its GPU
                    if g in w["gpu"]:
                        share = min(share, round(fitted(w["gpu"][g] / 100 / (1 - k), GPU_STEP, GPU_STEP), 4))
                    vram = min(vram, fitted(w["vram"].get(g, 0) / (1 - k), MEM_STEP, MEM_STEP))
                new.append([g, share, vram])
            if new != gpu:
                upd["gpu"] = json.dumps(new)
            if upd and set_claims(db, jid, r, "fit", upd, dict(cpu=round(w["cpu"], 2), rss_mb=w["rss"], gpu_pct=w["gpu"], vram_mb=w["vram"])):
                w["skip"] = now + ADJUST_SETTLE
        w.update(start=max(now, w["skip"]), cpu=0.0, rss=0, gpu={}, vram={}, n=0, ticks=None)


def set_claims(db, jid, r, why, upd, peak):
    """Change a running job's claims (cores, mem_claim, gpu) if nothing else changed them first, log an `adjust`
    event (before, after, the peaks it was fitted to) and re-pin the job to its new cores."""
    before = {k: r[k] for k in upd}
    with tx(db):
        n = db.execute("UPDATE jobs SET %s WHERE id=? AND state='running' AND pid=? AND cores IS ? AND mem_claim IS ? AND gpu IS ?"
                       % ",".join(k + "=?" for k in upd), list(upd.values()) + [jid, r["pid"], r["cores"], r["mem_claim"], r["gpu"]]).rowcount
        ev = emit(db, jid, "adjust", dict(why=why, before=before, after=upd, peak=peak)) if n else None
    if ev:
        fire(ev)
    if n and "cores" in upd:
        repin(r["pid"], upd["cores"])
    return bool(n)


CLAIM_KEYS = ("cpus", "mem_mb", "gpus", "vram_mb")


def fmt_mb(mb):
    """1536 -> '1.5G', 800 -> '800M': the inverse of size() for claims (whole G when exact)."""
    if mb >= 1024:
        g = mb / 1024
        return ("%dG" if g == int(g) else "%.1fG") % g
    return "%dM" % mb


def user_claims(db, cfg, jid, want):
    """`tshed claim`: set a job's claims by hand; want holds any of CLAIM_KEYS. A waiting job's claims change for when
    it starts. A running or paused job's held claims change at once if the host has them free (cores are added or
    dropped and the job re-pinned; RAM is also its RSS limit); it keeps the GPUs it holds, only their share and VRAM
    change. Auto-fit is turned off for the job, so what was set stays. Returns the job's state; Fail says what is short."""
    with tx(db):
        r = db.execute("SELECT * FROM jobs WHERE id=?", (jid,)).fetchone()
        if not r:
            raise Fail("%s is not on this host" % jid)
        if r["state"] in TERMINAL + ("moved",):
            raise Fail("%s is %s: only waiting, running or paused jobs can change claims" % (jid, r["state"]))
        upd = {k: want[k] for k in CLAIM_KEYS if k in want}
        upd["adjust"] = 0
        if r["state"] in ("running", "paused"):
            if "cpus" in want and r["cores"]:  # paused: no cores held, it resumes with cpus cores
                mine, n = parse_cores(r["cores"]), max(1, int(want["cpus"]))
                if n > len(mine):
                    free = [c for c in host_cores(cfg) if c not in used_cores(db)]
                    if n - len(mine) > len(free):
                        raise Fail("%d more cores wanted, %d free" % (n - len(mine), len(free)))
                    mine += pick_cores(n - len(mine), free, cpu_topology(cfg), fast=bool(r["gpus"]), pack=not r["gpus"], pair=smt_pair(cfg))
                upd["cores"] = ",".join(map(str, sorted(mine[:n])))
            if "mem_mb" in want:
                ram, mb = host_mem_mb(cfg), int(want["mem_mb"])
                if ram and mb:
                    left = ram - (mem_claimed(db) - (r["mem_claim"] or 0))
                    if mb > left:
                        raise Fail("%s RAM wanted, %s free" % (fmt_mb(mb), fmt_mb(max(0, left))))
                upd["mem_claim"] = min(mb, ram) if ram and mb else None
            if "gpus" in want or "vram_mb" in want:
                held = json.loads(r["gpu"]) if r["gpu"] else []
                g, vram_mb = float(want.get("gpus", r["gpus"])), int(want.get("vram_mb", r["vram_mb"]))
                if len(held) != (0 if not g else 1 if g < 1 else int(round(g))):
                    raise Fail("a started job keeps its %d GPU%s: only its share (below 1) and VRAM can change"
                               % (len(held), "s" * (len(held) != 1)))
                if held:
                    inv, new = gpu_inventory(cfg), []
                    free = gpu_free(db, inv)
                    for i, share, vram in held:
                        total = inv.get(i, vram)
                        s2, v2 = min(g, 1.0), gpu_vram(g, vram_mb, total)
                        fs, fv = (free[i][0] + share, free[i][1] + vram) if i in free else (s2, v2)
                        if s2 > fs + EPS or v2 > fv:
                            raise Fail("GPU %d: %.2f of it and %s VRAM free" % (i, fs, fmt_mb(fv)))
                        new.append([i, s2, v2])
                    upd["gpu"] = json.dumps(new)
        before = {k: r[k] for k in upd}
        db.execute("UPDATE jobs SET %s WHERE id=?" % ",".join(k + "=?" for k in upd), list(upd.values()) + [jid])
        ev = emit(db, jid, "adjust", dict(why="user", before=before, after=upd, peak={}))
        state = r["state"]
    fire(ev)
    if "cores" in upd and r["pid"]:
        repin(r["pid"], upd["cores"])
    return state


def phone_home(db, cfg, st):
    """Push not-yet-acknowledged events to the server; back off while it is unreachable."""
    home = cfg.get("home")
    if not home or st.get("busy") or time.time() < st.get("next", 0):
        return
    cursor = int(meta(db, "home_cursor") or 0)
    if not db.execute("SELECT 1 FROM events WHERE id>? LIMIT 1", (cursor,)).fetchone():
        return
    st["busy"] = True

    def go():
        tdb = hdb()
        try:
            req = dict(host=cfg.get("name"), epoch=meta(tdb, "epoch"), events=events_after(tdb, cursor))
            argv = ["bash", "-c", home["cmd"]] if home["dest"] == "local" else SSH + [home["dest"], home["cmd"]]
            r = subprocess.run(argv, input=json.dumps(req), capture_output=True, text=True, timeout=90)
            if r.returncode:
                raise RuntimeError((r.stderr.strip().splitlines() or ["exit %d" % r.returncode])[-1])
            meta(tdb, "home_cursor", int(json.loads(r.stdout)["ack"]))
            st.update(fails=0, next=0)
        except Exception as e:
            st["fails"] = st.get("fails", 0) + 1
            st["next"] = time.time() + min(600, 10 * 2 ** st["fails"])
            print("phone home failed (%s), retry in %ds" % (e, st["next"] - time.time()), flush=True)
        finally:
            tdb.close()
            st["busy"] = False

    threading.Thread(target=go, daemon=True).start()


def keep_stalls_off(db):
    """Refresh the checkpoint file of jobs with stall_off, including those whose watchdog still runs an older
    tshed and cannot reload its stall settings. A bare mtime bump keeps the watchdog's beat fresh without
    changing the checkpoint text, so `tshed stall ID --on` starts the clock from that moment."""
    for (jid,) in db.execute("SELECT id FROM jobs WHERE state='running' AND stall_off=1"):
        path = P("run", jid + ".progress")
        with contextlib.suppress(OSError):
            with open(path, "ab"):
                pass
            os.utime(path, None)


def relayout(db, cfg):
    """Re-place every running job's cores under the host's current placement (its `"smt"` mode changed): each job in
    scheduling order (forced, prio, start) keeps its CPU count and picks again from what the jobs before it left,
    then is re-pinned. A job that would get fewer CPUs than it holds (forced onto busy cores) keeps its own. Paused
    jobs hold no cores; they get the new placement when they resume. Returns {job: new cores} of the jobs moved."""
    cores, topo, inv, pair = host_cores(cfg), cpu_topology(cfg), gpu_inventory(cfg), smt_pair(cfg)
    if not topo:
        return {}
    free, moved = list(cores), {}
    for r in db.execute("SELECT * FROM jobs WHERE state='running' AND cores IS NOT NULL AND pid IS NOT NULL "
                        "ORDER BY force DESC, prio DESC, started, id").fetchall():
        mine = parse_cores(r["cores"])
        gpu = json.loads(r["gpu"]) if r["gpu"] else None
        local = set.union(*[gpu_local_cpus(g) or set(cores) for g, _, _ in gpu]) if gpu else None
        new = pick_cores(len(mine), free, topo, fast=bool(r["gpus"]) or not inv, pack=not r["gpus"], local=local, pair=pair)
        if len(new) < len(mine):
            new = mine
        free = [c for c in free if c not in new]
        if sorted(new) != sorted(mine) and set_claims(db, r["id"], r, "smt " + ("pair" if pair else "spread"),
                                                     dict(cores=",".join(map(str, sorted(new)))), {}):
            moved[r["id"]] = cpu_list(new)
    return moved


def apply_smt(db, cfg, ast=None):
    """Re-place running jobs when the host's placement mode differs from the one last applied (kept in host.db, so a
    switch made while the agent was down or being upgraded still lands; never recorded = spread, how jobs were placed
    before the mode existed). Returns {job: new cores}."""
    mode = "pair" if smt_pair(cfg) else "spread"
    if (meta(db, "smt") or "spread") == mode:
        return {}
    moved = relayout(db, cfg)
    for jid, new in moved.items():
        (ast or {}).get("jobs", {}).pop(jid, None)  # auto-fit starts a fresh window on the new cores
        print("smt %s: %s re-pinned to %s" % (mode, jid, new), flush=True)
    meta(db, "smt", mode)
    return moved


def agent():
    lock = try_lock(P("agent.lock"))
    if not lock:
        return  # already running
    lock.truncate(0)
    lock.write(str(os.getpid()))
    lock.flush()
    db, kids, st, ast = hdb(), [], {}, {}
    print("agent %s started pid=%d %s" % (VERSION, os.getpid(), time.strftime("%F %T")), flush=True)
    while True:
        try:
            cfg = load_cfg()
            reconcile(db)
            apply_smt(db, cfg, ast)
            schedule(db, cfg, kids)
            adjust(db, cfg, ast)
            report_gpus(db, ast)
            keep_stalls_off(db)
            phone_home(db, cfg, st)
            check_disk(db)
        except Exception:
            traceback.print_exc()
        kids[:] = [k for k in kids if k.poll() is None]  # reap finished watchdogs
        time.sleep(1)


# ───────────────────────────────────────────────────────────────── host: rpc endpoint + setup


def per_core_ticks():
    """Cumulative [total, idle] CPU ticks per core id, or {} where the OS has no per-core stats.
    Linux: /proc/stat cpuN lines; macOS: host_processor_info via ctypes (mach/machine.h: IDLE=2)."""
    try:
        with open("/proc/stat") as f:
            out = {}
            for line in f:
                p = line.split()
                if p[0].startswith("cpu") and p[0][3:].isdigit():
                    v = [int(x) for x in p[1:]]
                    # guest/guest_nice are already inside user/nice; iowait is idle, not busy
                    out[int(p[0][3:])] = [sum(v[:8]), v[3] + (v[4] if len(v) > 4 else 0)]
            return out
    except OSError:
        pass
    if sys.platform != "darwin":
        return {}
    import ctypes, ctypes.util
    lib = ctypes.CDLL(ctypes.util.find_library("System") or "/usr/lib/libSystem.B.dylib")
    lib.mach_host_self.restype = ctypes.c_uint
    lib.host_processor_info.argtypes = [ctypes.c_uint, ctypes.c_int, ctypes.POINTER(ctypes.c_uint),
                                        ctypes.POINTER(ctypes.POINTER(ctypes.c_uint)), ctypes.POINTER(ctypes.c_uint)]
    lib.host_processor_info.restype = ctypes.c_int
    lib.vm_deallocate.argtypes = [ctypes.c_uint, ctypes.c_void_p, ctypes.c_size_t]
    ncpu, arr, n = ctypes.c_uint(), ctypes.POINTER(ctypes.c_uint)(), ctypes.c_uint()
    if lib.host_processor_info(lib.mach_host_self(), 2, ctypes.byref(ncpu), ctypes.byref(arr), ctypes.byref(n)):
        return {}
    try:
        out = {}
        for i in range(ncpu.value):
            t = [arr[i * 4 + j] for j in range(4)]  # user, system, idle, nice
            out[i] = [sum(t), t[2]]
        return out
    finally:
        with contextlib.suppress(Exception):
            task = ctypes.c_uint.in_dll(lib, "mach_task_self_")
            lib.vm_deallocate(task, ctypes.cast(arr, ctypes.c_void_p), n.value * ctypes.sizeof(ctypes.c_uint))


def cpu_util(db, cores):
    """Measured busy % of tshed's own cores, from per-core tick deltas since the previous status()
    call. The snapshot lives in host.db meta because every rpc is a fresh process. None until two
    samples exist, or where the OS exposes no per-core counters."""
    ticks = per_core_ticks()
    ids = [c for c in cores if c in ticks]
    if not ids:
        return None
    cur = {str(c): ticks[c] for c in ids}
    now = time.time()
    try:
        prev = json.loads(meta(db, "cpu") or "null")
    except ValueError:
        prev = None
    pct = None
    if prev and prev.get("cores") == sorted(cur):
        try:
            span = now - prev["ts"]
            total = sum(cur[c][0] - prev["ticks"][c][0] for c in cur)
            idle = sum(cur[c][1] - prev["ticks"][c][1] for c in cur)
            if total > 0 and 0.5 <= span <= 300:
                pct = round(max(0.0, 100 * (1 - idle / total)), 1)  # >100% is possible only with bad counters
            elif total == 0 or 0 <= span < 0.5:
                return prev.get("pct")  # not enough elapsed: keep the old baseline and reading
            # counters went backwards (reboot) or the baseline is stale: fall through to a fresh one
        except (KeyError, TypeError, ValueError):
            pass
    meta(db, "cpu", json.dumps(dict(ts=now, cores=sorted(cur), ticks=cur, pct=pct)))
    return pct


def cpu_freq_ghz(cores):
    """Mean current clock (GHz) of the given cores; None where the OS does not report a clock."""
    try:  # linux: sysfs cpufreq, kHz per core
        return sum(int(open("/sys/devices/system/cpu/cpu%d/cpufreq/scaling_cur_freq" % c).read())
                   for c in cores) / len(cores) / 1e6
    except (OSError, ValueError):
        pass
    try:  # linux: /proc/cpuinfo, MHz per processor (no sysfs cpufreq on some boards)
        freqs, cur = {}, None
        with open("/proc/cpuinfo") as f:
            for line in f:
                k, _, v = line.partition(":")
                k = k.strip().lower()
                if k == "processor":
                    with contextlib.suppress(ValueError):
                        cur = int(v)
                elif cur is not None and k in ("cpu mhz", "mhz"):
                    freqs[cur] = float(v.split()[0])
        vals = [freqs[c] for c in cores if c in freqs]
        if vals:
            return sum(vals) / len(vals) / 1e3
    except (OSError, ValueError):
        pass
    if sys.platform == "darwin":
        with contextlib.suppress(OSError, ValueError, subprocess.SubprocessError):  # intel macs
            return int(subprocess.run(["sysctl", "-n", "hw.cpufrequency"], capture_output=True, text=True,
                                      timeout=5).stdout) / 1e9
        with contextlib.suppress(OSError, subprocess.SubprocessError):  # apple silicon hides the live clock
            return parse_dvfs(subprocess.run(["ioreg", "-rn", "pmgr", "-d1"], capture_output=True, text=True,
                                             timeout=10).stdout)
    return None


def parse_dvfs(out):
    """Top clock in GHz of the fastest CPU cluster, from Apple Silicon's `ioreg -rn pmgr` frequency tables
    (voltage-states1-sram: efficiency cores, voltage-states5-sram: performance cores; little-endian
    (frequency, voltage) u32 pairs, Hz on M1 and kHz on later chips). None when there is no table."""
    top = 0
    for hexs in re.findall(r'"voltage-states[15]-sram" = <([0-9a-f]+)>', out):
        raw = bytes.fromhex(hexs[:len(hexs) // 16 * 16])
        for i in range(0, len(raw), 8):
            f = int.from_bytes(raw[i:i + 4], "little")
            top = max(top, f * 1000 if f < 100_000_000 else f)
    return top / 1e9 if top else None


def parse_vm_stat(out):
    """Available MB from macOS `vm_stat`: free, speculative and inactive pages (what can be handed out without
    swapping or compressing), the counterpart of Linux MemAvailable. None when the output is not vm_stat's."""
    size = re.search(r"page size of (\d+) bytes", out)
    pages = {k: int(v) for k, v in re.findall(r"^Pages (free|speculative|inactive):\s+(\d+)", out, re.M)}
    return sum(pages.values()) * int(size.group(1)) >> 20 if size and "free" in pages else None


def vm_stat():
    if sys.platform != "darwin":
        return ""
    try:
        return subprocess.run(["vm_stat"], capture_output=True, text=True, timeout=5).stdout
    except (OSError, subprocess.SubprocessError):
        return ""


RAPL = "/sys/class/powercap"


def rapl_domains():
    """Top-level RAPL domains: CPU packages, plus 'psys' (the whole platform) on some Intel machines. Not the
    subdomains (core, uncore, dram: inside a package) nor intel-rapl-mmio (a second view of the same package)."""
    with contextlib.suppress(OSError):
        return [n for n in sorted(os.listdir(RAPL)) if n.startswith("intel-rapl:") and n.count(":") == 1]
    return []


def rapl_readable():
    """None without RAPL, else whether this user can read it (root-only since Linux 5.10: see README, Power)."""
    doms = rapl_domains()
    return os.access(os.path.join(RAPL, doms[0], "energy_uj"), os.R_OK) if doms else None


def rapl_w(db):
    """(watts, 'cpu' | 'system') from RAPL energy counters, a delta between polls (last reading in host.db meta);
    psys alone when present, since it already contains the packages. (None, None) if absent or unreadable."""
    uj, psys = {}, None
    for n in rapl_domains():
        with contextlib.suppress(OSError, ValueError):
            with open(os.path.join(RAPL, n, "energy_uj")) as f:
                uj[n] = int(f.read())
            with contextlib.suppress(OSError), open(os.path.join(RAPL, n, "name")) as f:
                psys = n if f.read().strip() == "psys" else psys
    if not uj:
        return None, None
    try:
        prev = json.loads(meta(db, "power") or "null")
    except ValueError:
        prev = None
    now = time.time()
    meta(db, "power", json.dumps(dict(ts=now, uj=uj)))
    span = now - prev["ts"] if prev else 0
    if not prev or not 0.2 <= span <= 300:
        return None, None
    watts = {}
    for n, e in uj.items():
        d = e - prev["uj"].get(n, e)
        if d < 0:  # counters wrap at max_energy_range_uj
            with contextlib.suppress(OSError, ValueError), open(os.path.join(RAPL, n, "max_energy_range_uj")) as f:
                d += int(f.read())
        if d > 0:
            watts[n] = d / span / 1e6
    if psys in watts:
        return watts[psys], "system"
    return (sum(watts.values()), "cpu") if watts else (None, None)


def system_w():
    """Whole-machine draw where the OS reports one without root: battery discharge rate, or macOS ioreg."""
    try:  # battery discharge rate
        for bat in sorted(os.listdir("/sys/class/power_supply")):
            if bat.startswith("BAT"):
                with open("/sys/class/power_supply/%s/power_now" % bat) as f:
                    uw = int(f.read())
                if uw > 0:
                    return uw / 1e6
    except (OSError, ValueError):
        pass
    out = ioreg_battery()  # macOS, no root: battery draw, else the charger's wattage
    b = parse_battery(out)
    if b and b["watts"]:  # discharging: battery current is real consumption
        return b["watts"]
    w = re.search(r'"Watts"=(\d+)', out)  # plugged in: charger wattage, an upper bound not a reading
    return int(w.group(1)) if w else None


def ioreg_battery():
    """macOS's AppleSmartBattery registry entry as text; '' on other systems and on Macs without a battery."""
    if sys.platform != "darwin":
        return ""
    try:
        return subprocess.run(["ioreg", "-rc", "AppleSmartBattery"], capture_output=True, text=True, timeout=10).stdout
    except (OSError, subprocess.SubprocessError):
        return ""


def parse_battery(out):
    """ioreg AppleSmartBattery text -> dict(pct, on_battery, eta_min, watts), None without a battery (desktops).
    eta_min is macOS's own minutes-until-empty, None on mains and while it is still estimating (65535);
    watts is the discharge rate, None unless discharging."""
    f = dict(re.findall(r'^\s*"(\w+)" = (-?\d+|Yes|No)\s*$', out, re.M))
    try:
        if f.get("BatteryInstalled") == "No" or int(f["MaxCapacity"]) <= 0:
            return None
        pct = min(100, round(100 * int(f["CurrentCapacity"]) / int(f["MaxCapacity"])))  # intel macs report mAh, not %
        on_battery = f["ExternalConnected"] == "No"
        eta = int(f.get("TimeRemaining", f.get("AvgTimeToEmpty", 65535)))
        ma, mv = int(f.get("Amperage", 0)), int(f.get("AppleRawBatteryVoltage", f.get("Voltage", 0)))  # mA < 0: discharging
    except (KeyError, ValueError):
        return None
    if ma >= 1 << 63:  # some Macs print the signed current as unsigned 64-bit
        ma -= 1 << 64
    return dict(pct=pct, on_battery=on_battery, eta_min=eta if on_battery and 0 < eta < 65535 else None,
                watts=-ma * mv / 1e6 if on_battery and ma < 0 and mv else None)


def power_parts(db, gpus):
    """Host power draw by source, best effort: {'system': W} where one reading covers the whole machine (RAPL psys,
    battery, macOS), else {'cpu': RAPL packages, 'gpu': NVIDIA board power}, either missing when unreadable."""
    w, kind = rapl_w(db)
    parts = {kind: w} if w else {}
    if not parts:
        w = system_w()
        if w:
            parts["system"] = w
    gw = [g["power"] for g in gpus if g.get("power") is not None]
    if gw and "system" not in parts:
        parts["gpu"] = sum(gw)
    return parts


def disk_free():
    """Free GB on the watched paths (~ and /tmp); a path that cannot be stat'ed is left out."""
    out = {}
    for p in ("~", "/tmp"):
        try:
            out[p] = round(shutil.disk_usage(os.path.expanduser(p)).free / 2 ** 30, 1)
        except OSError:
            pass
    return out


def parse_gpu(line):
    """One nvidia-smi csv line (index, name, util %, mem used MiB, mem total MiB, power W) -> dict; a field the GPU
    does not report ('[N/A]') is None rather than dropping every GPU on the host."""
    f = [x.strip() for x in line.split(",")]
    if len(f) < 6 or not f[0].isdigit():
        return None
    num = lambda x: int(x) if x.isdigit() else None
    try:
        watts = float(f[-1])
    except ValueError:
        watts = None
    return dict(index=num(f[0]), name=",".join(f[1:-4]), util=num(f[-4]), mem_used=num(f[-3]), mem_total=num(f[-2]), power=watts)


def status(db, cfg):
    cores = host_cores(cfg)
    pct = cpu_util(db, cores)
    job_live, mem_used_mb, mem_reserved_mb = job_usage(db)
    try:  # each GPU job's GPU% (report_gpus): [CPU%, RSS MB, GPU% or None]
        rep = json.loads(meta(db, "jobgpu") or "{}")
    except ValueError:
        rep = {}
    fresh = time.time() - rep.get("at", 0) < 60
    for jid, v in job_live.items():
        v.append((rep.get("jobs") or {}).get(jid) if fresh else None)
    ghz = cpu_freq_ghz(cores)
    mem_total = mem_avail = None
    try:
        mem_total = os.sysconf("SC_PHYS_PAGES") * os.sysconf("SC_PAGE_SIZE") >> 20
        with open("/proc/meminfo") as f:
            for line in f:
                if line.startswith("MemAvailable"):
                    mem_avail = int(line.split()[1]) >> 10
    except (OSError, ValueError):
        pass
    if mem_avail is None:
        mem_avail = parse_vm_stat(vm_stat())
    gpus = []
    if shutil.which("nvidia-smi"):
        try:
            r = subprocess.run(["nvidia-smi", "--query-gpu=index,name,utilization.gpu,memory.used,memory.total,power.draw",
                                "--format=csv,noheader,nounits"], capture_output=True, text=True, timeout=5)
            if r.returncode == 0:
                gpus = [g for g in (parse_gpu(l) for l in r.stdout.splitlines() if l.strip()) if g]
        except (OSError, subprocess.SubprocessError):
            pass
    if not gpus and (ag := apple_gpu()):
        gpus = [ag]
    power = {k: round(v, 1) for k, v in power_parts(db, gpus).items()}
    battery = parse_battery(ioreg_battery())
    if battery:
        battery = dict(pct=battery["pct"], on_battery=battery["on_battery"], eta_min=battery["eta_min"])
    warn = []
    if pct is not None and pct > 100:  # impossible with sound counters: jobs are pinned to their cores
        warn.append("CPU% >100%: limit breach")
    if mem_reserved_mb is not None and mem_used_mb > mem_reserved_mb:  # watchdog should have killed it
        warn.append("RAM over reserved")
    dfree = disk_free()
    claims = gpu_claims(db)
    for g in gpus:  # what jobs claim of each GPU, next to what it reports
        c = claims.get(g["index"], [0.0, 0])
        g.update(claimed=round(c[0], 4), vram_claimed=c[1])
    queued = db.execute("SELECT coalesce(sum(cpus),0), coalesce(sum(mem_mb),0), coalesce(sum(gpus),0) FROM jobs WHERE state='queued' AND cancel=0").fetchone()
    # in the order schedule() takes them, so the server can replay the per-GPU fit (a sum of shares is not a placement)
    queued_gpu = [[r[0], r[1]] for r in db.execute("SELECT gpus, vram_mb FROM jobs WHERE state='queued' AND gpus>0 AND cancel=0 "
                                                     "ORDER BY force DESC, prio DESC, created, id")]
    return dict(now=time.time(), version=VERSION, ncpu=os.cpu_count(), cores=len(cores), free=len(set(cores) - used_cores(db)),
                load=os.getloadavg()[0], cpu_pct=pct, cpu_ghz=round(ghz, 2) if ghz is not None else None,
                mem_total_mb=mem_total, mem_avail_mb=mem_avail,
                mem_used_mb=mem_used_mb, mem_reserved_mb=mem_reserved_mb, jobs=job_live,
                power_w=round(sum(power.values()), 1) if power else None, power_parts=power, battery=battery, warnings=warn,
                disk_free_gb=round(shutil.disk_usage(HOME).free / 2 ** 30, 1), disk_free=dfree, gpus=gpus, agent=agent_alive(),
                counts={r[0]: r[1] for r in db.execute("SELECT state, count(*) FROM jobs GROUP BY state")},
                queued_cpus=queued[0], queued_mem_mb=queued[1], queued_gpus=queued[2], queued_gpu=queued_gpu,
                mem_cap_mb=host_mem_mb(cfg), mem_claimed_mb=mem_claimed(db), topology=topology_summary(cfg),
                gpu_claimable=sorted(gpu_inventory(cfg)))


def topology_summary(cfg):
    """{'l3': ['0-2,12-14', …], 'smt': True, 'pair': False}: the host's L3 groups (CPUs jobs may use), whether cores have
    siblings, and whether jobs get both threads of a core first (config `"smt": "pair"`)."""
    topo = cpu_topology(cfg)
    if not topo:
        return None
    groups = {}
    for c, (core, l3, _) in topo.items():
        groups.setdefault(l3, []).append(c)
    return dict(l3=[cpu_list(g) for _, g in sorted(groups.items())], smt=len({v[0] for v in topo.values()}) < len(topo),
                pair=smt_pair(cfg))


_disk_warned = [0.0]  # last alert time in memory too: on a full disk the meta row cannot be written


def check_disk(db):
    """Emit `critical_disk` while free space on ~ or /tmp is under DISK_MIN_GB, re-warned at most
    hourly; host-level event (no job) rides the normal event log to the server. If the disk is too
    full to log it, the host hook still fires (eid None) and the server sees the red Disk cell."""
    low = {p: g for p, g in disk_free().items() if g < DISK_MIN_GB}
    if not low:
        _disk_warned[0] = 0.0
        if meta(db, "disk_warn") is not None:  # recovered: the next drop alerts immediately
            db.execute("DELETE FROM meta WHERE k='disk_warn'")
        return
    now = time.time()
    if now - max(float(meta(db, "disk_warn") or 0), _disk_warned[0]) < DISK_REWARN_S:
        return
    _disk_warned[0] = now
    data = dict(low, min_gb=DISK_MIN_GB)
    try:
        with tx(db):
            meta(db, "disk_warn", now)
            ev = log_event(db, None, "critical_disk", data)
    except sqlite3.OperationalError:  # SQLITE_FULL: nothing reaches the event log, the hook must still run
        ev = dict(host=load_cfg().get("name"), eid=None, ts=now, job=None, kind="critical_disk", data=data)
    fire(ev)


def state_of(db, jid):
    r = db.execute("SELECT state FROM jobs WHERE id=?", (jid,)).fetchone()
    return r and r[0]


def script_pos(pids):
    """{pid: (script path, byte offset)} for bash processes running a script file. bash reads a script through fd
    255 and, before running a command, seeks it back to just past that command: the offset says how far it got."""
    out = {}
    if os.path.isdir("/proc/self"):
        for pid in pids:
            with contextlib.suppress(OSError, ValueError, IndexError):
                path = os.readlink("/proc/%d/fd/255" % pid)
                with open("/proc/%d/fdinfo/255" % pid) as f:
                    out[pid] = (path, int(f.read().split("pos:")[1].split()[0]))
        return out
    if not pids or not shutil.which("lsof"):
        return out
    with contextlib.suppress(OSError, subprocess.SubprocessError):
        r = subprocess.run(["lsof", "-a", "-p", ",".join(map(str, pids)), "-d", "255", "-o", "-Fpon"],
                           capture_output=True, text=True, timeout=10).stdout
        pid = off = None
        for line in r.splitlines():
            k, v = line[:1], line[1:]
            if k == "p":
                pid, off = int(v), None
            elif k == "o":
                off = int(v[2:]) if v.startswith("0t") else int(v, 16)
            elif k == "n" and pid and off is not None:
                out[pid] = (v, off)
    return out


def script_line(path, off):
    """(line number, source text) of the command that ends just before byte off."""
    if off <= 0 or not os.path.isfile(path):
        return None, None
    try:
        with open(path, "rb") as f:
            head = f.read(min(off, 64 << 20))
    except OSError:
        return None, None
    if not head:
        return None, None
    n = head.count(b"\n") + (0 if head.endswith(b"\n") else 1)
    return n, head.rstrip(b"\n").rsplit(b"\n", 1)[-1].decode("utf-8", "replace").strip()


WHERE_RPC_TIMEOUT = 40  # s: the `where` rpc runs ps and a py-spy dump per python process, slower than other rpcs


def where_info(db, jid):
    """Where a running job is: its process tree, each bash script's position (fd 255 offset), the exact
    --trace-lines record per bash process, and a py-spy dump of python processes when py-spy is installed."""
    j = db.execute("SELECT * FROM jobs WHERE id=?", (jid,)).fetchone()
    if not j:
        raise Fail("no job %s on this host" % jid)
    out: dict = dict(id=jid, state=j["state"], trace_lines=bool(j["trace_lines"]), procs=[], pyspy={})
    if j["state"] != "running" or not j["pid"]:
        return out
    linux = os.path.isdir("/proc/self")
    cols = ["pid", "ppid", "pgid"] + (["sid"] if linux else []) + ["stat", "etime", "command"]
    try:
        ps = subprocess.run(["ps", "-axo", ",".join(c + "=" for c in cols)], capture_output=True, text=True, timeout=10).stdout
    except (OSError, subprocess.SubprocessError) as e:
        raise Fail("ps failed: %s" % e)
    procs: dict[int, dict] = {}
    for line in ps.splitlines():
        f = line.split(None, len(cols) - 1)
        if len(f) == len(cols):
            r = dict(zip(cols, f))
            procs[int(r["pid"])] = dict(r, pid=int(r["pid"]), ppid=int(r["ppid"]))
    root = j["pid"]
    kids: dict[int, list[int]] = {}
    for p in procs.values():
        kids.setdefault(p["ppid"], []).append(p["pid"])
    mine, todo = set(), [root]
    while todo:  # descendants, plus anything still in the job's session/process group (reparented)
        pid = todo.pop()
        if pid in procs and pid not in mine:
            mine.add(pid)
            todo += kids.get(pid, [])
    mine |= {p["pid"] for p in procs.values() if str(root) in (p["pgid"], p.get("sid"))}
    pos = script_pos(sorted(mine))
    order = []

    def walk(pid, depth):
        order.append((pid, depth))
        for k in sorted(kids.get(pid, [])):
            if k in mine:
                walk(k, depth + 1)
    for pid in sorted(p for p in mine if procs[p]["ppid"] not in mine):
        walk(pid, 0)
    for pid, depth in order:
        p = procs[pid]
        rec = dict(pid=pid, depth=depth, stat=p["stat"], etime=p["etime"], cmd=p["command"][:300])
        if pid in pos:
            rec["script"] = pos[pid][0]
            rec["line"], rec["text"] = script_line(*pos[pid])
        with contextlib.suppress(OSError):
            tp = P("run", jid + ".where", str(pid))
            with open(tp, errors="replace") as f:
                loc, _, rest = f.read().partition("\t")
            funcs, _, cmd = rest.partition("\t")
            fs = funcs.split()
            rec["trace"] = dict(at=loc.strip(), funcs=fs[:-1] if fs[-1:] == ["main"] else fs,  # main = the script body
                                cmd=" ".join(cmd.split()), age=time.time() - os.path.getmtime(tp))
        out["procs"].append(rec)
    spy = shutil.which("py-spy")
    pys = [r["pid"] for r in out["procs"] if re.search(r"(?i)python[\d.]*$", os.path.basename(r["cmd"].split()[0]))]
    for pid in pys[:4]:
        if not spy:
            break
        try:
            r = subprocess.run([spy, "dump", "--pid", str(pid)], capture_output=True, text=True, timeout=20)
            out["pyspy"][pid] = r.stdout.strip() if r.returncode == 0 else "py-spy: " + ((r.stderr.strip().splitlines() or ["exit %d" % r.returncode])[-1])
        except (OSError, subprocess.SubprocessError) as e:
            out["pyspy"][pid] = "py-spy: %s" % e
    if spy and len(pys) > 4:
        out["pyspy_skipped"] = len(pys) - 4
    out["pyspy_missing"] = bool(pys) and not spy
    return out


def git_run(*args, cwd=None, env=None):
    r = subprocess.run(["git", *args], cwd=cwd, env=env, capture_output=True, text=True, timeout=600)
    if r.returncode:
        raise Fail("git %s: %s" % (args[0], (r.stderr.strip().splitlines() or ["exit %d" % r.returncode])[-1]))
    return r.stdout.strip()


def ensure_bare(repo):
    """Create a bare repository at repo unless it exists; safe against a concurrent creator."""
    if not os.path.isdir(repo):
        os.makedirs(os.path.dirname(repo), exist_ok=True)
        tmp = "%s.tmp%d" % (repo, os.getpid())
        git_run("init", "-q", "--bare", tmp)
        with contextlib.suppress(OSError):  # someone else may have won
            os.rename(tmp, repo)
        shutil.rmtree(tmp, ignore_errors=True)
    return repo


def clean_work(jid):
    """Delete a job's work dir (checkout, pushed files, outputs) and its worktree record in the mirror.
    The snapshot commit stays in the mirror, so the code can always be checked out again."""
    work = P("work", jid)
    existed = os.path.exists(work)
    with contextlib.suppress(OSError):
        with open(os.path.join(work, ".git")) as f:  # "gitdir: <mirror>/worktrees/<name>"
            mirror = os.path.dirname(os.path.dirname(f.read().split(":", 1)[1].strip()))
        with contextlib.suppress(Fail):
            git_run("--git-dir", mirror, "worktree", "remove", "--force", work)
            git_run("--git-dir", mirror, "worktree", "prune")
    shutil.rmtree(work, ignore_errors=True)
    with contextlib.suppress(OSError):
        os.remove(work + ".checked-out")
    return "cleaned" if existed else "absent"


def stage_host(req):
    """Prepare a job's work dir (~/.tinyshed/work/ID). With key and no sha: make sure the bare mirror
    repos/KEY.git exists, so the server can push into it. With sha: check the snapshot out there as a
    detached worktree (idempotent). Then create the parent dirs that --push targets need."""
    jid, key, sha = req["id"], req.get("key"), req.get("sha")
    work = P("work", jid)
    out = dict(work=work)
    if key:
        repo = out["repo"] = ensure_bare(P("repos", key + ".git"))
        if sha:
            ok = work + ".checked-out"  # written last: a checkout interrupted halfway is redone, never trusted
            if os.path.exists(ok):
                if git_run("rev-parse", "HEAD", cwd=work) != sha:
                    raise Fail("work dir %s already holds another checkout" % work)
            else:
                if os.path.exists(work):  # leftovers of an interrupted staging; the job has not started yet
                    with contextlib.suppress(Fail):
                        git_run("--git-dir", repo, "worktree", "remove", "--force", work)
                    shutil.rmtree(work, ignore_errors=True)
                    with contextlib.suppress(Fail):
                        git_run("--git-dir", repo, "worktree", "prune")
                git_run("--git-dir", repo, "worktree", "add", "-q", "--detach", "--force", work, sha)
                open(ok, "w").close()
    if not key or sha:
        os.makedirs(work, exist_ok=True)
        for d in req.get("dirs", []):
            os.makedirs(os.path.normpath(os.path.join(work, d)), exist_ok=True)
    return out


def host_paths(db, jid, rels):
    """Absolute paths on this host of a job's files (relative to its working directory): {rel: [abs, is dir, exists]}."""
    j = db.execute("SELECT * FROM jobs WHERE id=?", (jid,)).fetchone()
    if not j:
        raise Fail("no job %s on this host" % jid)
    base = job_cwd(j)
    out = {}
    for rel in rels:
        path = os.path.normpath(os.path.join(base, os.path.expanduser(rel)))
        out[rel] = [path, os.path.isdir(path), os.path.exists(path)]
    return out


def grep_logs(req):
    """Search the logs of the given jobs on this host (plain or zstd). {id: [[line number, text], ...]}, capped."""
    rx = re.compile(req["pattern"], re.I if req.get("ignore_case") else 0)
    per, total, out = int(req.get("per_job", 20)), int(req.get("max", 500)), {}
    for jid in req.get("ids", []):
        if total <= 0:
            break
        path = P("logs", jid + ".log")
        try:
            f = open(path, "rb") if os.path.exists(path) else zopen(path + ".zst")
        except OSError:
            continue
        hits, n = [], 0
        with contextlib.suppress(OSError, EOFError):
            with f:
                for n, raw in enumerate(f, 1):
                    line = raw.decode("utf-8", "replace").rstrip("\r\n")
                    if rx.search(line):
                        hits.append([n, line[:400]])
                        if len(hits) >= min(per, total):
                            break
        if hits:
            out[jid] = hits
            total -= len(hits)
    return out


def rpc(req):
    """Everything the server can ask of a host, in one idempotent request."""
    with contextlib.closing(hdb()) as db:
        return _rpc(db, req)


def _rpc(db, req):
    cfg = load_cfg()
    out = dict(ok=True, host=cfg.get("name"), epoch=meta(db, "epoch"))
    for j in req.get("submit", []):
        row = {k: j.get(k, d) for k, d in SPEC.items()}
        env = j.get("env") or {}
        row.update(id=j["id"], state="queued", created=j.get("created") or time.time(),
                   env=env if isinstance(env, str) else json.dumps(env))
        with tx(db):
            w = db.execute("SELECT gen FROM withdrawn WHERE id=?", (j["id"],)).fetchone()
            if w and j.get("gen", 0) <= w[0]:  # a late copy of an assignment already withdrawn (or cancelled): never revive it
                ev = None
            else:
                n = db.execute("INSERT OR IGNORE INTO jobs(%s) VALUES(%s)" % (",".join(row), ",".join("?" * len(row))), list(row.values())).rowcount
                if not n:  # moved away earlier (`withdraw`) and now moved back: queue it again
                    cols = {k: v for k, v in row.items() if k not in ("id", "created")}
                    n = db.execute("UPDATE jobs SET %s, not_before=0, cancel=0, force=0, ended=NULL, started=NULL, rc=NULL, pid=NULL, "
                                   "cores=NULL, gpu=NULL, mem_claim=NULL, peak_mb=NULL, progress=NULL, beat=NULL, pause=0, paused_at=NULL, paused_s=0 "
                                   "WHERE id=? AND state='moved'" % ",".join(k + "=?" for k in cols), list(cols.values()) + [j["id"]]).rowcount
                ev = emit(db, j["id"], "queued") if n else None
        if ev:
            fire(ev)
    for jid in req.get("cancel", []):
        with tx(db):  # queued jobs die here; running ones are killed by their watchdog, which polls the flag
            if not db.execute("UPDATE jobs SET cancel=1 WHERE id=?", (jid,)).rowcount:  # not here (yet): a late submit must not start it
                db.execute("INSERT OR REPLACE INTO withdrawn VALUES(?,?)", (jid, GEN_FINAL))
            n = db.execute("UPDATE jobs SET state='cancelled', ended=? WHERE id=? AND state='queued'", (time.time(), jid)).rowcount
            ev = emit(db, jid, "cancelled", dict(final=True)) if n else None
        if ev:
            compress_log(jid)
            fire(ev)
    if "cancel" in req:
        out["cancelled"] = {jid: state_of(db, jid) for jid in req["cancel"]}
    # pause on a paused job waiting for cores cancels its pending resume
    for op, flag, states in (("pause", 1, ("running", "paused")), ("resume", 0, ("paused", "running"))):
        if op in req:  # a flag the watchdog (pause) or the scheduler (resume) acts on within ~2s
            for jid in req[op]:
                db.execute("UPDATE jobs SET pause=? WHERE id=? AND state IN (%s)" % ",".join("?" * len(states)), (flag, jid) + states)
            out[op + "d"] = {jid: state_of(db, jid) for jid in req[op]}
    for jid, prio in (req.get("prio") or {}).items():
        transition(db, jid, "update", prio=int(prio))
    if "stall_off" in req:  # toggle the watchdog's stall kill, on a running job too
        for jid, value in req["stall_off"].items():
            flag = int(bool(value))
            with tx(db):
                n = db.execute("UPDATE jobs SET stall_off=? WHERE id=? AND stall_off<>?", (flag, jid, flag)).rowcount
                ev = emit(db, jid, "update") if n else None
            if ev:
                fire(ev)
        keep_stalls_off(db)  # start the heartbeat at once, not at the agent's next tick
        out["stall_toggle"] = {jid: state_of(db, jid) for jid in req["stall_off"]}
    if "claims" in req:  # claims set by hand (`tshed claim`), on a running job too
        out["claimed"] = {}
        for jid, want in req["claims"].items():
            try:
                out["claimed"][jid] = user_claims(db, cfg, jid, want)
            except Fail as e:
                out["claimed"][jid] = "error: %s" % e
    if "force" in req:  # start now, ignoring priority order and free cores; answer each job's state
        for jid in req["force"]:
            with tx(db):
                n = db.execute("UPDATE jobs SET force=1, not_before=0 WHERE id=? AND state='queued' AND force=0", (jid,)).rowcount
                ev = emit(db, jid, "update") if n else None
            if ev:
                fire(ev)
        out["forced"] = {jid: state_of(db, jid) for jid in req["force"]}
    if "withdraw" in req:  # give a queued job up so the server can move it to another host
        gens = req.get("withdraw_gen")  # servers that number assignments: remember the withdrawn one, here or not
        for jid in req["withdraw"]:
            with tx(db):
                if gens is not None:
                    db.execute("INSERT INTO withdrawn VALUES(?,?) ON CONFLICT(id) DO UPDATE SET gen=max(gen, excluded.gen)",
                               (jid, int(gens.get(jid, 0))))
                n = db.execute("UPDATE jobs SET state='moved', ended=? WHERE id=? AND state='queued'", (time.time(), jid)).rowcount
                ev = emit(db, jid, "moved", dict(final=True)) if n else None
            if ev:
                fire(ev)
        out["withdrawn"] = {jid: state_of(db, jid) for jid in req["withdraw"]}
    if "after" in req:
        out["events"] = events_after(db, req["after"])
    if req.get("status"):
        out["status"] = status(db, cfg)
    if req.get("where"):
        out["where"] = where_info(db, req["where"])
    if req.get("grep"):
        out["grep"] = grep_logs(req["grep"])
    if req.get("stage"):
        out["stage"] = stage_host(req["stage"])
    if req.get("paths"):
        out["paths"] = host_paths(db, req["paths"]["id"], req["paths"]["rels"])
    if "clean" in req:  # only jobs that are over here (finished, or moved to another host) lose their work dir
        out["cleaned"] = {}
        for jid in req["clean"]:
            state = state_of(db, jid)
            out["cleaned"][jid] = clean_work(jid) if state in TERMINAL + ("moved",) or state is None else state
    if req.get("logs"):
        out["logs"] = log_tail(req["logs"]["id"], int(req["logs"].get("bytes", 20000)))
    if req.get("config_get"):
        out["config"] = load_cfg()
    if "config_set" in req:
        try:
            out["config"] = save_cfg(req["config_set"])
        except (Fail, OSError) as e:
            out["config_error"] = str(e)
    if "config_put" in req:  # set some keys, keep the rest (idempotent: the same values again change nothing)
        try:
            out["config"] = save_cfg(dict(load_cfg(), **req["config_put"]))
        except (Fail, OSError) as e:
            out["config_error"] = str(e)
    if not agent_alive():  # self-heal: any contact from the server revives a dead agent
        detach(["agent"])
    return out


def udp_probe():
    """Listen briefly on a port in mosh's range; report whether a datagram from the server gets through."""
    import socket
    for port in range(60990, 60900, -1):
        for family, addr in ((socket.AF_INET6, "::"), (socket.AF_INET, "0.0.0.0")):  # dual-stack where possible
            try:
                sock = socket.socket(family, socket.SOCK_DGRAM)
                sock.bind((addr, port))
            except OSError:
                continue
            print(port, flush=True)
            sock.settimeout(3)
            try:
                sock.recvfrom(64)
                return print("ok")
            except OSError:
                return print("blocked")


def follow(jid):
    """Interactive log view on the host: tail -F while the log is live, a pager over the zstd file once final."""
    path = P("logs", jid + ".log")
    if os.path.exists(path) or not os.path.exists(path + ".zst"):
        os.execvp("tail", ["tail", "-n", "200", "-F", path])
    pager = subprocess.Popen(["less", "-R", "+G"] if shutil.which("less") else ["cat"], stdin=subprocess.PIPE)
    with contextlib.suppress(OSError), zopen(path + ".zst") as f:
        if f and pager.stdin:
            shutil.copyfileobj(f, pager.stdin)
    if pager.stdin:
        with contextlib.suppress(OSError):
            pager.stdin.close()
    pager.wait()


def stop_agent():
    if agent_alive():
        with contextlib.suppress(OSError, ValueError), open(P("agent.lock")) as f:
            os.kill(int(f.read()), signal.SIGTERM)
        for _ in range(50):
            if not agent_alive():
                break
            time.sleep(0.1)


def boot_persist(enable):
    """Start the agent at boot, so the host works its queue even if the server never calls: crontab @reboot,
    else a systemd user unit. Returns how (for the install report), or None if neither is available."""
    start = "%s %s agent -d" % (shlex.quote(sys.executable), shlex.quote(SELF))
    try:
        if shutil.which("crontab"):
            mark = "# tinyshed " + HOME
            cur = subprocess.run(["crontab", "-l"], capture_output=True, text=True, timeout=10).stdout.splitlines()
            new = [l for l in cur if not l.endswith(mark)]
            if enable:
                new.append("@reboot TINYSHED_HOME=%s %s %s" % (shlex.quote(HOME), start, mark))
            if new != cur:
                subprocess.run(["crontab", "-"], input="\n".join(new) + "\n", text=True, timeout=10, check=True)
            return "cron" if enable else None
        if shutil.which("systemctl") and HOME == os.path.expanduser("~/.tinyshed"):
            unit = os.path.expanduser("~/.config/systemd/user/tinyshed.service")
            link = os.path.expanduser("~/.config/systemd/user/default.target.wants/tinyshed.service")
            for f in (link, unit):
                with contextlib.suppress(OSError):
                    os.remove(f)
            if not enable:
                return None
            os.makedirs(os.path.dirname(link), exist_ok=True)
            with open(unit, "w") as f:  # oneshot: just launches the detached agent; never kills jobs on stop
                f.write("[Unit]\nDescription=tshed agent\n\n[Service]\nType=oneshot\nRemainAfterExit=yes\nKillMode=process\n"
                        "ExecStart=%s\n\n[Install]\nWantedBy=default.target\n" % start)
            os.symlink(unit, link)
            user = os.environ.get("USER") or os.environ.get("LOGNAME") or ""
            linger = "Linger=yes" in subprocess.run(["loginctl", "show-user", user, "-p", "Linger"], capture_output=True, text=True, timeout=10).stdout \
                or subprocess.run(["loginctl", "enable-linger"], capture_output=True, timeout=10).returncode == 0
            return "systemd" if linger else "systemd@login"
    except (OSError, subprocess.SubprocessError):
        pass
    return None


def setup(a):
    """Runs on the host right after the file is copied: write config, (re)start the agent, report."""
    z = zmod()  # refuse to install where zstd is unavailable
    os.makedirs(P("logs"), exist_ok=True)
    cfg = load_cfg()
    cfg["name"] = a.name or cfg.get("name")
    if a.cores:  # unset flags keep what an earlier install configured
        cfg["cores"] = None if a.cores == "all" else a.cores
    if a.home:
        cfg["home"] = None if a.home == "none" else json.loads(a.home)
    host_cores(cfg)  # a malformed --cores fails here, before anything is changed
    save_cfg(cfg)
    db = hdb()
    stop_agent()  # upgrade: replace the agent; running watchdogs are separate processes and carry on
    detach(["agent"])
    boot = boot_persist(True) if a.boot else None
    for _ in range(30):
        if agent_alive():
            break
        time.sleep(0.1)
    print(json.dumps(dict(status(db, cfg), python=sys.version.split()[0], zstd=("stdlib" if z.__name__.startswith("compression") else z.__name__) if z else "binary",
                          taskset=bool(shutil.which("taskset")), mosh=bool(shutil.which("mosh-server")), boot=boot,
                          git=bool(shutil.which("git")), rsync=bool(shutil.which("rsync")), rapl=rapl_readable(),
                          phone_home=bool(cfg.get("home")), cores_cfg=cfg.get("cores"))))


def teardown(a):
    """Undo setup. Data is kept unless --purge; never touches a host that still has work unless --force."""
    db = hdb()

    def check():  # paused jobs are live: a stopped process tree, its watchdog, its RAM and GPUs
        n = db.execute("SELECT count(*) FROM jobs WHERE state IN ('queued','running','paused')").fetchone()[0]
        live = db.execute("SELECT count(*) FROM jobs WHERE state IN ('running','paused')").fetchone()[0]
        if live and a.purge:
            raise Fail("%d jobs are still running or paused here; cancel them before --purge" % live)
        if n and not a.force:
            raise Fail("%d unfinished jobs on this host; cancel them, or use --force (running jobs finish, queued ones stay stored)" % n)
        return n
    check()
    was_up = agent_alive()
    stop_agent()
    try:  # again with the agent stopped: it may have started a queued job since the first look
        n = check()
    except Fail:
        if was_up:
            detach(["agent"])
        raise
    boot_persist(False)
    db.close()
    if a.purge:
        shutil.rmtree(HOME)
    print(json.dumps(dict(unfinished=n, purged=a.purge)))


# ───────────────────────────────────────────────────────────────── server: state + transport

SERVER_SCHEMA = """
CREATE TABLE IF NOT EXISTS hosts(name TEXT PRIMARY KEY, dest TEXT, epoch TEXT, cursor INT DEFAULT 0,
  seen REAL DEFAULT 0, err TEXT, status TEXT, cpu_score REAL, gpu_score REAL, score_src TEXT, down_since REAL);
CREATE TABLE IF NOT EXISTS jobs(id TEXT PRIMARY KEY, host TEXT, prio INT, state TEXT, created REAL,
  sent INT DEFAULT 0, cancel INT DEFAULT 0, eid INT DEFAULT 0, j TEXT, stage TEXT, rev INT DEFAULT 0,
  tried INT DEFAULT 0, gen INT DEFAULT 0, parents TEXT);
CREATE TABLE IF NOT EXISTS events(host TEXT, eid INT, ts REAL, job TEXT, kind TEXT, data TEXT, PRIMARY KEY(host, eid));
CREATE INDEX IF NOT EXISTS jobs_host ON jobs(host, sent, cancel, state);  -- per-host sync + caps (state last: NOT IN)
CREATE INDEX IF NOT EXISTS jobs_queue ON jobs(state, prio DESC, created);  -- dispatch + terminal sweeps
"""
SSH = ["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=8", "-o", "ServerAliveInterval=15",
       "-o", "ControlMaster=auto", "-o", "ControlPath=~/.ssh/tinyshed-%C", "-o", "ControlPersist=300"]
REMOTE_PY = "python3 .tinyshed/tinyshed.py "


# jobs.rev: a server-wide counter stamped on every insert and update (old code's writes too, being a trigger),
# so the dashboard re-reads only the rows that changed since its last frame
REV_SCHEMA = """
CREATE INDEX IF NOT EXISTS jobs_rev ON jobs(rev);
CREATE TRIGGER IF NOT EXISTS jobs_rev_insert AFTER INSERT ON jobs BEGIN
  UPDATE jobs SET rev=(SELECT coalesce(max(rev), 0) + 1 FROM jobs) WHERE rowid=NEW.rowid; END;
CREATE TRIGGER IF NOT EXISTS jobs_rev_update AFTER UPDATE ON jobs WHEN NEW.rev IS OLD.rev BEGIN
  UPDATE jobs SET rev=(SELECT coalesce(max(rev), 0) + 1 FROM jobs) WHERE rowid=NEW.rowid; END;
"""


def sdb():
    db = connect("server.db", SERVER_SCHEMA)
    have = {r[1] for r in db.execute("PRAGMA table_info(jobs)")}
    for col, decl in (("stage", "TEXT"), ("rev", "INT DEFAULT 0"),  # v0.2 servers predate file staging, and revs
                      ("tried", "INT DEFAULT 0"), ("gen", "INT DEFAULT 0"),  # and delivery tracking
                      ("parents", "TEXT")):  # and dependencies
        if col not in have:
            try:
                db.execute("ALTER TABLE jobs ADD COLUMN %s %s" % (col, decl))
            except sqlite3.OperationalError as e:
                if "duplicate" not in str(e):
                    raise
    have = {r[1] for r in db.execute("PRAGMA table_info(hosts)")}
    for col, decl in (("cpu_score", "REAL"), ("gpu_score", "REAL"), ("score_src", "TEXT"),  # servers before host scores
                      ("down_since", "REAL")):  # when the host became unreachable (for auto-reallocate)
        if col not in have:
            try:
                db.execute("ALTER TABLE hosts ADD COLUMN %s %s" % (col, decl))
            except sqlite3.OperationalError as e:
                if "duplicate" not in str(e):
                    raise
    db.executescript(REV_SCHEMA)
    db.execute("DROP INDEX IF EXISTS jobs_out")  # the first per-host index: state second, so NOT IN stopped it at host
    return db


def is_local(dest):
    return dest == "local" or dest.startswith("local:")


def local_home(dest):
    return os.path.abspath(os.path.expanduser(dest[6:])) if dest[6:] else HOME


_route = {}  # dest -> the alternative that last answered


def remote(dest, args, input=None, timeout=45, pre=""):
    """Run `tinyshed.py <args>` on a host. dest is an ssh destination, or local[:DIR] for this machine."""
    if is_local(dest):
        home = local_home(dest)
        r = subprocess.run([sys.executable, os.path.join(home, "tinyshed.py")] + args, input=input, capture_output=True,
                           text=True, timeout=timeout, env=dict(os.environ, TINYSHED_HOME=home))
    else:  # dest may list alternatives ("box.local,box"): try in order, the one that last worked first
        unreached = True  # every alternative failed before the remote command could run
        for d in sorted(dest.split(","), key=lambda d: d != _route.get(dest)):
            # sh -c: the host's login shell may be fish or anything else
            r = subprocess.run(SSH + [d, "sh -c " + shlex.quote(pre + REMOTE_PY + " ".join(map(shlex.quote, args)))], input=input,
                               capture_output=True, text=True, timeout=timeout)
            if r.returncode != 255:  # 255 = ssh itself failed (unreachable); every remote op is idempotent
                _route[dest] = d
                unreached = False
                break
            unreached = unreached and ssh_never_connected(r.stderr)
    if r.returncode:
        msg = (r.stderr.strip().splitlines() or ["exit %d" % r.returncode])[-1].replace("tinyshed: ", "").replace("tshed: ", "")
        raise (Unreached if not is_local(dest) and unreached else Fail)(msg)
    return r.stdout


class Unreached(Fail):
    """ssh failed before the remote command ran (no route, refused, unknown name, auth): nothing reached the host."""


SSH_UNREACHED = ("ssh: connect to host", "Could not resolve hostname", "No route to host", "Connection refused",
                 "Network is unreachable", "Permission denied (", "Host key verification failed",
                 "Connection timed out during banner exchange", "kex_exchange_identification")


def ssh_never_connected(stderr):
    """True if ssh's own error says the session never started (so the command did not run). Anything else, a reset or
    a timeout mid-session above all, leaves the outcome unknown."""
    return any(m in stderr for m in SSH_UNREACHED)


def ingest(db, host, epoch, events):
    """Record host events exactly once (pull and phone-home may overlap), mirror job state, fire server hooks."""
    new = []
    with tx(db):
        h = db.execute("SELECT epoch FROM hosts WHERE name=?", (host,)).fetchone()
        if not h:
            raise Fail("unknown host %r" % host)
        if h["epoch"] != epoch:
            if h["epoch"]:  # the host's state was wiped: forget its old event log and re-send unfinished jobs
                db.execute("DELETE FROM events WHERE host=?", (host,))
                db.execute("UPDATE jobs SET eid=0 WHERE host=?", (host,))
                db.execute("UPDATE jobs SET sent=0, tried=0, state='pending' WHERE host=? AND state IN ('queued','running','paused')", (host,))
                db.execute("UPDATE jobs SET tried=0 WHERE host=? AND sent=0", (host,))
                events = []  # these were read relative to the stale cursor
            db.execute("UPDATE hosts SET epoch=?, cursor=0 WHERE name=?", (epoch, host))
        for ev in sorted(events, key=lambda e: e["eid"]):
            d = ev["data"]
            if db.execute("INSERT OR IGNORE INTO events VALUES(?,?,?,?,?,?)",
                          (host, ev["eid"], ev["ts"], ev["job"], ev["kind"], pack(d))).rowcount:
                if ev["job"]:  # host-level events (critical_disk) carry no job to mirror
                    db.execute("INSERT INTO jobs(id,host,prio,state,created,sent,eid,j) VALUES(?,?,?,?,?,1,?,?) "
                               "ON CONFLICT(id) DO UPDATE SET host=excluded.host, prio=excluded.prio, state=excluded.state, "
                               "sent=1, eid=excluded.eid, j=excluded.j WHERE excluded.eid > jobs.eid AND jobs.host IS excluded.host",
                               (d["id"], host, d["prio"], d["state"], d["created"], ev["eid"], pack(d)))
                new.append(dict(ev, host=host))
        if events:
            db.execute("UPDATE hosts SET cursor=max(cursor,?) WHERE name=?", (max(e["eid"] for e in events), host))
    for ev in new:
        fire(ev)
    if any(ev["job"] and ev["data"].get("state") in TERMINAL for ev in new):
        release_held(db)
    return db.execute("SELECT cursor FROM hosts WHERE name=?", (host,)).fetchone()[0]


def sync_host(name, extra=None):
    """One round trip: deliver pending jobs + cancels, pull new events, read resources."""
    with contextlib.closing(sdb()) as db:  # close explicitly: a long-lived loop must not wait for the gc to free fds
        return _sync_host(db, name, extra)


def _sync_host(db, name, extra):
    h = db.execute("SELECT * FROM hosts WHERE name=?", (name,)).fetchone()
    if not h:
        return None
    submit, first = [], []  # first: (id, gen) never tried before this attempt
    withdrawing = set((extra or {}).get("withdraw") or ())

    def offer(r):  # tried>0 before the request leaves, conditional on the row still being this assignment:
        # a move in between (new host or gen) wins, and then this copy is never sent
        if db.execute("UPDATE jobs SET tried=tried+1 WHERE id=? AND host=? AND gen=? AND sent=0 AND cancel=0 AND state='pending'",
                      (r["id"], name, r["gen"])).rowcount:
            submit.append(dict(unpack(r["j"]), gen=r["gen"]))
            if not r["tried"]:
                first.append((r["id"], r["gen"]))
    for r in db.execute("SELECT id, j, stage, gen, tried FROM jobs WHERE host=? AND sent=0 AND cancel=0 AND state='pending'", (name,)).fetchall():
        if r["id"] in withdrawing:
            continue
        st = json.loads(r["stage"]) if r["stage"] else None
        if needs_stage(st, name):  # files first: the job is delivered once its work dir is ready on this host
            if STAGE_MODE == "bg":
                stage_bg(r["id"], name, st)
            elif STAGE_MODE == "sync" and stage_once(db, r["id"], name, st):
                offer(r)
        else:
            offer(r)
    cancel = [r["id"] for r in db.execute("SELECT id FROM jobs WHERE host=? AND sent=1 AND cancel=1 AND (state='cancelled' OR state NOT IN (%s))"
                                          % ",".join("?" * len(TERMINAL)), (name,) + TERMINAL)]
    # 'cancelled' ones were forced (host down): still sent, so the host's own copy dies when it comes back
    # cancelled while a delivery's outcome was unknown: the host may hold it, so it hears the cancel too
    unsure = [r["id"] for r in db.execute("SELECT id FROM jobs WHERE host=? AND sent=0 AND cancel=1 AND state='pending' AND tried>0", (name,))]
    req = dict(status=True, after=h["cursor"], submit=submit, cancel=cancel + unsure, **(extra or {}))
    try:
        res = json.loads(remote(h["dest"], ["rpc"], json.dumps(req)))
    except Exception as e:
        if isinstance(e, Unreached) and first:  # provably never delivered (and no other sync tried meanwhile): may still move freely
            for jid, gen in first:
                db.execute("UPDATE jobs SET tried=0 WHERE id=? AND host=? AND gen=? AND sent=0 AND tried=1", (jid, name, gen))
        err = str(e)[:200] or type(e).__name__
        now = time.time()
        went_down = db.execute("UPDATE hosts SET err=?, down_since=coalesce(down_since, ?) WHERE name=? AND err IS NULL", (err, now, name)).rowcount
        db.execute("UPDATE hosts SET err=?, down_since=coalesce(down_since, ?) WHERE name=?", (err, now, name))
        if went_down:
            fire(dict(host=name, job=None, kind="host_down", ts=now, data=dict(err=err)))
        return None
    for j in submit:  # only if it is still the assignment that was sent (a move or cancel may have happened meanwhile)
        db.execute("UPDATE jobs SET sent=1, state=CASE WHEN state='pending' THEN 'queued' ELSE state END WHERE id=? AND host=? AND gen=? AND cancel=0",
                   (j["id"], name, j["gen"]))
    ingest(db, name, res["epoch"], res.get("events", []))
    gone = [jid for jid in cancel + unsure if jid in res.get("cancelled", {}) and res["cancelled"][jid] is None]
    for jid in gone:  # the host never had it, and now refuses it for good: cancelled without ever starting
        now = time.time()
        with tx(db):
            r = db.execute("SELECT j FROM jobs WHERE id=? AND host=? AND cancel=1 AND state NOT IN (%s)"
                           % ",".join("?" * len(TERMINAL)), (jid, name) + TERMINAL).fetchone()
            n = db.execute("UPDATE jobs SET state='cancelled', j=? WHERE id=? AND host=? AND cancel=1 AND state NOT IN (%s)"
                           % ",".join("?" * len(TERMINAL)), (pack(dict(unpack(r["j"]), ended=now)), jid, name) + TERMINAL).rowcount if r else 0
        if n:
            fire(dict(host=None, job=jid, kind="cancelled", ts=now, data=dict(id=jid, state="cancelled", final=True)))
    if gone:
        release_held(db)
    for jid in res.get("cancelled") or {}:  # the host heard the flag (or refuses the job for good): stop re-sending it
        db.execute("UPDATE jobs SET cancel=0 WHERE id=? AND host=? AND state='cancelled' AND cancel=1", (jid, name))
    st = dict(res["status"], skew=res["status"]["now"] - time.time())
    came_up = db.execute("UPDATE hosts SET seen=?, err=NULL, down_since=NULL, status=? WHERE name=? AND err IS NOT NULL", (time.time(), json.dumps(st), name)).rowcount
    if not came_up:
        db.execute("UPDATE hosts SET seen=?, err=NULL, down_since=NULL, status=? WHERE name=?", (time.time(), json.dumps(st), name))
    if came_up:
        fire(dict(host=name, job=None, kind="host_up", ts=time.time(), data=st))
    return res


VRAM_UNKNOWN = 1 << 40  # MB: a GPU whose memory the host did not report is judged on its share alone


def gpu_room(c, want, vram_mb):
    """Where a GPU claim would go on a host as host_caps sees it (fit_gpus, the host's own rule), or None. A host whose
    queue already waits for a GPU (gpu_blocked) starts no later GPU job, as its schedule() would not."""
    return None if c["gpu_blocked"] else fit_gpus(want, vram_mb, c["gfree"])


def host_caps(db):
    """Per live host, what is left for host-less jobs once its queue and the jobs on their way are counted: cores,
    RAM (None: not known), and per claimable GPU its free share and VRAM (gfree, as fit_gpus takes it) after the
    queued GPU jobs were placed the way the host would place them; gpu is the summed free share, for ranking only."""
    caps = {}
    for h in db.execute("SELECT name, status, cpu_score, gpu_score FROM hosts WHERE err IS NULL AND status IS NOT NULL AND seen>?",
                        (time.time() - 120,)):
        s = json.loads(h["status"])
        unsent = [unpack(r["j"]) for r in db.execute("SELECT j FROM jobs WHERE host=? AND sent=0 AND cancel=0 AND state='pending' "
                                                     "ORDER BY prio DESC, created, id", (h["name"],))]
        claimable = set(s.get("gpu_claimable") or ())  # hosts before GPU claims report none
        gfree = {}
        for g in s.get("gpus") or ():
            if g.get("index") in claimable:
                total = g.get("mem_total") or VRAM_UNKNOWN
                gfree[g["index"]] = [1.0 - (g.get("claimed") or 0), total - (g.get("vram_claimed") or 0), total]
        cap = s.get("mem_cap_mb")
        c = caps[h["name"]] = dict(
            cpu=s["free"] - s["queued_cpus"] - sum(min(max(1, j.get("cpus", 1)), s["cores"]) for j in unsent), cores=s["cores"], ngpu=len(claimable), mem_cap=cap,
            cpu_score=h["cpu_score"], gpu_score=h["gpu_score"], gfree=gfree, gpu_blocked=False,
            mem=cap - s.get("mem_claimed_mb", 0) - s.get("queued_mem_mb", 0) - sum(min(j.get("mem_mb") or 0, cap) for j in unsent) if cap else None)
        # its queue first (in its own order), then what is on its way: each takes its GPUs, or blocks the rest
        queued = s.get("queued_gpu")
        if queued is None and s.get("queued_gpus"):  # a host before queued_gpu: some GPU job waits, where unknown
            c["gpu_blocked"] = True
        for want, vram in (queued or []) + [(j.get("gpus"), j.get("vram_mb")) for j in unsent if j.get("gpus")]:
            got = gpu_room(c, want, vram)
            if got:
                take_gpus(gfree, got)
            else:
                c["gpu_blocked"] = True
        c["gpu"] = 0.0 if c["gpu_blocked"] else sum(max(0.0, f[0]) for f in gfree.values())
    return caps


def rank_key(c, gpu_job):
    """How good a host is for a job, highest first: its score (`tshed score`: GPU score for GPU jobs, CPU score for the
    rest; scored hosts before unscored ones), then the most free GPU share / idle cores."""
    score = c["gpu_score"] if gpu_job else c["cpu_score"]
    return (score is not None, score or 0) + ((c["gpu"], c["cpu"]) if gpu_job else (c["cpu"],))


def dispatch(db):
    """Late-bind host-less jobs, highest priority first, greedily: each goes to the best live host (rank_key) with room
    for its cores, RAM and GPUs now, else the next best, and so on. A job that fits nowhere yet holds back the ones
    behind it; one that no live host could ever run (too few GPUs) is passed over."""
    caps = host_caps(db)
    touched = set()
    for r in db.execute("SELECT id, j FROM jobs WHERE host IS NULL AND state='pending' AND cancel=0 ORDER BY prio DESC, created").fetchall():
        if not caps:
            break
        j = unpack(r["j"])
        g = j.get("gpus") or 0
        need = lambda c: min(max(1, j.get("cpus", 1)), c["cores"])
        mem = lambda c: min(j.get("mem_mb") or 0, c["mem_cap"] or 0)
        able = [h for h, c in caps.items() if not g or c["ngpu"] >= math.ceil(g)]
        if not able:
            continue
        room = {h: gpu_room(caps[h], g, j.get("vram_mb")) if g else None for h in able}
        ok = [h for h in able if caps[h]["cpu"] >= need(caps[h]) and (caps[h]["mem"] is None or caps[h]["mem"] >= mem(caps[h]))
              and (not g or room[h])]
        if not ok:
            break
        best = max(ok, key=lambda h: rank_key(caps[h], bool(g)))
        if not db.execute("UPDATE jobs SET host=? WHERE id=? AND host IS NULL AND state='pending' AND cancel=0", (best, r["id"])).rowcount:
            continue
        c = caps[best]
        c["cpu"] -= need(c)
        if g:
            take_gpus(c["gfree"], room[best])
            c["gpu"] = sum(max(0.0, f[0]) for f in c["gfree"].values())
        if c["mem"] is not None:
            c["mem"] -= mem(c)
        touched.add(best)
    return touched


def par(fn, items):
    ts = [threading.Thread(target=fn, args=(i,)) for i in items]
    for t in ts:
        t.start()
    for t in ts:
        t.join()


AUTO_REALLOCATE = None  # optional runtime override (e.g. `tshed serve --auto-reallocate`): dict(down_after, include_queued) or False
AUTO_REALLOCATE_DEFAULT = True
DOWN_AFTER_DEFAULT = 600.0  # seconds a host must stay down before auto-reallocation triggers
REALLOCATE_QUEUED_DEFAULT = True


def sync_all():
    with contextlib.closing(sdb()) as db:
        held_before = {r[0] for r in db.execute("SELECT id FROM jobs WHERE state='held'")}
        par(sync_host, [r[0] for r in db.execute("SELECT name FROM hosts").fetchall()])
        release_held(db)  # also what another (older) process ingested without releasing: held jobs are few
        released_hosts = ({r[0] for r in db.execute(
            "SELECT host FROM jobs WHERE id IN (%s) AND host IS NOT NULL AND state='pending' AND sent=0 AND cancel=0"
            % ",".join("?" * len(held_before)), tuple(held_before))} if held_before else set())
        realloc_hosts = set()
        ar = AUTO_REALLOCATE
        if ar is None:
            cfg = load_cfg()
            if cfg.get("auto_reallocate", AUTO_REALLOCATE_DEFAULT):
                ar = dict(down_after=float(cfg.get("down_after", DOWN_AFTER_DEFAULT)),
                          include_queued=bool(cfg.get("reallocate_queued", REALLOCATE_QUEUED_DEFAULT)))
        if ar:
            _, realloc_hosts = reallocate_down(db, down_after=ar["down_after"], include_queued=ar["include_queued"])
        par(sync_host, dispatch(db) | released_hosts | realloc_hosts)


# ── file staging (--git / --push before a job starts, --pull after it ends). The server does all copying:
# git push into a bare mirror per repo on the host + a detached worktree per job, and rsync over the same ssh.

STAGE_RUNTIME = ("staged", "err", "err_at", "pulled", "pull_err", "pull_at", "pulled_to", "stale", "cleaned", "clean_err", "clean_at")
SNAPSHOT_MAX_MB = 100  # untracked files a --git snapshot may carry
_staging, _stage_lock, _pulling = set(), threading.Lock(), threading.Lock()
# who stages waiting jobs during sync: "bg" (serve, the dashboard: a thread, so sync never blocks on an upload),
# "sync" (submit, wait, edit, fetch: inline, the command waits for it), None (ls and other quick reads: never,
# so a short-lived process cannot die halfway through an upload)
STAGE_MODE = None


def needs_stage(st, host):
    return bool(st and (st.get("git") or st.get("push")) and st.get("staged") != host)


def set_stage(db, jid, **upd):
    with tx(db):
        r = db.execute("SELECT stage FROM jobs WHERE id=?", (jid,)).fetchone()
        st = dict(json.loads(r["stage"]) if r and r["stage"] else {}, **upd)
        db.execute("UPDATE jobs SET stage=? WHERE id=?", (json.dumps(st), jid))
    return st


def over_ssh(dest, argv_for, env=None, timeout=3600):
    """Run a transfer command (rsync, git push) against a host: argv_for(prefix) gets '' for local hosts, else
    'sshdest:' for each alternative in turn (the one that last worked first). Returns stdout or raises Fail."""
    alts = [""] if is_local(dest) else sorted(dest.split(","), key=lambda d: d != _route.get(dest))
    err = "no route"
    for d in alts:
        r = subprocess.run(argv_for(d + ":" if d else ""), capture_output=True, text=True, timeout=timeout, env=env)
        if r.returncode == 0:
            if d:
                _route[dest] = d
            return r.stdout
        err = (r.stderr.strip().splitlines() or ["exit %d" % r.returncode])[-1]
    raise Fail(err)


def rsync_argv(src, dst):
    return ["rsync", "-a", "-e", shlex.join(SSH), src, dst]


def git_snapshot(path, jid):
    """Commit the working tree as it is (tracked changes + untracked files that are not ignored) without touching
    the index or the files: a throwaway index, write-tree, commit-tree. Kept alive by refs/tinyshed/ID."""
    path = os.path.abspath(os.path.expanduser(path))
    try:
        top = git_run("rev-parse", "--show-toplevel", cwd=path)
    except (Fail, OSError) as e:
        raise Fail("--git: %s is not in a git repository (%s)" % (path, e))
    head = subprocess.run(["git", "rev-parse", "-q", "--verify", "HEAD"], cwd=top, capture_output=True, text=True).stdout.strip() or None
    sizes = []
    for f in git_run("ls-files", "-z", "--others", "--exclude-standard", cwd=top).split("\0"):
        with contextlib.suppress(OSError):
            if f:
                sizes.append((os.path.getsize(os.path.join(top, f)), f))
    if sum(n for n, _ in sizes) > SNAPSHOT_MAX_MB << 20:
        big = ", ".join("%s (%s)" % (f, fmt_mem(n >> 20, None)) for n, f in sorted(sizes, reverse=True)[:5])
        raise Fail("--git: untracked files add up to more than %dM (%s); .gitignore them, or ship them with --push" % (SNAPSHOT_MAX_MB, big))
    with tempfile.TemporaryDirectory() as tmp:
        index = os.path.join(tmp, "index")
        real = os.path.join(top, git_run("rev-parse", "--git-path", "index", cwd=top))
        if os.path.exists(real):
            shutil.copy(real, index)
        env = dict(os.environ, GIT_INDEX_FILE=index, GIT_AUTHOR_NAME="tinyshed", GIT_AUTHOR_EMAIL="tinyshed@localhost",
                   GIT_COMMITTER_NAME="tinyshed", GIT_COMMITTER_EMAIL="tinyshed@localhost")
        git_run("add", "-A", cwd=top, env=env)
        tree = git_run("write-tree", cwd=top, env=env)
        if head and tree == git_run("rev-parse", "HEAD^{tree}", cwd=top):
            sha = head
        else:
            sha = git_run("commit-tree", tree, *(["-p", head] if head else []), "-m", "tshed snapshot for job " + jid, cwd=top, env=env)
    branch = subprocess.run(["git", "symbolic-ref", "-q", "--short", "HEAD"], cwd=top, capture_output=True, text=True).stdout.strip()
    key = re.sub(r"[^\w.-]", "_", os.path.basename(top)) + "-" + uuid.uuid5(uuid.NAMESPACE_URL, top).hex[:8]
    # kept in tshed's own store, not as a ref in your repo (no clutter in `git log --all`); the commit
    # object left in your repo is unreferenced and goes with git's normal gc
    store = ensure_bare(P("snapshots", key + ".git"))
    git_run("push", "-q", "--no-verify", store, "%s:refs/tinyshed/%s" % (sha, jid), cwd=top)
    return dict(repo=top, store=store, key=key, sha=sha, base=head, dirty=sha != head, branch=branch or None,
                sub=os.path.relpath(path, top))


def stage_job(dest, jid, st, cwd):
    """Put a job's files on its host: the --git snapshot as a worktree, then each --push path under the job's
    working directory. Every step is idempotent, so a failed or repeated staging is simply run again."""
    base = cwd or "."
    rpc_ = lambda **kw: json.loads(remote(dest, ["rpc"], json.dumps(dict(stage=dict(id=jid, **kw)))))["stage"]
    g = st.get("git")
    if g:
        repo = rpc_(key=g["key"])["repo"]
        src = g.get("store") or g["repo"]  # snapshots from before the store lived as refs in the repo itself
        with contextlib.suppress(Fail, OSError):  # a rerun keeps the same snapshot under its own ref too
            git_run("--git-dir" if g.get("store") else "-C", src, "update-ref", "refs/tinyshed/" + jid, g["sha"])
        over_ssh(dest, lambda pre: ["git", "--git-dir" if g.get("store") else "-C", src, "push", "-q", "--no-verify", pre + repo,
                                    "%s:refs/tinyshed/%s" % (g["sha"], jid)], env=dict(os.environ, GIT_SSH_COMMAND=shlex.join(SSH)))
    pushes = [(src, os.path.normpath(os.path.join(base, d)), isdir) for src, d, isdir in st.get("push") or []]
    work = rpc_(key=g and g["key"], sha=g and g["sha"], dirs=[t if isdir else os.path.dirname(t) or "." for _, t, isdir in pushes])["work"]
    for src, target, isdir in pushes:
        if not os.path.exists(src):
            raise Fail("--push %s: no longer exists here" % src)
        over_ssh(dest, lambda pre: rsync_argv(src + ("/" if isdir else ""), pre + os.path.join(work, target) + ("/" if isdir else "")))


def stage_once(db, jid, host, st):
    """Stage a waiting job on host and record the outcome. True when its files are in place."""
    if st.get("err_at") and time.time() - st["err_at"] < 60:  # retry failed staging once a minute
        return False
    r = db.execute("SELECT j FROM jobs WHERE id=?", (jid,)).fetchone()
    h = db.execute("SELECT dest FROM hosts WHERE name=?", (host,)).fetchone()
    if not r or not h:
        return False
    try:
        stage_job(h["dest"], jid, st, unpack(r["j"]).get("cwd"))
    except Exception as e:
        set_stage(db, jid, err="%s: %s" % (host, e), err_at=time.time())
        return False
    with tx(db):  # re-read under lock so a concurrent move to another host is never clobbered
        cur = db.execute("SELECT host, stage FROM jobs WHERE id=?", (jid,)).fetchone()
        if not cur:
            return False
        cur_st = json.loads(cur["stage"]) if cur["stage"] else {}
        stale = set(cur_st.get("stale") or [])
        if cur["host"] != host:
            stale.add(host)
            cur_st["stale"] = sorted(stale)
            db.execute("UPDATE jobs SET stage=? WHERE id=?", (json.dumps(cur_st), jid))
            return False
        old = cur_st.get("staged")
        if old and old != host:
            stale.add(old)
        cur_st.update(staged=host, err=None, err_at=None, stale=sorted(stale))
        db.execute("UPDATE jobs SET stage=? WHERE id=?", (json.dumps(cur_st), jid))
    return True


def stage_bg(jid, host, st):
    """Stage a waiting job in the background (sync must not block on a big upload), then deliver it."""
    if st.get("err_at") and time.time() - st["err_at"] < 60:  # retry failed staging once a minute
        return
    with _stage_lock:
        if jid in _staging:
            return
        _staging.add(jid)

    def go():
        try:
            with contextlib.closing(sdb()) as db:
                if not stage_once(db, jid, host, st):
                    return
            sync_host(host)
        finally:
            with _stage_lock:
                _staging.discard(jid)
    threading.Thread(target=go, daemon=True).start()


def self_ignore(path):
    """A results folder tshed creates inside a git work tree ignores itself, so results never ride along in
    the next --git snapshot (or in a commit)."""
    parent = os.path.dirname(path)
    try:
        inside = subprocess.run(["git", "-C", parent, "rev-parse", "--is-inside-work-tree"], capture_output=True, text=True)
        if inside.returncode == 0 and subprocess.run(["git", "-C", parent, "check-ignore", "-q", path]).returncode != 0:
            with open(os.path.join(path, ".gitignore"), "w") as f:
                f.write("# results pulled by tshed: kept out of git and out of --git snapshots\n*\n")
    except OSError:
        pass


def pull_job(db, jid, to=None, srcs=None):
    """Copy a job's results from its host into local folders: the job's --pull list, or srcs into `to`.
    A directory's contents land in the folder, a file lands inside it. Each folder gets tshed-ID.json."""
    r = db.execute("SELECT * FROM jobs WHERE id=?", (jid,)).fetchone()
    st, b = json.loads(r["stage"]) if r["stage"] else {}, unpack(r["j"])
    pulls = [[x, to or d] for x, d in st.get("pull") or []] if not srcs else [[x, to or os.path.abspath("results/{name}/{id}")] for x in srcs]
    if not pulls:
        raise Fail("%s has nothing to pull: name the paths, or submit with --pull" % jid)
    if not r["sent"]:
        raise Fail("%s has not reached a host yet" % jid)
    if st.get("cleaned"):
        raise Fail("%s: its work dir was cleaned after the job ended%s" % (jid, " (results pulled to %s)" % ", ".join(st["pulled_to"]) if st.get("pulled_to") else ""))
    h = db.execute("SELECT dest FROM hosts WHERE name=?", (r["host"],)).fetchone()
    if not h:
        raise Fail("host %s is no longer registered" % r["host"])
    paths = json.loads(remote(h["dest"], ["rpc"], json.dumps(dict(paths=dict(id=jid, rels=[x for x, _ in pulls])))))["paths"]
    done, errs, dirs = [], [], []
    for src, d in pulls:
        path, isdir, exists = paths[src]
        dst = os.path.abspath(os.path.expanduser(d.format(name=b.get("name") or jid, id=jid, host=r["host"], state=r["state"])))
        if not exists:
            errs.append("%s: not found on %s" % (src, r["host"]))
            continue
        fresh = not os.path.exists(dst)
        os.makedirs(dst, exist_ok=True)
        if fresh:
            self_ignore(dst)
        try:
            over_ssh(h["dest"], lambda pre: rsync_argv(pre + path + ("/" if isdir else ""), dst + "/"))
        except Fail as e:
            errs.append("%s: %s" % (src, e))
            continue
        with open(os.path.join(dst, "tshed-%s.json" % jid), "w") as f:
            json.dump(dict(id=jid, name=b.get("name"), host=r["host"], state=r["state"], rc=b.get("rc"), cmd=b.get("cmd"),
                           started=b.get("started"), ended=b.get("ended"), git=st.get("git"), source="%s:%s" % (r["host"], path),
                           pulled=time.time()), f, indent=2)
        done.append("%s → %s" % (src, dst))
        dirs.append(dst)
    # only a pull of the final results counts as the collection that lets clean_due delete the work dir: a fetch while
    # the job runs (or of an end state --pull-on does not name) is a snapshot and leaves the bookkeeping alone
    if not srcs and not to and r["state"] in st.get("pull_on", ()):
        set_stage(db, jid, pulled=None if errs else time.time(), pull_err="; ".join(errs) or None, pull_at=time.time(), pulled_to=dirs)
    return done, errs


def pulls_due(db):
    """Finished jobs whose --pull has not happened yet (failed pulls are retried once a minute)."""
    out = []
    for r in db.execute("SELECT id, state, stage FROM jobs WHERE stage IS NOT NULL AND sent=1 AND state IN (%s)" % ",".join("?" * len(TERMINAL)), TERMINAL):
        st = json.loads(r["stage"])
        if st.get("pull") and r["state"] in st.get("pull_on", ()) and not st.get("pulled") \
                and (not st.get("pull_err") or time.time() - (st.get("pull_at") or 0) > 60):
            out.append(r["id"])
    return out


def clean_due(db, ids=None):
    """Ended jobs whose work dir can go: staged files (--git/--push), not --keep-work, not cleaned yet, and
    the --pull for their end state done (or none wanted). Failed cleans are retried once a minute."""
    out = []
    for r in db.execute("SELECT id, state, sent, stage FROM jobs WHERE stage IS NOT NULL AND state IN (%s)" % ",".join("?" * len(TERMINAL)), TERMINAL):
        st = json.loads(r["stage"])
        if (ids is None or r["id"] in ids) and (st.get("git") or st.get("push")) and (st.get("staged") or st.get("stale")) \
                and not st.get("keep") and not st.get("cleaned") and (not r["sent"] or st.get("pulled") or not (st.get("pull") and r["state"] in st.get("pull_on", ()))) \
                and (not st.get("clean_err") or time.time() - (st.get("clean_at") or 0) > 60):
            out.append(r["id"])
    return out


def clean_job(db, jid):
    """Delete a job's work dir on every host that holds a copy (the one it ran on, and any it was moved off)."""
    r = db.execute("SELECT stage FROM jobs WHERE id=?", (jid,)).fetchone()
    st = json.loads(r["stage"])
    hosts = sorted(({st.get("staged")} | set(st.get("stale") or [])) - {None})
    errs = []
    for host in hosts:
        h = db.execute("SELECT dest FROM hosts WHERE name=?", (host,)).fetchone()
        if not h:
            continue  # host gone: nothing left to clean
        try:
            got = json.loads(remote(h["dest"], ["rpc"], json.dumps(dict(clean=[jid]))))
            if "cleaned" not in got:
                raise Fail("host runs an older tshed")
            if got["cleaned"].get(jid) not in ("cleaned", "absent"):
                raise Fail("still %s there" % got["cleaned"].get(jid))
        except Exception as e:
            errs.append("%s: %s" % (host, e))
    set_stage(db, jid, cleaned=None if errs else time.time(), clean_err="; ".join(errs) or None, clean_at=time.time())
    return errs


def pull_due_bg():
    """Run due pulls in a background thread (serve, the dashboard); one batch at a time."""
    if not _pulling.acquire(blocking=False):
        return

    def go():
        try:
            with contextlib.closing(sdb()) as db:
                for jid in pulls_due(db):
                    try:
                        pull_job(db, jid)
                    except Exception as e:
                        set_stage(db, jid, pull_err=str(e), pull_at=time.time())
                for jid in clean_due(db):  # after the pulls: a work dir goes only once its results are safe
                    clean_job(db, jid)
        finally:
            _pulling.release()
    threading.Thread(target=go, daemon=True).start()


# ───────────────────────────────────────────────────────────────── server: operations

NAME_MAX = 18
NAME_W = 18  # the jobs table's Name column, tree prefix included: the prefix takes room from the name


def job_name(s):
    """A job's name: 1-16 printable characters, no whitespace."""
    s = str(s).strip()
    if not s or len(s) > NAME_MAX or not s.isprintable() or any(c.isspace() for c in s):
        raise argparse.ArgumentTypeError("a job name is 1-%d characters without spaces (got %r)" % (NAME_MAX, s))
    return s


def gpu_count(s):
    """-g: a share of one GPU (0 < N < 1) or a whole number of GPUs."""
    try:
        v = float(s)
    except ValueError:
        v = -1
    if not math.isfinite(v) or v < 0 or (v >= 1 and v != int(v)):
        raise argparse.ArgumentTypeError("--gpus is a share of one GPU (0.25) or a whole number of GPUs (2), got %r" % s)
    return int(v) if v >= 1 else v


BENCH_CPU_TESTS = ("integer_compute", "string_scan", "crc32c", "utf8_validate")  # clpeak CPU tests that hold up across ISAs


def bench_scores(path):
    """{host: dict(cpu, gpu, src, note)} from a stdbench results folder (one folder per host of clpeak 3 JSON runs; the
    newest complete run counts). CPU score: the geometric mean of clpeak's integer, string-scan, CRC32C and UTF-8 rates per
    logical CPU, in G/s: the speed of one claimed CPU (its fp32 kernels miss Apple cores' SIMD, so they are left out).
    GPU score: per GPU, the geometric mean of fp32 TFLOPS and memory bandwidth in 100 GB/s; the host's best GPU."""
    out = {}
    for d in sorted(glob.glob(os.path.join(os.path.expanduser(path), "*", ""))):
        runs = sorted(f for f in glob.glob(d + "*.json") if not f.endswith(".partial.json"))
        for f in reversed(runs):
            try:
                with open(f) as fh:
                    run = json.load(fh)
            except (OSError, ValueError):
                continue
            if run.get("schema") == "clpeak/run":
                break
        else:
            continue
        best = lambda dev, test: max([m.get("value") or 0 for x in dev.get("tests", []) if x.get("id") == test
                                      for m in x.get("metrics", [])] or [0])
        n = (run.get("host") or {}).get("logical_cores") or 0
        r = dict(src=f, ncpu=n, cpu=None, gpu=None)
        cpu = next((x for x in run.get("devices", []) if x.get("type") == "cpu"), None)
        rates = [best(cpu, t) / n / 1e9 for t in BENCH_CPU_TESTS] if cpu and n else []
        rates = [v for v in rates if v > 0]
        if len(rates) >= 2:
            r["cpu"] = round(math.exp(sum(map(math.log, rates)) / len(rates)), 1)
        gpus = [(best(x, "single_precision_compute") / 1e12, best(x, "global_memory_bandwidth") / 1e11)
                for x in run.get("devices", []) if x.get("type") == "gpu"]
        gpus = [math.sqrt(tf * bw) for tf, bw in gpus if tf > 0 and bw > 0]
        if gpus:
            r["gpu"] = round(max(gpus), 1)
        out[os.path.basename(os.path.dirname(d))] = r
    return out


def score_cmd(db, a):
    """Show the hosts' scores in the order dispatch tries them, set one by hand, or import them from stdbench."""
    known = {r["name"]: r for r in db.execute("SELECT * FROM hosts")}
    if a.host and a.host not in known:
        raise Fail("unknown host %r (see: tshed hosts)" % a.host)
    if a.bench:
        found = bench_scores(a.bench)
        if not found:
            raise Fail("no clpeak runs under %s (expected HOST/*.json, as stdbench writes them)" % a.bench)
        for name in sorted(set(found) & set(known) if not a.host else {a.host} & set(found)):
            r, st = found[name], json.loads(known[name]["status"] or "{}")
            if r["cpu"] is not None and st.get("cores") and r["ncpu"] != st["cores"]:  # e.g. run in a smaller container
                print("%s: CPU score skipped: benchmarked with %d CPUs, the host now has %d (rerun the benchmark, or set it with "
                      "tshed score %s --cpu N)" % (name, r["ncpu"], st["cores"], name), file=sys.stderr)
                r["cpu"] = None
            db.execute("UPDATE hosts SET cpu_score=coalesce(?, cpu_score), gpu_score=coalesce(?, gpu_score), score_src=? WHERE name=?",
                       (r["cpu"], r["gpu"], os.path.basename(r["src"]), name))
        missing = sorted(set(known) - set(found))
        if missing:
            print("no benchmark for: %s" % ", ".join(missing), file=sys.stderr)
    elif a.cpu is not None or a.gpu is not None or a.clear:
        if not a.host:
            raise Fail("give HOST to set or clear scores")
        if a.clear:
            db.execute("UPDATE hosts SET cpu_score=NULL, gpu_score=NULL, score_src=NULL WHERE name=?", (a.host,))
        for col in ("cpu", "gpu"):
            if getattr(a, col) is not None:
                db.execute("UPDATE hosts SET %s_score=?, score_src='manual' WHERE name=?" % col, (getattr(a, col) or None, a.host))
    rows = [dict(r, s=json.loads(r["status"] or "{}")) for r in db.execute("SELECT * FROM hosts ORDER BY name")]
    order = lambda col: sorted(rows, key=lambda r: (r[col] is None, -(r[col] or 0), r["name"]))
    if a.json:
        for r in rows:
            print(json.dumps(dict(name=r["name"], cpu_score=r["cpu_score"], gpu_score=r["gpu_score"], source=r["score_src"],
                                  claimable_gpus=len(r["s"].get("gpu_claimable") or ()))))
        return
    print(paint("%-14s %9s %9s  %-6s %s" % ("Host", "CPU score", "GPU score", "GPUs", "Source"), BOLD))
    for r in order("cpu_score"):
        ng = len(r["s"].get("gpu_claimable") or ())
        print("%-14s %9s %9s  %-6s %s" % (r["name"], "-" if r["cpu_score"] is None else "%g" % r["cpu_score"],
                                          "-" if r["gpu_score"] is None else "%g" % r["gpu_score"], ng or "-", r["score_src"] or ""))
    gpu_hosts = [r["name"] for r in order("gpu_score") if r["s"].get("gpu_claimable")]
    print(paint("host-less CPU jobs try: %s" % " > ".join(r["name"] for r in order("cpu_score")), DIM))
    print(paint("host-less GPU jobs try: %s" % (" > ".join(gpu_hosts) or "(no host has claimable GPUs)"), DIM))


def check_gpus(db, host, want):
    """Refuse a GPU claim that no host could ever meet, going by what the hosts last reported."""
    rows = db.execute("SELECT name, status FROM hosts" + (" WHERE name=?" if host else ""), (host,) if host else ()).fetchall()
    known = {r["name"]: json.loads(r["status"]) for r in rows if r["status"]}
    if host and host not in known or not host and len(known) < len(rows):
        return  # not seen yet: the host decides
    able = [n for n, st in known.items() if len(st.get("gpu_claimable") or ()) >= math.ceil(want)]
    if not able:
        old = [n for n, st in known.items() if "gpu_claimable" not in st]
        raise Fail("%s %d GPU%s to claim%s" % ("%s has fewer than" % host if host else "no host has", math.ceil(want), "s" * (want > 1),
                                              " (%s: run tshed install)" % ", ".join(old) if old else ""))


def submit_parser(**kw):
    p = argparse.ArgumentParser(**kw)
    p.add_argument("-n", "--name", type=job_name, required=True, help="job name, at most %d characters, no spaces" % NAME_MAX)
    p.add_argument("-H", "--host", help="pin to a host (default: first live host with enough idle cores)")
    p.add_argument("-p", "--prio", type=int, default=0, help="higher runs first")
    p.add_argument("-c", "--cpus", type=int, default=1, help="cores to pin with taskset")
    p.add_argument("-m", "--mem", type=size, default=0, help="RAM to claim, and the RSS limit of the whole process tree, e.g. 8G")
    p.add_argument("-g", "--gpus", type=gpu_count, default=0, help="GPUs to claim: a share of one (0.25) or a whole number (2); "
                   "the job sees them as CUDA_VISIBLE_DEVICES")
    p.add_argument("--vram", type=size, default=0, help="GPU memory to claim on each of its GPUs, e.g. 6G (default: the claimed "
                   "share of the GPU's memory)")
    p.add_argument("--no-adjust", action="store_true", help="keep the claims as submitted (default: cores, RAM, GPU share and VRAM "
                   "are fitted to the job's measured peak use every 2 minutes)")
    p.add_argument("-t", "--timeout", type=dur, default=0, help="runtime limit per attempt, e.g. 90s 30m 12h 2d (default: twice --expect)")
    p.add_argument("-x", "--expect", type=dur, default=0, help="expected runtime: sets the timeout to twice this, gives an ETA "
                   "and, without --stall, a stall limit of a quarter of it (at least 20m)")
    p.add_argument("--stall", type=dur, help="kill the job (state stalled) after this long without a checkpoint "
                   "(tshed progress / $TINYSHED_PROGRESS) or any output, counted from its start; 0 = never")
    p.add_argument("--stall-on-log", action="store_true", help=argparse.SUPPRESS)  # no-op: output always counts
    p.add_argument("--trace-lines", action="store_true", help="record each bash process's current line and command, for "
                   "`tshed where` (bash >= 4; costs ~0.1 ms per bash command)")
    p.add_argument("--after", action="append", default=[], metavar="ID[,ID…]", help="start only once all these jobs (ids, id "
                   "prefixes or names; repeatable) ended done; if one fails for good or is cancelled, this job is cancelled")
    p.add_argument("-r", "--retries", type=int, default=0)
    p.add_argument("--retry-on", default=SPEC["retry_on"], help="comma list of error,timeout,oom,stalled,lost (default %(default)s)")
    p.add_argument("--retry-delay", type=dur, default=SPEC["retry_delay"], help="first backoff, doubles per attempt")
    p.add_argument("-C", "--cwd", help="working directory on the host (default ~; with --git/--push: relative to the job's work dir)")
    p.add_argument("--git", nargs="?", const=".", metavar="PATH", help="run in a snapshot of the git repo at PATH (default .): "
                   "committed, uncommitted and untracked-but-not-ignored files, checked out per job on the host; cwd = your subdirectory")
    p.add_argument("--push", action="append", default=[], metavar="SRC[:DEST]", help="copy a local file or folder into the job's "
                   "working directory before it starts (DEST default: its name; repeatable)")
    p.add_argument("--pull", action="append", default=[], metavar="SRC[:DEST]", help="when the job ends, copy SRC (relative to its "
                   "working directory) into the local folder DEST (default results/{name}/{id}; {name} {id} {host} {state}; repeatable)")
    p.add_argument("--pull-on", default="done,error,timeout,oom,stalled,lost", help="end states that trigger --pull (default %(default)s)")
    p.add_argument("--keep-work", action="store_true", help="keep the job's work dir on the host after it ends (default: deleted "
                   "once its results are pulled; the code stays recoverable with tshed checkout)")
    p.add_argument("-e", "--env", action="append", default=[], metavar="K=V")
    p.add_argument("--owner", type=owner_id, help="who submits (default: AGENT-ROOT-SESSION from the agent's session, "
                   "e.g. clau-myproj-<session id>; $TINYSHED_OWNER inside jobs)")
    p.add_argument("cmd", nargs=argparse.REMAINDER, help="command (run with bash -c)")
    return p


def add_job(db, spec, host=None, jid=None, staged=None, parents=()):
    """Queue a job on the server. spec["stage"] (--git/--push/--pull) travels in its own column: the host never
    sees it, and a rerun copies it without the previous run's staging/pull state. parents: job ids it waits for
    (all must end done); until then it is `held` here, and no host hears of it."""
    if host and not db.execute("SELECT 1 FROM hosts WHERE name=?", (host,)).fetchone():
        raise Fail("unknown host %r (see: tshed hosts)" % host)
    j = {k: spec.get(k, d) for k, d in SPEC.items()}
    j.update(id=jid or uuid.uuid4().hex[:8], created=time.time())
    st = {k: v for k, v in (spec.get("stage") or {}).items() if k not in STAGE_RUNTIME}
    if st and staged:
        st["staged"] = staged
    db.execute("INSERT INTO jobs(id,host,prio,state,created,j,stage,parents) VALUES(?,?,?,?,?,?,?,?)",
               (j["id"], host, j["prio"], "held" if parents else "pending", j["created"], pack(j), json.dumps(st) if st else None,
                json.dumps(list(parents)) if parents else None))
    if parents:
        release_held(db)  # parents that are done already
    return j["id"]


def release_held(db):
    """The completion callback of dependencies, run whenever the server learns jobs ended (ingest, cancel, submit):
    a held job whose parents all ended done becomes pending (delivered or dispatched like any other, event `released`);
    one whose parent ended any other way (failed for good, cancelled) or is gone is cancelled, and so on down its tree.
    Conditional updates: concurrent syncs may all call it, each change happens (and fires) once."""
    evs = []
    while True:
        changed = False
        for r in db.execute("SELECT id, parents, j, cancel FROM jobs WHERE state='held'").fetchall():
            parents = json.loads(r["parents"] or "[]")
            states = {}
            for pid in parents:
                row = db.execute("SELECT state FROM jobs WHERE id=?", (pid,)).fetchone()
                states[pid] = row[0] if row else None
            bad = next(((pid, st) for pid, st in states.items() if st is None or (st in TERMINAL and st != "done")), None)
            if bad or r["cancel"]:  # cancel: flagged by a process that predates held jobs
                now = time.time()
                why = "cancelled" if not bad else "parent %s %s" % (bad[0], "is gone" if bad[1] is None else "ended " + bad[1])
                n = db.execute("UPDATE jobs SET state='cancelled', cancel=1, j=? WHERE id=? AND state='held'",
                               (pack(dict(unpack(r["j"]), why=why, ended=now)), r["id"])).rowcount
                if n:
                    evs.append(dict(host=None, job=r["id"], kind="cancelled", ts=now,
                                    data=dict(id=r["id"], state="cancelled", final=True, why=why)))
            elif all(st == "done" for st in states.values()):
                n = db.execute("UPDATE jobs SET state='pending' WHERE id=? AND state='held'", (r["id"],)).rowcount
                if n:
                    evs.append(dict(host=None, job=r["id"], kind="released", ts=time.time(),
                                    data=dict(id=r["id"], state="pending", parents=parents)))
            else:
                continue
            changed = changed or bool(n)
        if not changed:  # a cancelled job may doom its own children: go round until nothing moves
            break
    for ev in evs:
        fire(ev)
    return evs


def parent_ids(db, refs):
    """--after ID[,ID…] (ids, id prefixes or names) -> unique parent ids; refuses parents that can no longer end done."""
    out = []
    for ref in (x.strip() for arg in refs for x in arg.split(",")):
        if not ref:
            continue
        pid = resolve(db, ref)
        st = db.execute("SELECT state FROM jobs WHERE id=?", (pid,)).fetchone()[0]
        if st in TERMINAL and st != "done":
            raise Fail("--after %s: %s already ended %s, so this job could never run" % (ref, pid, st))
        if pid not in out:
            out.append(pid)
    return out


def stage_spec(a, jid):
    """--git/--push/--pull -> the job's stage record and its working directory (relative to the work dir)."""
    st, cwd = {}, a.cwd
    if (a.git or a.push) and cwd and os.path.isabs(os.path.expanduser(cwd)):
        raise Fail("-C must be relative with --git/--push (the job runs inside its own work dir)")
    if a.git:
        st["git"] = g = git_snapshot(a.git, jid)
        cwd = cwd or (g["sub"] if g["sub"] != "." else None)
    for item in a.push:
        src, _, d = item.partition(":")
        src = os.path.abspath(os.path.expanduser(src))
        if not os.path.exists(src):
            raise Fail("--push %s: no such file or folder" % src)
        d = os.path.normpath(d or os.path.basename(src.rstrip("/")))
        if os.path.isabs(d) or d == ".." or d.startswith(".." + os.sep):
            raise Fail("--push %s: DEST must stay inside the job's working directory" % item)
        st.setdefault("push", []).append([src, d, os.path.isdir(src)])
    for item in a.pull:
        src, _, d = item.partition(":")
        dst = os.path.abspath(os.path.expanduser(d or "results/{name}/{id}"))
        try:
            dst.format(name="x", id="x", host="x", state="x")
        except (KeyError, ValueError, IndexError) as e:
            raise Fail("--pull %s: bad destination template (%s); allowed placeholders: {name}, {id}, {host}, {state}" % (item, e))
        st.setdefault("pull", []).append([src, dst])
    if a.pull:
        st["pull_on"] = [x.strip() for x in a.pull_on.split(",") if x.strip()]
    if a.keep_work and st:
        st["keep"] = True
    return st, cwd


OWNER_AGENTS = (("CLAUDE_CODE_SESSION_ID", "clau"), ("MAKI_SESSION_ID", "maki"))  # session env var -> agent prefix


def _git_out(cwd, *args):
    try:
        r = subprocess.run(["git", *args], cwd=cwd, capture_output=True, text=True, timeout=10)
    except (OSError, subprocess.SubprocessError):
        return None
    return r.stdout.strip() or None if r.returncode == 0 else None


def owner_id(s):
    """An owner id: 1-128 printable characters, no whitespace."""
    s = str(s).strip()
    if not s or len(s) > 128 or not s.isprintable() or any(c.isspace() for c in s):
        raise argparse.ArgumentTypeError("an owner is 1-128 characters without spaces (got %r)" % s)
    return s


def owner_origin(cwd=None, explicit=None):
    """Who is submitting, as (owner id, origin). The id is AGENT-ROOT-SESSION (clau-tinyshed-cf93301b-…), so it
    leads back to the agent's session: AGENT from its session variable (CLAUDE_CODE_SESSION_ID -> clau,
    MAKI_SESSION_ID -> maki; neither: user, without a session), ROOT the project folder (the main repository's,
    so all its worktrees share it). --owner, or $TINYSHED_OWNER (set inside jobs), is taken verbatim.
    origin records the rest: agent, session, root, cwd, repo, branch, worktree (when not the main one), commit."""
    cwd = os.path.abspath(cwd or os.getcwd())
    o = dict(cwd=cwd)
    top = _git_out(cwd, "rev-parse", "--show-toplevel")
    if top:
        common = _git_out(cwd, "rev-parse", "--path-format=absolute", "--git-common-dir")
        main = os.path.dirname(common) if common and os.path.basename(common) == ".git" else top
        o.update(repo=main, branch=_git_out(cwd, "branch", "--show-current"), commit=_git_out(cwd, "rev-parse", "-q", "--verify", "HEAD"))
        if os.path.realpath(top) != os.path.realpath(main):
            o["worktree"] = top
    agent, session = next(((name, os.environ[var]) for var, name in OWNER_AGENTS if os.environ.get(var)), ("user", None))
    root = re.sub(r"[^A-Za-z0-9._-]+", "_", os.path.basename(o.get("repo") or cwd)).strip("_") or "root"  # dashes stay
    o.update(agent=agent, session=session, root=root)
    if agent == "user":
        o["user"] = os.environ.get("USER") or os.environ.get("LOGNAME")
    given = explicit or os.environ.get("TINYSHED_OWNER")
    if not given:
        tail = ("-" + session) if session else ""
        max_root = max(1, 128 - len(agent) - 1 - len(tail))
        return "-".join(x for x in (agent, root[:max_root], session) if x)[:128], o
    if not explicit and os.environ.get("TINYSHED_JOB"):
        o["parent"] = os.environ["TINYSHED_JOB"]  # submitted from inside that job, under its owner
    o.update(parse_owner(given) or {})  # an inherited/given id still names its agent session
    try:
        return owner_id(given), o
    except argparse.ArgumentTypeError as e:
        raise Fail(str(e))


_OWNER_RE = re.compile(r"(%s)-(.+)-([0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}"
                       r"|[1-9A-HJ-NP-Za-km-z]{16,24})$"  # a UUID (Claude, older maki) or base58 (maki's MakiId)
                       % "|".join(name for _, name in OWNER_AGENTS))


def parse_owner(oid):
    """AGENT-ROOT-SESSION back into its parts ({agent, root, session}), or None for other ids."""
    m = _OWNER_RE.match(oid or "")
    return dict(agent=m[1], root=m[2], session=m[3]) if m else None


def session_file(o):
    """The agent's own record of the session an origin names (a transcript on this machine), or None."""
    sid = o.get("session")
    if not sid or "/" in sid:
        return None
    if o.get("agent") == "clau":
        hits = sorted(glob.glob(os.path.expanduser("~/.claude/projects/*/%s.jsonl" % glob.escape(sid))))
        return hits[0] if hits else None
    if o.get("agent") == "maki":
        path = os.path.expanduser("~/.maki/sessions/%s.jsonl" % sid)
        return path if os.path.exists(path) else None
    return None


def job_origin(j):
    try:
        return json.loads(j.get("origin") or "{}")
    except (TypeError, ValueError):
        return {}


def deps_segs(j):
    """'After: ID ID' (the parents a job waits for, or waited for) and why it was cancelled for them; [] without."""
    if not j.get("parents"):
        return []
    segs = [("", "After: "), (BOLD_CYAN, " ".join(j["parents"])),
            (DIM, "   (starts once all ended done)" if j["state"] == "held" else "")]
    return segs + ([("", "   "), (BOLD_RED, j["why"])] if j.get("why") else [])


def owner_segs(j):
    """'Owner: ID  (branch B, worktree W)' for show and the detail view; nothing for jobs from before owners."""
    if not j.get("owner"):
        return []
    o = job_origin(j)
    where = ", ".join(x for x in ("branch " + o["branch"] if o.get("branch") else "",
                                  "worktree " + o["worktree"] if o.get("worktree") else "",
                                  "commit " + o["commit"][:10] if o.get("commit") else "") if x)
    return [("", "Owner: "), (BOLD, clean(j["owner"]))] + ([(DIM, "   (%s)" % clean(where))] if where else [])


def submit(db, argv, stage_now=False):
    """Queue a job. stage_now (the cli, with -H): copy its files before it is queued, so a failure is reported
    here and nothing is left behind; otherwise the server stages it before delivery."""
    a = submit_parser(prog="submit").parse_args(argv) if isinstance(argv, list) else argv
    cmd = a.cmd[1:] if a.cmd[:1] == ["--"] else a.cmd
    if not cmd:
        raise Fail("no command given")
    if a.cpus < 1:
        raise Fail("--cpus must be at least 1")
    if a.retries < 0:
        raise Fail("--retries must be at least 0")
    if a.mem < 0 or a.expect < 0 or a.timeout < 0:
        raise Fail("--mem, --expect and --timeout must be non-negative")
    if a.vram and not a.gpus:
        raise Fail("--vram needs --gpus")
    if a.host and not db.execute("SELECT 1 FROM hosts WHERE name=?", (a.host,)).fetchone():
        raise Fail("unknown host %r (see: tshed hosts)" % a.host)
    env = {}
    for e in a.env:
        if "=" not in e:
            raise Fail("-e %r: expected KEY=VAL" % e)
        k, v = e.split("=", 1)
        env[k] = v
    if a.gpus:
        check_gpus(db, a.host, a.gpus)
    parents = parent_ids(db, getattr(a, "after", None) or [])
    jid = uuid.uuid4().hex[:8]
    owner, origin = owner_origin(explicit=getattr(a, "owner", None))
    st, cwd = stage_spec(a, jid)
    spec = dict(name=a.name, cmd=cmd[0] if len(cmd) == 1 else shlex.join(cmd), cwd=cwd, env=env,
                prio=a.prio, cpus=a.cpus, mem_mb=a.mem, timeout=a.timeout or 2 * a.expect, retries=a.retries, retry_on=a.retry_on,
                retry_delay=a.retry_delay, expect=a.expect, stall=a.stall,
                trace_lines=int(a.trace_lines), work=int(bool(st.get("git") or st.get("push"))), stage=st,
                owner=owner, origin=json.dumps(origin), gpus=a.gpus, vram_mb=a.vram, adjust=int(not a.no_adjust))
    staged = None
    if stage_now and a.host and needs_stage(st, a.host):
        h = db.execute("SELECT dest FROM hosts WHERE name=?", (a.host,)).fetchone()
        if not h:
            raise Fail("unknown host %r (see: tshed hosts)" % a.host)
        print("staging files on %s…" % a.host, file=sys.stderr, flush=True)
        try:
            stage_job(h["dest"], jid, st, cwd)
        except Exception as e:
            raise Fail("staging on %s failed, job not queued: %s" % (a.host, e))
        staged = a.host
    return add_job(db, spec, a.host, jid, staged, parents)


def owners(db, part):
    """Owners whose id contains part: their jobs' states, last origin, and the session file when it is local."""
    found = {}
    for r in db.execute("SELECT id, state, created, j FROM jobs ORDER BY created"):
        b = _blob(r)
        if b.get("owner") and part in b["owner"]:
            g = found.setdefault(b["owner"], dict(owner=b["owner"], jobs=0, states={}, first=r["created"]))
            g["jobs"] += 1
            g["states"][r["state"]] = g["states"].get(r["state"], 0) + 1
            o = job_origin(b)
            if o and (not o.get("parent") or not g.get("origin")):  # where the owner itself submitted from
                g["origin"] = o
            g["last"] = r["created"]
    for g in found.values():
        g["origin"] = dict(g.get("origin") or {}, **(parse_owner(g["owner"]) or {}))
        g["session_file"] = session_file(g["origin"])
    return sorted(found.values(), key=lambda g: -g["last"])


def owner_cmd(db, part, as_json):
    if not part:
        oid, o = owner_origin()
        if as_json:
            return print(json.dumps(dict(owner=oid, origin=o, session_file=session_file(o))))
        print(oid)
        for k in ("agent", "session", "root", "repo", "branch", "worktree", "commit", "cwd"):
            if o.get(k):
                print("  %-9s %s" % (k, o[k]))
        return
    found = owners(db, part)
    if not found:
        raise Fail("no owner matches %r" % part)
    for g in found:
        if as_json:
            print(json.dumps(g))
            continue
        o = g["origin"]
        print(paint(g["owner"], BOLD))
        print("  jobs      %d (%s), %s .. %s" % (g["jobs"], ", ".join("%d %s" % (n, k) for k, n in sorted(g["states"].items())),
                                                time.strftime("%Y-%m-%d %H:%M", time.localtime(g["first"])),
                                                time.strftime("%Y-%m-%d %H:%M", time.localtime(g["last"]))))
        for k in ("repo", "branch", "worktree", "cwd"):
            if o.get(k):
                print("  %-9s %s" % (k, o[k]))
        if g["session_file"]:
            print("  session   %s" % g["session_file"])


def cancel(db, jid, force=False):
    """Flag a job for cancellation. A job that reached a host is cancelled there at the next sync (the host is
    authoritative); force declares it cancelled on the server at once — for a host that is down — and the cancel is
    still delivered to the host when it comes back, so its own copy dies too."""
    now = time.time()
    with tx(db):
        db.execute("UPDATE jobs SET cancel=1 WHERE id=?", (jid,))
        if force:
            r = db.execute("SELECT j FROM jobs WHERE id=? AND state NOT IN (%s)" % ",".join("?" * len(TERMINAL)),
                           (jid,) + TERMINAL).fetchone()
            n = db.execute("UPDATE jobs SET state='cancelled', j=? WHERE id=? AND state NOT IN (%s)" % ",".join("?" * len(TERMINAL)),
                           (pack(dict(unpack(r["j"]), ended=now)), jid) + TERMINAL).rowcount if r else 0
        else:
            r = db.execute("SELECT j FROM jobs WHERE id=? AND sent=0 AND tried=0 AND state IN ('pending','held')", (jid,)).fetchone()
            n = db.execute("UPDATE jobs SET state='cancelled', j=? WHERE id=? AND sent=0 AND tried=0 AND state IN ('pending','held')",
                           (pack(dict(unpack(r["j"]), ended=now)), jid)).rowcount if r else 0
    if n:  # never left the server, or forced while its host is down (a sync still tells the host when it returns)
        fire(dict(host=None, job=jid, kind="cancelled", ts=now, data=dict(id=jid, state="cancelled", final=True)))
        release_held(db)  # its dependents go with it


def set_prio(db, jid, prio):
    for _ in range(2):
        r = db.execute("SELECT * FROM jobs WHERE id=?", (jid,)).fetchone()
        if r["sent"] or r["tried"]:
            if not db.execute("SELECT 1 FROM hosts WHERE name=?", (r["host"],)).fetchone():
                raise Fail("host %s is no longer registered" % r["host"])
            if sync_host(r["host"], dict(prio={jid: prio})) is None:
                raise Fail("host %s is unreachable; priority not changed" % r["host"])
            return
        if db.execute("UPDATE jobs SET prio=?, j=? WHERE id=? AND sent=0 AND tried=0",
                      (prio, pack(dict(unpack(r["j"]), prio=prio)), jid)).rowcount:
            return
    raise Fail("%s kept changing; priority not changed" % jid)


def set_stall_off(db, jid, off):
    """Toggle stall-kill for a job, waiting or already running. Returns the state on its host (or 'waiting')."""
    flag = int(bool(off))
    for _ in range(2):
        r = db.execute("SELECT * FROM jobs WHERE id=?", (jid,)).fetchone()
        if r["state"] in TERMINAL:
            raise Fail("%s is %s: only active jobs can have stall-kill toggled" % (jid, r["state"]))
        if r["sent"] or r["tried"]:
            if not db.execute("SELECT 1 FROM hosts WHERE name=?", (r["host"],)).fetchone():
                raise Fail("host %s is no longer registered" % r["host"])
            got = host_answer(sync_host(r["host"], {"stall_off": {jid: flag}}), "stall_toggle", r["host"])
            return got.get(jid) or "unknown on %s" % r["host"]
        if db.execute("UPDATE jobs SET j=? WHERE id=? AND sent=0 AND tried=0",
                      (pack(dict(unpack(r["j"]), stall_off=flag)), jid)).rowcount:
            return "waiting"
    raise Fail("%s kept changing; stall-kill not changed" % jid)


def set_job_claims(db, jid, want):
    """`tshed claim`: set a job's cores (cpus), RAM (mem_mb), GPU claim (gpus) and VRAM (vram_mb) by hand, waiting or
    running; auto-fit is turned off for it. Returns its state on its host (or 'waiting')."""
    if not want:
        raise Fail("nothing to change: give -c CORES, -m MEM, -g GPUS or --vram VRAM")
    for _ in range(2):
        r = db.execute("SELECT * FROM jobs WHERE id=?", (jid,)).fetchone()
        if r["state"] in TERMINAL:
            raise Fail("%s is %s: only waiting, running or paused jobs can change claims" % (jid, r["state"]))
        if want.get("gpus"):
            check_gpus(db, r["host"], want["gpus"])
        if r["sent"] or r["tried"]:
            if not db.execute("SELECT 1 FROM hosts WHERE name=?", (r["host"],)).fetchone():
                raise Fail("host %s is no longer registered" % r["host"])
            got = host_answer(sync_host(r["host"], {"claims": {jid: want}}), "claimed", r["host"]).get(jid)
            if not got:
                raise Fail("%s is unknown on %s" % (jid, r["host"]))
            if got.startswith("error: "):
                raise Fail("%s on %s: %s" % (jid, r["host"], got[7:]))
            return got
        if db.execute("UPDATE jobs SET j=? WHERE id=? AND sent=0 AND tried=0",
                      (pack(dict(unpack(r["j"]), adjust=0, **want)), jid)).rowcount:
            return "waiting"
    raise Fail("%s kept changing; claims not changed" % jid)


def claims_text(want):
    """'-c 4 -m 8G -g 0.5 --vram 6G' for a claims dict (the inverse of parse_claims)."""
    out = []
    if "cpus" in want:
        out.append("-c %d" % want["cpus"])
    if "mem_mb" in want:
        out.append("-m %s" % fmt_mb(want["mem_mb"]) if want["mem_mb"] else "-m 0")
    if want.get("gpus"):
        out.append("-g %g" % want["gpus"])
    if want.get("vram_mb"):
        out.append("--vram %s" % fmt_mb(want["vram_mb"]))
    return " ".join(out)


def parse_claims(text):
    """'-c 4 -m 8G -g 0.5 --vram 6G' (any subset) -> {cpus, mem_mb, gpus, vram_mb}."""
    out, words = {}, shlex.split(text)
    flags = {"-c": ("cpus", int), "--cpus": ("cpus", int), "-m": ("mem_mb", size), "--mem": ("mem_mb", size),
             "-g": ("gpus", gpu_count), "--gpus": ("gpus", gpu_count), "--vram": ("vram_mb", size)}
    while words:
        w = words.pop(0)
        if w not in flags or not words:
            raise Fail("expected -c CORES, -m MEM, -g GPUS or --vram VRAM, got %r" % w)
        key, conv = flags[w]
        try:
            out[key] = conv(words.pop(0))
        except (ValueError, argparse.ArgumentTypeError) as e:
            raise Fail("%s: %s" % (w, e))
    if "cpus" in out and out["cpus"] < 1:
        raise Fail("-c must be at least 1")
    return out


def current_claims(j):
    """What a job holds (started) or will claim (waiting), as a claims dict: the TUI's starting point for `G`."""
    held = json.loads(j["gpu"]) if j.get("gpu") else []
    out = dict(cpus=len(parse_cores(j["cores"])) if j.get("cores") else j.get("cpus") or 1, mem_mb=j.get("mem_mb") or 0)
    if j.get("gpus"):
        out["gpus"] = (held[0][1] if held and held[0][1] < 1 else j["gpus"])
        out["vram_mb"] = held[0][2] if held else j.get("vram_mb") or 0
    return out


def waiting_job(db, jid, what):
    r = db.execute("SELECT * FROM jobs WHERE id=?", (jid,)).fetchone()
    if r["state"] not in ("held", "pending", "queued"):
        raise Fail("%s is %s: only waiting jobs can be %s" % (jid, r["state"], what))
    if r["cancel"]:
        raise Fail("%s is being cancelled and cannot be %s" % (jid, what))
    return r


def host_answer(res, key, host):
    if res is None:
        raise Fail("host %s is unreachable; nothing changed" % host)
    if key not in res:
        raise Fail("host %s runs an older tshed: run tshed install %s" % (host, host))
    return res[key]


def move_job(db, jid, host):
    """Re-pin a waiting job to another host (None: any host). A job that is, or may be (a delivery whose answer was
    lost: tried), on a host is withdrawn from it first; that is conditional on it still being queued there, and the host
    keeps refusing that assignment (its gen) afterwards, so a late copy of it cannot start: it never runs twice."""
    r = waiting_job(db, jid, "moved")
    if host and not db.execute("SELECT 1 FROM hosts WHERE name=?", (host,)).fetchone():
        raise Fail("unknown host %r (see: tshed hosts)" % host)
    if host:
        g = unpack(r["j"]).get("gpus") or 0
        if g:
            check_gpus(db, host, g)
    if r["host"] == host:
        return
    for _ in range(3):
        if r["host"] and (r["sent"] or r["tried"]):
            if not db.execute("SELECT 1 FROM hosts WHERE name=?", (r["host"],)).fetchone():
                raise Fail("host %s is no longer registered" % r["host"])
            res = sync_host(r["host"], dict(withdraw=[jid], withdraw_gen={jid: r["gen"]}))
            if res is None and not r["sent"]:
                raise Fail("%s may have reached %s (its answer was lost) and %s is unreachable now; not moved, so it cannot "
                           "run twice: retry once the host is back, or cancel it" % (jid, r["host"], r["host"]))
            state = host_answer(res, "withdrawn", r["host"]).get(jid)
            if state not in ("moved", None):
                raise Fail("%s is already %s on %s; not moved" % (jid, state, r["host"]))
            cond = "sent=sent"
        else:  # nothing was ever sent: only if no delivery started meanwhile (sync sets tried first)
            cond = "sent=0 AND tried=0"
        # eid=0: event ids are per host; the old host's late events no longer match (ingest checks the host).
        # gen+1: a new assignment, which the old host's tombstone for the old one does not block (moving back)
        if db.execute("UPDATE jobs SET host=?, sent=0, tried=0, gen=gen+1, eid=0, cancel=0, "
                      "state=CASE WHEN state='held' THEN 'held' ELSE 'pending' END "
                      "WHERE id=? AND host IS ? AND gen=? AND cancel=0 AND state IN ('held','pending','queued','moved') AND %s" % cond,
                      (host, jid, r["host"], r["gen"])).rowcount:
            return
        r = waiting_job(db, jid, "moved")  # a sync or another move got in between: look again
    raise Fail("%s kept changing while being moved; try again" % jid)


def force_job(db, jid):
    """Start a waiting job now: it skips the queue order and takes cores even if they are busy.
    A host-less job goes to the live host with the most spare cores. Returns the job's state on its host."""
    r = waiting_job(db, jid, "forced")
    if r["state"] == "held":
        raise Fail("%s waits for its parents (%s); it cannot be forced before they are done"
                   % (jid, " ".join(json.loads(r["parents"] or "[]"))))
    host = r["host"]
    if not host:
        caps, g = host_caps(db), unpack(r["j"]).get("gpus") or 0
        able = {h: c for h, c in caps.items() if not g or c["ngpu"] >= math.ceil(g)}
        if not able:
            raise Fail("no live host %sto run %s on" % ("with %g GPUs " % g if g and caps else "", jid))
        host = max(able, key=lambda h: (able[h]["cpu"], h))
        if not db.execute("UPDATE jobs SET host=? WHERE id=? AND host IS NULL AND state='pending' AND cancel=0", (host, jid)).rowcount:
            r = waiting_job(db, jid, "forced")
            host = r["host"] or host
    if not db.execute("SELECT 1 FROM hosts WHERE name=?", (host,)).fetchone():
        raise Fail("host %s is no longer registered" % host)
    st = json.loads(r["stage"]) if r["stage"] else None
    if needs_stage(st, host):  # stage synchronously before forcing, even from TUI (STAGE_MODE='bg')
        st.pop("err_at", None)
        if not stage_once(db, jid, host, st):
            r2 = db.execute("SELECT stage FROM jobs WHERE id=?", (jid,)).fetchone()
            err = (json.loads(r2["stage"]) if r2 and r2["stage"] else {}).get("err")
            raise Fail("staging %s on %s failed%s" % (jid, host, ": " + err if err else ""))
    # one round trip: an undelivered job is submitted, then forced, in the same rpc
    state = host_answer(sync_host(host, dict(force=[jid])), "forced", host).get(jid)
    if state is None:
        raise Fail("%s did not reach %s; not forced" % (jid, host))
    return host, state


def edit_job(db, jid, prio=None, host=False, force=False):
    """`tshed edit`: move (host; None = any), then re-prioritise, then force. Returns what changed."""
    done = []
    if host is not False:
        move_job(db, jid, host)
        done.append("host %s" % (host or "(any)"))
    if prio is not None:
        waiting_job(db, jid, "re-prioritised")
        set_prio(db, jid, prio)
        done.append("prio %d" % prio)
    if force:
        h, state = force_job(db, jid)
        done.append("forced on %s (%s)" % (h, "starting" if state == "queued" else state))
    elif host:
        sync_host(host)  # deliver now rather than at the next poll
    return done


def pause_jobs(db, ids, resume=False):
    """Pause (SIGSTOP, cores released) or resume running jobs, one rpc per host. Returns {id: state or error}."""
    op, out, by_host = "resume" if resume else "pause", {}, {}
    known = {r[0] for r in db.execute("SELECT name FROM hosts")}
    for jid in ids:
        r = db.execute("SELECT host, state, sent FROM jobs WHERE id=?", (jid,)).fetchone()
        if r["state"] not in ("running", "paused") or not r["sent"]:
            out[jid] = "%s: only running or paused jobs can be %sd" % (r["state"], op)
        elif r["host"] not in known:
            out[jid] = "host %s is no longer registered" % r["host"]
        else:
            by_host.setdefault(r["host"], []).append(jid)

    def one(host):
        try:
            got = host_answer(sync_host(host, {op: by_host[host]}), op + "d", host)
            out.update({jid: got.get(jid) or "unknown on %s" % host for jid in by_host[host]})
        except Fail as e:
            out.update({jid: str(e) for jid in by_host[host]})
    par(one, list(by_host))
    return out


DEFAULT_EXPECT = 300.0  # fallback expected runtime (s) when a job has no -x, no history and no timeout


def job_medians(db):
    """{job name: median runtime in seconds} from completed runs in server.db."""
    times: dict[str, list[float]] = {}
    for r in db.execute("SELECT id, j FROM jobs WHERE state='done'"):
        b = _blob(r)
        if b.get("name") and b.get("started") and b.get("ended"):
            dt = b["ended"] - b["started"] - (b.get("paused_s") or 0)
            if dt > 0:
                times.setdefault(b["name"], []).append(dt)
    return {k: sorted(v)[len(v) // 2] for k, v in times.items()}


def expected_runtime(j, medians=None):
    """Expected total runtime (s) of a job: -x, else historical median for its name, else timeout/2, else DEFAULT_EXPECT."""
    if j.get("expect") and j["expect"] > 0:
        return float(j["expect"])
    if medians and j.get("name") in medians:
        return float(medians[j["name"]])
    if j.get("timeout") and j["timeout"] > 0:
        return float(j["timeout"]) / 2.0
    return DEFAULT_EXPECT


def remaining_runtime(j, medians=None):
    """Estimated remaining seconds for a running/paused job: progress ETA if available, else max(0, expected - elapsed)."""
    _, left = job_progress(j)
    if left is not None:
        return max(0.0, float(left))
    return max(0.0, expected_runtime(j, medians) - max(0.0, float(j.get("t") or 0.0)))


def host_model(h):
    """Resource model of a live host row (as load_hosts returns) for queue completion time simulation."""
    s = h["s"]
    claimable = set(s.get("gpu_claimable") or ())
    gpu_totals = {}
    for g in s.get("gpus") or ():
        if g.get("index") in claimable:
            gpu_totals[g["index"]] = g.get("mem_total") or VRAM_UNKNOWN
    for idx in claimable:
        gpu_totals.setdefault(idx, VRAM_UNKNOWN)
    return dict(name=h["name"], cores=max(1, int(s.get("cores") or 1)), mem_cap=s.get("mem_cap_mb"),
                gpu_totals=gpu_totals, cpu_score=h["cpu_score"], gpu_score=h["gpu_score"])


def host_can_run(hinfo, j):
    """True if a host has enough total GPUs, per-GPU VRAM and RAM capacity to ever run job j."""
    g = j.get("gpus") or 0
    if g:
        need_g = 1 if g < 1 else int(round(g))
        if len(hinfo["gpu_totals"]) < need_g:
            return False
        vram = j.get("vram_mb") or 0
        if vram and sum(1 for tot in hinfo["gpu_totals"].values() if tot >= vram) < need_g:
            return False
    mem = j.get("mem_mb") or 0
    if mem and hinfo["mem_cap"] and mem > hinfo["mem_cap"]:
        return False
    return True


def scaled_duration(j, src_info, dst_info, medians=None):
    """Expected runtime of queued job j on dst_info, scaled by host score ratio when both hosts are scored."""
    base = expected_runtime(j, medians)
    if src_info and dst_info and src_info["name"] != dst_info["name"]:
        key = "gpu_score" if j.get("gpus") else "cpu_score"
        sc_a, sc_b = src_info.get(key), dst_info.get(key)
        if sc_a and sc_b and sc_a > 0 and sc_b > 0:
            return base * (sc_a / sc_b)
    return base


def queue_completion_time(hinfo, running, queued, dur_fn):
    """Simulate tshed's strict-priority scheduler on one host from t=0 to estimate queue completion time (makespan, s).
    running: active ('running'/'paused') jobs already on the host; queued: waiting ('queued'/'pending') jobs."""
    cores_tot, mem_cap = hinfo["cores"], hinfo["mem_cap"]
    free_cores = cores_tot
    free_mem = mem_cap
    gfree = {i: [1.0, tot, tot] for i, tot in hinfo["gpu_totals"].items()}
    active = []  # [finish_t, cores_held, mem_held, gpu_held]
    for j in running:
        rem = j["_rem"]
        c_held = 0 if j["state"] == "paused" else (len(parse_cores(j["cores"])) if j.get("cores") else min(max(1, j.get("cpus") or 1), cores_tot))
        m_held = min(j.get("mem_claim") or j.get("mem_mb") or 0, mem_cap) if mem_cap else 0
        g_held = json.loads(j["gpu"]) if j.get("gpu") else []
        active.append([rem, c_held, m_held, g_held])
        free_cores = max(0, free_cores - c_held)
        if free_mem is not None:
            free_mem = max(0, free_mem - m_held)
        for gi, sh, vr in g_held:
            if gi in gfree:
                gfree[gi][0] = max(0.0, gfree[gi][0] - sh)
                gfree[gi][1] = max(0, gfree[gi][1] - vr)
    t = 0.0
    makespan = max((a[0] for a in active), default=0.0)
    pending_q = sorted(queued, key=lambda j: (-int(bool(j.get("force"))), -j["prio"], j["created"], j["id"]))
    while pending_q:
        avail_c, avail_m = free_cores, free_mem
        avail_g = {i: list(v) for i, v in gfree.items()}
        gpu_blocked, next_q = False, []
        for j in pending_q:
            need_c = min(max(1, j.get("cpus") or 1), cores_tot)
            need_m = min(j.get("mem_mb") or 0, mem_cap) if mem_cap else 0
            g = j.get("gpus") or 0
            gpu = None
            if g:
                if not avail_g or (g >= 1 and int(round(g)) > len(avail_g)):
                    continue  # unrunnable here: schedule() skips it without holding resources back
                if not gpu_blocked:
                    gpu = fit_gpus(g, j.get("vram_mb") or 0, avail_g)
            fits = need_c <= avail_c and (avail_m is None or need_m <= avail_m) and (not g or gpu is not None)
            if fits:
                ft = t + max(0.0, dur_fn(j))
                active.append([ft, need_c, need_m, gpu or []])
                free_cores -= need_c
                avail_c -= need_c
                if free_mem is not None:
                    free_mem -= need_m
                    avail_m -= need_m
                if gpu:
                    take_gpus(gfree, gpu)
                    take_gpus(avail_g, gpu)
                makespan = max(makespan, ft)
            else:
                avail_c = max(0, avail_c - need_c)
                if avail_m is not None:
                    avail_m = max(0, avail_m - need_m)
                if gpu:
                    take_gpus(avail_g, gpu)
                elif g:
                    gpu_blocked = True
                next_q.append(j)
        pending_q = next_q
        if not pending_q or not active:
            break
        t = min(a[0] for a in active)
        stay = []
        for a in active:
            if a[0] <= t + 1e-9:
                free_cores = min(cores_tot, free_cores + a[1])
                if free_mem is not None:
                    free_mem = min(mem_cap, free_mem + a[2])
                for gi, sh, vr in a[3]:
                    if gi in gfree:
                        gfree[gi][0] = min(1.0, gfree[gi][0] + sh)
                        gfree[gi][1] = min(gfree[gi][2], gfree[gi][1] + vr)
            else:
                stay.append(a)
        active = stay
    return makespan


def plan_rebalance(db, source=None, candidates=None):
    """Compute a rebalancing plan moving queued jobs from source host A to K>=1 candidate hosts when doing so
    strictly reduces the overall expected queue completion time (makespan) across the involved queues."""
    hosts = load_hosts(db)
    by_name = {h["name"]: h for h in hosts}
    live = {h["name"]: host_model(h) for h in hosts if not h["err"] and h["s"]}
    if source is not None:
        if source not in by_name:
            raise Fail("unknown host %r (see: tshed hosts)" % source)
        if source not in live:
            raise Fail("host %s is down or has no status yet" % source)
    if candidates:
        cands = []
        for c in candidates:
            if c not in by_name:
                raise Fail("unknown host %r (see: tshed hosts)" % c)
            if c not in live:
                raise Fail("candidate host %s is down or has no status yet" % c)
            if c == source:
                raise Fail("candidate host %s cannot be the source host" % c)
            if c not in cands:
                cands.append(c)
    else:
        cands = None
    clocks = host_clocks(hosts)
    medians = job_medians(db)
    running: dict[str, list] = {h: [] for h in live}
    queued: dict[str, list] = {h: [] for h in live}
    for r in db.execute("SELECT * FROM jobs WHERE host IS NOT NULL AND cancel=0 AND state IN ('running','paused','queued','pending')"):
        if r["host"] not in live:
            continue
        j = job_times(job_row(r, _blob(r)), clocks)
        j["_src"] = r["host"]
        if j["state"] in ("running", "paused"):
            j["_rem"] = remaining_runtime(j, medians)
            running[r["host"]].append(j)
        else:
            queued[r["host"]].append(j)
    sim = lambda h, q: queue_completion_time(live[h], running[h], q, lambda j: scaled_duration(j, live.get(j["_src"]), live[h], medians))
    if source is None:
        with_q = [h for h in live if queued[h]]
        all_t = {h: round(sim(h, queued[h]), 1) for h in live}
        if not with_q:
            return dict(source=None, candidates=sorted(live), before=all_t, after=dict(all_t), moves=[])
        source = max(with_q, key=lambda h: (all_t[h], len(queued[h]), h))
    if cands is None:
        cands = sorted(h for h in live if h != source)
    if not cands:
        raise Fail("rebalance needs at least one live candidate host")
    involved = [source] + cands
    before = {h: sim(h, queued[h]) for h in involved}
    active_cands = [c for c in cands if before[c] < before[source] - 1.0]
    if not queued[source] or not active_cands:
        r_before = {h: round(v, 1) for h, v in before.items()}
        return dict(source=source, candidates=cands, before=r_before, after=dict(r_before), moves=[])
    group = [source] + active_cands
    q_map = {h: list(queued[h]) for h in group}
    cur_t = {h: before[h] for h in group}
    best_max = before[source]
    best_moves: list[dict] = []
    best_t = dict(before)
    moves: list[dict] = []
    while q_map[source]:
        pick = None
        for idx, j in enumerate(q_map[source]):
            q_src = q_map[source][:idx] + q_map[source][idx + 1:]
            ta = sim(source, q_src)
            for target in active_cands:
                if not host_can_run(live[target], j):
                    continue
                tb = sim(target, q_map[target] + [j])
                if tb >= best_max - 1.0:  # cannot improve makespan if target already hits or exceeds best_max
                    continue
                other_max = max((cur_t[h] for h in group if h not in (source, target)), default=0.0)
                new_max = max(ta, tb, other_max)
                new_sum = sum(cur_t[h] for h in group if h not in (source, target)) + ta + tb
                key = (new_max, ta, tb, new_sum, j["prio"], -j["created"], j["id"])
                if pick is None or key < pick[0]:
                    pick = (key, idx, j, target, ta, tb, new_max)
        if pick is None:
            break
        _, idx, j, target, ta, tb, new_max = pick
        q_map[source].pop(idx)
        q_map[target].append(j)
        cur_t[source], cur_t[target] = ta, tb
        moves.append(dict(id=j["id"], name=j.get("name"), from_host=source, to_host=target,
                          expect=round(scaled_duration(j, live[source], live[target], medians), 1)))
        if new_max < best_max - 1.0:
            best_max = new_max
            best_moves = list(moves)
            best_t = dict(before, **cur_t)
    return dict(source=source, candidates=cands,
                before={h: round(before[h], 1) for h in involved},
                after={h: round(best_t[h], 1) for h in involved},
                moves=best_moves)


def rebalance(db, source=None, candidates=None, dry_run=False):
    """Plan and optionally execute a queue rebalance from source to K>=1 candidate hosts."""
    plan = plan_rebalance(db, source, candidates)
    if dry_run or not plan["moves"]:
        return dict(plan, moved=[], failed=[])
    moved, failed, touched = [], [], set()
    for m in plan["moves"]:
        try:
            move_job(db, m["id"], m["to_host"])
            moved.append(m)
            touched.add(m["to_host"])
        except Fail as e:
            failed.append(dict(m, error=str(e)))
    if touched:
        par(sync_host, touched)
    return dict(plan, moved=moved, failed=failed)


def reallocate_down(db, hosts=None, down_after=0, include_queued=False, dry_run=False):
    """Move waiting jobs off unreachable hosts onto live capable hosts.
    Pending undelivered jobs (sent=0, tried=0) are unpinned in place (zero double-run risk).
    With include_queued=True, jobs already queued/tried on the down host are replaced by a new job on a live host,
    the old id is marked cancel=1 (delivered when the down host reconnects), and any held children are repointed."""
    all_hosts = load_hosts(db)
    by_name = {h["name"]: h for h in all_hosts}
    if hosts:
        for name in hosts:
            if name not in by_name:
                raise Fail("unknown host %r (see: tshed hosts)" % name)
    now = time.time()
    down = [h["name"] for h in all_hosts if h["err"] and (not hosts or h["name"] in hosts)
            and (down_after <= 0 or (h.get("down_since") is not None and now - h["down_since"] >= down_after))]
    live = [host_model(h) for h in all_hosts if not h["err"] and h["s"]]
    if not down or not live:
        return [], set()
    actions, evs = [], []
    for dh in down:
        rows = db.execute("SELECT id, host, state, sent, tried, j, stage FROM jobs "
                          "WHERE host=? AND cancel=0 AND state IN ('pending','queued') ORDER BY prio DESC, created, id", (dh,)).fetchall()
        for r in rows:
            is_unsent = r["state"] == "pending" and not r["sent"] and not r["tried"]
            if not is_unsent and not include_queued:
                continue
            j = unpack(r["j"])
            if not any(host_can_run(hinfo, j) for hinfo in live):
                continue
            if is_unsent:
                if dry_run:
                    actions.append(dict(id=r["id"], new_id=r["id"], name=j.get("name"), from_host=dh, to_host=None, mode="unpin"))
                    continue
                n = db.execute("UPDATE jobs SET host=NULL, sent=0, tried=0, gen=gen+1, eid=0 "
                               "WHERE id=? AND host=? AND sent=0 AND tried=0 AND state='pending' AND cancel=0", (r["id"], dh)).rowcount
                if n:
                    act = dict(id=r["id"], new_id=r["id"], name=j.get("name"), from_host=dh, to_host=None, mode="unpin")
                    actions.append(act)
                    evs.append(dict(host=None, job=r["id"], kind="reallocated", ts=time.time(),
                                    data=dict(id=r["id"], new_id=r["id"], name=j.get("name"), from_host=dh, mode="unpin", reason="host_down")))
            else:
                if dry_run:
                    actions.append(dict(id=r["id"], new_id=None, name=j.get("name"), from_host=dh, to_host=None, mode="replace"))
                    continue
                spec = dict(j, stage=json.loads(r["stage"]) if r["stage"] else None)
                new_id = add_job(db, spec, host=None)
                for hr in db.execute("SELECT id, parents FROM jobs WHERE state='held' AND parents IS NOT NULL").fetchall():
                    ps = json.loads(hr["parents"])
                    if r["id"] in ps:
                        db.execute("UPDATE jobs SET parents=? WHERE id=? AND state='held'",
                                   (json.dumps([new_id if p == r["id"] else p for p in ps]), hr["id"]))
                cancel(db, r["id"])
                act = dict(id=r["id"], new_id=new_id, name=j.get("name"), from_host=dh, to_host=None, mode="replace")
                actions.append(act)
                evs.append(dict(host=None, job=new_id, kind="reallocated", ts=time.time(),
                                data=dict(id=r["id"], new_id=new_id, name=j.get("name"), from_host=dh, mode="replace", reason="host_down")))
    touched = dispatch(db) if (not dry_run and actions) else set()
    if not dry_run:
        for act in actions:
            row = db.execute("SELECT host FROM jobs WHERE id=?", (act["new_id"],)).fetchone()
            act["to_host"] = row[0] if row else None
        for ev in evs:
            row = db.execute("SELECT host FROM jobs WHERE id=?", (ev["data"]["new_id"],)).fetchone()
            ev["data"]["to_host"] = row[0] if row else None
            fire(ev)
    return actions, touched


def job_stats(db, names=None, since=0):
    """Per job name, from the server's mirror: runs, outcomes, and the runtime spread of successful runs."""
    groups = {}
    for r in db.execute("SELECT id, state, created, j FROM jobs WHERE created>=?", (since,)):
        b = _blob(r)
        if not names or b.get("name") in names:
            groups.setdefault(b.get("name") or "-", []).append(dict(b, state=r["state"], created=r["created"]))
    out: list[dict] = []
    for name, js in groups.items():
        times = sorted(j["ended"] - j["started"] - (j.get("paused_s") or 0) for j in js if j["state"] == "done" and j.get("ended") and j.get("started"))
        pick = lambda q: times[min(len(times) - 1, int(q * len(times)))] if times else None
        fails = sum(j["state"] in FAILURES for j in js)
        out.append(dict(name=name, runs=len(js), done=len(times), failed=fails, cancelled=sum(j["state"] == "cancelled" for j in js),
                        active=sum(j["state"] not in TERMINAL for j in js), fail_pct=round(100 * fails / max(1, fails + len(times))),
                        median=pick(0.5), p90=pick(0.9), max=times[-1] if times else None,
                        expect=next((j.get("expect") for j in sorted(js, key=lambda j: -j["created"]) if j.get("expect")), None),
                        peak_mb=max((j.get("peak_mb") or 0 for j in js), default=0) or None, last=max(j["created"] for j in js),
                        states=sorted({j["state"] for j in js if j["state"] in FAILURES})))
    return sorted(out, key=lambda g: -g["last"])


def resolve(db, prefix):
    """A job id, from an exact id, else an exact job name (unfinished wins), else a unique id prefix."""
    if not prefix:
        raise Fail("%s: no such job" % prefix)
    r = db.execute("SELECT id FROM jobs WHERE id=?", (prefix,)).fetchone()
    if r:
        return r[0]
    named = [r for r in db.execute("SELECT id, state, j FROM jobs").fetchall() if _blob(r).get("name") == prefix]
    if named:
        rows = [r for r in named if r["state"] not in TERMINAL] or named
        if len(rows) > 1:
            raise Fail("%s: %d jobs have this name; use an id (%s)" % (prefix, len(rows), " ".join(r[0] for r in rows[:6])))
        return rows[0][0]
    rows = db.execute("SELECT id FROM jobs WHERE substr(id, 1, length(?))=?", (prefix, prefix)).fetchall()
    if len(rows) != 1:
        raise Fail("%s: %s" % (prefix, "ambiguous job id (%s)" % " ".join(r[0] for r in rows[:6]) if rows else "no such job"))
    return rows[0][0]


def toggle_smt(dest):
    """Flip a host's placement between spread (one thread per physical core first) and pair (both threads of a core
    first, filling an L3 group): config.json `"smt"`, read and written by rpc. Returns (new mode, host config)."""
    ask = lambda req: json.loads(remote(dest, ["rpc"], json.dumps(req)))
    cfg = ask(dict(config_get=True)).get("config")
    if cfg is None:
        raise Fail("the host did not return its config")
    r = ask(dict(config_put=dict(smt="spread" if smt_pair(cfg) else "pair")))
    if r.get("config_error") or "config" not in r:
        raise Fail(r.get("config_error") or "the host's tshed is too old for this: run tshed install")
    return r["config"]["smt"], r["config"]


def config_cmd(a, known):
    """Show or, with --edit, open config.json in $EDITOR: locally, or a --host's over ssh."""
    def remote_cfg(dest, req):
        r = json.loads(remote(dest, ["rpc"], json.dumps(req)))
        if r.get("config_error"):
            raise Fail(r["config_error"])
        return r["config"]

    targets: list = []
    for name in a.host or [None]:
        if name is None:
            targets.append(("local %s" % P("config.json"), load_cfg, save_cfg))
        else:
            if name not in known:
                raise Fail("unknown host %r (see: tshed hosts)" % name)
            dest = known[name]
            targets.append(("host %s" % name,
                            lambda d=dest: remote_cfg(d, dict(config_get=True)),
                            lambda c, d=dest: remote_cfg(d, dict(config_set=c))))
    if not a.edit:
        for label, get, _ in targets:
            cfg = get()
            if len(targets) > 1:
                print("# %s" % label)
            print(json.dumps(cfg, indent=2, sort_keys=True))
        return 0
    rc = 0
    for label, get, put in targets:
        ok, msg = edit_cfg(get(), label, put)
        print(msg, file=sys.stdout if ok else sys.stderr)
        rc |= not ok
    return rc


PREFLIGHT = ("command -v python3 >/dev/null || { echo 'tshed: python3 not found on PATH' >&2; exit 1; }; "
             "python3 -c 'import sys; sys.exit(sys.version_info < (3, 12))' || "
             "{ echo \"tshed: python >= 3.12 required, found $(python3 -V 2>&1)\" >&2; exit 1; }; "
             "mkdir -p .tinyshed && cat > .tinyshed/tinyshed.py.new && mv .tinyshed/tinyshed.py.new .tinyshed/tinyshed.py && ")


def install(name, dest, cores, home, boot):
    """Check the host, copy this file to it, start its agent: one ssh round trip. Returns the host's report."""
    args = ["setup", "--name", name] + (["--cores", cores] if cores else []) + (["--home", home] if home else [])
    with open(SELF) as f:
        src = f.read()
    if is_local(dest):
        target = os.path.join(local_home(dest), "tinyshed.py")
        os.makedirs(os.path.dirname(target), exist_ok=True)
        if target != SELF:
            shutil.copy(SELF, target)
        return json.loads(remote(dest, args))
    return json.loads(remote(dest, args + (["--boot"] if boot else []), input=src, pre=PREFLIGHT, timeout=120))


def install_notes(r):
    notes = []
    if not r["agent"]:
        notes.append("AGENT DID NOT START (see ~/.tinyshed/agent.log on the host)")
    if not r["taskset"]:
        notes.append("no taskset: jobs run unpinned")
    if r["boot"] is None:
        notes.append("no reboot persistence: agent restarts on next server contact")
    elif r["boot"] == "systemd@login":
        notes.append("agent starts at login, not boot (loginctl enable-linger was refused)")
    if not r["mosh"]:
        notes.append("no mosh-server: attach/shell use ssh")
    if not r.get("git", True):
        notes.append("no git: --git unavailable")
    if not r.get("rsync", True):
        notes.append("no rsync: --push/--pull unavailable")
    if r.get("rapl") is False:
        notes.append("CPU watts need read access to RAPL (root-only): see README, Power")
    return "; ".join(notes)


_mosh = {}  # ssh destination -> does mosh actually work there


def mosh_ok(d):
    """mosh needs mosh-server on the host AND inbound UDP 60000-61000 to pass every firewall in between.
    Ask the host to listen on such a port, send it a datagram, and see whether it arrived."""
    if d not in _mosh:
        _mosh[d] = False
        try:
            import socket
            cmd = "command -v mosh-server >/dev/null && " + REMOTE_PY + "udp-probe"
            with subprocess.Popen(SSH + [d, "sh -c " + shlex.quote(cmd)], stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                                  stderr=subprocess.DEVNULL, text=True) as p:
                so = p.stdout
                assert so  # stdout=PIPE
                port = int(so.readline())
                conf = subprocess.run(["ssh", "-G", d], capture_output=True, text=True, timeout=10).stdout
                addr = next(l.split()[1] for l in conf.splitlines() if l.startswith("hostname "))
                for info in socket.getaddrinfo(addr, port, type=socket.SOCK_DGRAM):  # every address family the name has
                    with contextlib.suppress(OSError), socket.socket(info[0], socket.SOCK_DGRAM) as sock:
                        sock.sendto(b"tshed", info[4])
                _mosh[d] = so.readline().strip() == "ok"
        except (OSError, ValueError, StopIteration, subprocess.SubprocessError):
            pass
    return _mosh[d]


def attach_argv(dest, jid=None):
    """Interactive session on a host: follow a job's log, or a shell. mosh where it works, else ssh -t."""
    if is_local(dest):
        home = local_home(dest)
        return ["env", "TINYSHED_HOME=" + home, sys.executable, os.path.join(home, "tinyshed.py"), "follow", jid] if jid else [os.environ.get("SHELL", "bash")]
    cmd = ["python3", ".tinyshed/tinyshed.py", "follow", jid] if jid else []
    dest = _route.get(dest) or dest.split(",")[0]
    if shutil.which("mosh") and mosh_ok(dest):
        return ["mosh", dest] + (["--"] + cmd if cmd else [])
    return ["ssh", "-t", dest] + cmd


# ───────────────────────────────────────────────────────────────── server: presentation (theme, tables, tui)

# ── themes. Every color below is a role; apply_theme() rebinds them. 'default' is the 16-color ANSI palette
# (it follows the terminal's own scheme, after gitss); 'mono' is bold/dim/reverse only; the rest are truecolor
# palettes of the usual ratatui / editor themes (downsampled to 256 colors where the terminal lacks truecolor).
# Any btop theme also works, by name (looked up in btop's theme dirs, or `btop:NAME`) or by path to a .theme file.
THEME_ROLES = ("ok", "info", "err", "warn", "cancel", "accent", "host", "key", "dim", "sel", "title", "fg", "bg")
THEMES = {  # ok     info   err    warn   cancel accent host   key    dim    sel    title  fg     bg
    "btop":             "50f095 4897d4 d45454 dcd179 ff40b6 5474e8 80d0a3 b54040 666666 6a2f2f eeeeee cccccc 000000",
    "cendre":           "99af6b 20c9cb d1766e fcba81 a692cd 58bdff 8bcfff ea9875 73665b 2f1e17 e6d5c2 e6d5c2 171311",
    "catppuccin":       "a6e3a1 89dceb f38ba8 f9e2af cba6f7 89b4fa 74c7ec fab387 6c7086 45475a cdd6f4 cdd6f4 1e1e2e",
    "catppuccin-latte": "40a02b 04a5e5 d20f39 df8e1d 8839ef 1e66f5 209fb5 fe640b 8c8fa1 bcc0cc 4c4f69 4c4f69 eff1f5",
    "dracula":          "50fa7b 8be9fd ff5555 f1fa8c bd93f9 ff79c6 8be9fd ffb86c 6272a4 44475a f8f8f2 f8f8f2 282a36",
    "everforest":       "a7c080 83c092 e67e80 dbbc7f d699b6 7fbbb3 83c092 e69875 859289 475258 d3c6aa d3c6aa 2d353b",
    "gruvbox":          "b8bb26 8ec07c fb4934 fabd2f d3869b 83a598 8ec07c fe8019 928374 504945 ebdbb2 ebdbb2 282828",
    "gruvbox-light":    "79740e 427b58 9d0006 b57614 8f3f71 076678 427b58 af3a03 928374 d5c4a1 3c3836 3c3836 fbf1c7",
    "kanagawa":         "98bb6c 7fb4ca e46876 e6c384 957fb8 7e9cd8 7aa89f ffa066 727169 2d4f67 dcd7ba dcd7ba 1f1f28",
    "monokai":          "a6e22e 66d9ef f92672 e6db74 ae81ff 66d9ef 66d9ef fd971f 75715e 49483e f8f8f2 f8f8f2 272822",
    "nord":             "a3be8c 88c0d0 bf616a ebcb8b b48ead 81a1c1 8fbcbb d08770 616e88 434c5e eceff4 d8dee9 2e3440",
    "one-dark":         "98c379 56b6c2 e06c75 e5c07b c678dd 61afef 56b6c2 d19a66 5c6370 3e4451 abb2bf abb2bf 282c34",
    "rose-pine":        "9ccfd8 ebbcba eb6f92 f6c177 c4a7e7 31748f 9ccfd8 f6c177 6e6a86 403d52 e0def4 e0def4 191724",
    "solarized-dark":   "859900 2aa198 dc322f b58900 d33682 268bd2 2aa198 cb4b16 586e75 073642 93a1a1 839496 002b36",
    "solarized-light":  "859900 2aa198 dc322f b58900 d33682 268bd2 2aa198 cb4b16 93a1a1 eee8d5 586e75 657b83 fdf6e3",
    "tokyo-night":      "9ece6a 7dcfff f7768e e0af68 bb9af7 7aa2f7 2ac3de ff9e64 565f89 283457 c0caf5 c0caf5 1a1b26",
}
# ratatui's own look (its table demo): the tailwind palette it ships in style::palette::tailwind. slate-950
# buffer, slate-900 alternate rows, slate-200 text, a c900 header bar and a reversed c400 selection bar.
THEME_EXTRA = {}  # name -> optional roles: head (header bar bg), alt (alternate row bg), sel_fg (flat selected row)
for _n, _c in dict(blue="60a5fa 1e3a8a", emerald="34d399 064e3b", indigo="818cf8 312e81", red="f87171 7f1d1d").items():
    _c400, _c900 = _c.split()  # ok=green info=cyan err=red warn=amber cancel=purple (all c400), dim=slate-500
    THEMES["tailwind-" + _n] = "4ade80 22d3ee f87171 fbbf24 c084fc %s %s %s 64748b %s e2e8f0 e2e8f0 020617" % ((_c400,) * 4)
    THEME_EXTRA["tailwind-" + _n] = dict(head=_c900, alt="0f172a", sel_fg="020617")
BTOP_DIRS = ("~/.config/btop/themes", "~/.local/share/btop/themes", "/opt/homebrew/share/btop/themes",
             "/usr/local/share/btop/themes", "/usr/share/btop/themes")


def btop_dirs():
    dirs = [os.path.join(os.environ["XDG_CONFIG_HOME"], "btop", "themes")] if os.environ.get("XDG_CONFIG_HOME") else []
    btop = shutil.which("btop")
    if btop:  # <prefix>/bin/btop -> <prefix>/share/btop/themes
        dirs.append(os.path.join(os.path.dirname(os.path.dirname(os.path.realpath(btop))), "share", "btop", "themes"))
    return [d for d in dict.fromkeys(dirs + [os.path.expanduser(d) for d in BTOP_DIRS]) if os.path.isdir(d)]


def btop_themes():
    """{name: path} of installed btop themes (the first dir wins, so user themes shadow system ones)."""
    out = {}
    for d in btop_dirs():
        for f in sorted(os.listdir(d)):
            if f.endswith(".theme"):
                out.setdefault(f[:-6], os.path.join(d, f))
    return out


def theme_names():
    # btop-themes/tailwind-*.theme are btop's copies of the built-in tailwind themes: not listed twice
    return ["default", "mono"] + sorted(THEMES) + ["btop:" + n for n in btop_themes() if n not in THEME_EXTRA]


def parse_btop(path):
    """A btop .theme file -> roles. Its named colors map directly (title, hi_fg, selected_bg, inactive_fg,
    main_fg/bg); the semantic ones (ok/err/warn/...) take the theme's color nearest in hue."""
    import colorsys
    with open(path) as f:
        kv = dict(re.findall(r'^\s*theme\[(\w+)\]\s*=\s*"?([^"\n]*)"?', f.read(), re.M))

    def hx(v):
        v = v.strip().lstrip("#")
        if re.fullmatch(r"[0-9a-fA-F]{2}", v):
            return v.lower() * 3  # btop "#cc" = grey
        if re.fullmatch(r"[0-9a-fA-F]{6}", v):
            return v.lower()
        p = v.split()
        return "%02x%02x%02x" % tuple(map(int, p)) if len(p) == 3 and all(x.isdigit() for x in p) else None
    cols = {k: c for k, c in ((k, hx(v)) for k, v in kv.items()) if c}

    def hue(target):
        """The theme's color nearest the target hue (vivid preferred); None (-> fg) if nothing is close."""
        best = None
        for c in dict.fromkeys(cols.values()):
            h, sat, val = colorsys.rgb_to_hsv(*(int(c[i:i + 2], 16) / 255 for i in (0, 2, 4)))
            if sat < 0.15 or val < 0.3:
                continue
            d = min(abs(h * 360 - target), 360 - abs(h * 360 - target)) - 30 * sat * val  # prefer vivid
            if best is None or d < best[0]:
                best = (d, c)
        return best[1] if best and best[0] < 60 else None
    fg = cols.get("main_fg") or "cccccc"
    t = dict(ok=hue(120), info=hue(185), err=hue(0), warn=hue(50), cancel=hue(300), accent=hue(220),
             key=cols.get("hi_fg"), dim=cols.get("inactive_fg"), sel=cols.get("selected_bg"),
             sel_fg=cols.get("selected_fg"), title=cols.get("title"), fg=fg, bg=cols.get("main_bg"))
    t["host"] = t["info"] or t["accent"]
    return {k: v or (fg if k not in ("sel_fg", "bg", "sel") else None) for k, v in t.items()}


def _rgb(c):
    return [int(c[i:i + 2], 16) / 255 for i in (0, 2, 4)]


def _hex(v):
    return "%02x%02x%02x" % tuple(round(min(1, max(0, x)) * 255) for x in v)


def _lum(c):  # WCAG relative luminance
    v = [x / 12.92 if x <= 0.03928 else ((x + 0.055) / 1.055) ** 2.4 for x in _rgb(c)]
    return 0.2126 * v[0] + 0.7152 * v[1] + 0.0722 * v[2]


def contrast(a, b):
    hi, lo = sorted((_lum(a), _lum(b)), reverse=True)
    return (hi + 0.05) / (lo + 0.05)


def _mix(a, b, f):
    return _hex([x * f + y * (1 - f) for x, y in zip(_rgb(a), _rgb(b))])


# minimum WCAG contrast of each role (against the background, against the selection bar)
CONTRAST = dict(fg=(7, 4.5), title=(7, 4.5), dim=(3.2, 2.5))
CONTRAST_TEXT = (4.5, 3.5)


def tune_contrast(t):
    """Make a palette readable without changing its character: the selection bar becomes a tinted lift of
    the background (~1.8:1), and a text role that is too faint keeps its hue but moves away from the
    background (lighter on dark themes, darker on light ones) until it meets CONTRAST against both the
    background and the selection bar. Colors that already pass are left exactly as designed."""
    import colorsys
    t = dict(t)
    bg = t.get("bg") or ("000000" if _lum(t["fg"]) > 0.2 else "ffffff")  # no bg: assume the opposite of fg
    step = 0.02 if _lum(bg) < 0.18 else -0.02
    base = t.get("sel") if t.get("sel") and contrast(t["sel"], bg) >= 1.3 else t["fg"]
    if not 1.6 <= contrast(base, bg) <= 2.4:  # too faint to see, or a loud bar that fights the text on it
        # faint: lift it toward fg (keeps its tint); loud: fade it toward bg
        toward = (lambda f: _mix(t["fg"], base, f)) if contrast(base, bg) < 1.6 else (lambda f: _mix(base, bg, f))
        f = 0.0
        while f < 1 and contrast(toward(f), bg) < 1.8:
            f += 0.02
        base = toward(f)
    t["sel"], sel = base, base
    t.pop("sel_fg", None)  # roles are tuned against the bar itself

    def push(c, need_bg, need_sel):
        h, l, s_ = colorsys.rgb_to_hls(*_rgb(c))
        while (contrast(c, bg) < need_bg or contrast(c, sel) < need_sel) and 0 < l < 1:
            l = min(1.0, max(0.0, l + step))
            c = _hex(colorsys.hls_to_rgb(h, l, s_))
        return c
    for role in THEME_ROLES:
        if role in ("bg", "sel") or not t.get(role):
            continue
        t[role] = push(t[role], *CONTRAST.get(role, CONTRAST_TEXT))
    if contrast(t["dim"], bg) > contrast(t["fg"], bg) * 0.8:  # dim must still read as dim
        t["dim"] = _mix(t["fg"], bg, 0.55)
        t["dim"] = push(t["dim"], *CONTRAST["dim"])
    return t


CONTRAST_DEFAULT, CONTRAST_MAX = 4.0, 10.0


def current_contrast():
    """The contrast level, 0-10: how hard boost() stretches a palette (darker darks, lighter lights).
    0 = every theme exactly as published. TINYSHED_CONTRAST overrides the saved level."""
    v = os.environ.get("TINYSHED_CONTRAST")
    if v is None:
        try:
            with open(P("contrast")) as f:
                v = f.read()
        except OSError:
            return CONTRAST_DEFAULT
    try:
        return min(CONTRAST_MAX, max(0.0, float(v)))
    except ValueError:
        return CONTRAST_DEFAULT


def save_contrast(n):
    n = min(CONTRAST_MAX, max(0.0, float(n)))
    os.makedirs(HOME, exist_ok=True)
    with open(P("contrast"), "w") as f:
        f.write("%g\n" % n)
    os.environ.pop("TINYSHED_CONTRAST", None)
    return n


def boost(t, n):
    """Contrast level n as a tone curve over the whole palette, backgrounds included: darks get darker and
    lights get lighter (an S-curve on lightness around the middle, exponent 1 + 0.12n), hues stay, and the
    state/accent colors gain 5% saturation per level so they get more vivid instead of washing out to
    white. The curve never clips and keeps the order of shades (background < striped row < bar). Text
    that still ends up faint is lifted to WCAG 4.5 against the background (dim text: 3)."""
    import colorsys
    if not n:
        return t
    t = dict(t)
    g = 1 + 0.12 * n
    for role in (*THEME_ROLES, "alt", "head", "sel_fg"):
        if not t.get(role):
            continue
        h, l, s_ = colorsys.rgb_to_hls(*_rgb(t[role]))
        l = 0.5 * (2 * l) ** g if l < 0.5 else 1 - 0.5 * (2 * (1 - l)) ** g
        if role in ("ok", "info", "err", "warn", "cancel", "accent", "host", "key"):
            s_ = min(1.0, s_ * (1 + 0.05 * n))
        t[role] = _hex(colorsys.hls_to_rgb(h, l, s_))
    bg = t.get("bg") or ("000000" if _lum(t["fg"]) > 0.2 else "ffffff")
    step = 0.01 if _lum(bg) < 0.18 else -0.01
    grounds = [bg] + ([t["alt"]] if t.get("alt") else [])
    for role in THEME_ROLES:
        if role in ("bg", "sel") or not t.get(role):
            continue
        c, need = t[role], 3 if role == "dim" else 4.5
        h, l, s_ = colorsys.rgb_to_hls(*_rgb(c))
        while any(contrast(c, x) < need for x in grounds) and 0 < l < 1:
            l = min(1.0, max(0.0, l + step))
            c = _hex(colorsys.hls_to_rgb(h, l, s_))
        t[role] = c
    return t


def load_theme(name):
    """Theme name/path -> roles dict, or 'default' / 'mono'. Raises Fail for unknown names. Built-in palettes
    are used exactly as published; btop themes are contrast-tuned (their semantic roles are guessed by hue)."""
    if name in ("default", "mono"):
        return name
    if name in THEMES:
        return dict(zip(THEME_ROLES, THEMES[name].split()), **THEME_EXTRA.get(name, {}))
    if os.path.isfile(os.path.expanduser(name)):
        return tune_contrast(parse_btop(os.path.expanduser(name)))
    path = btop_themes().get(name.removeprefix("btop:"))
    if path:
        return tune_contrast(parse_btop(path))
    raise Fail("unknown theme %r; `tshed theme` lists them" % name)


def truecolor():
    """24-bit color, like btop's truecolor option: TINYSHED_TRUECOLOR=1/0 forces it, else detect the terminal."""
    force = os.environ.get("TINYSHED_TRUECOLOR")
    if force in ("0", "1"):
        return force == "1"
    t = os.environ.get("TERM", "")
    return (os.environ.get("COLORTERM") in ("truecolor", "24bit") or "direct" in t or "kitty" in t or "ghostty" in t
            or os.environ.get("TERM_PROGRAM") in ("iTerm.app", "WezTerm", "ghostty", "vscode", "Hyper", "rio"))


def sgr_color(hexc, bg=False):
    r, g, b = (int(hexc[i:i + 2], 16) for i in (0, 2, 4))
    if truecolor():
        return "%d;2;%d;%d;%d" % (48 if bg else 38, r, g, b)
    lv = (0, 95, 135, 175, 215, 255)  # xterm-256: 6x6x6 cube or the 24-step grey ramp, whichever is nearer
    q = [min(range(6), key=lambda i: abs(lv[i] - v)) for v in (r, g, b)]
    gi = min(23, max(0, round(((r + g + b) / 3 - 8) / 10)))
    dist = lambda c: sum((x - y) ** 2 for x, y in zip(c, (r, g, b)))
    n = 16 + 36 * q[0] + 6 * q[1] + q[2] if dist([lv[i] for i in q]) <= dist([8 + 10 * gi] * 3) else 232 + gi
    return "%d;5;%d" % (48 if bg else 38, n)


def palette(t, paint_bg=False):
    """Roles -> the escape sequence of every style constant. HEAD styles a table header (a full-width bar
    when HEAD_BAR), ALT is the background of every other row, SEL_FLAT draws the selected row in one color."""
    d = _palette(t, paint_bg)
    for k, v in dict(HEAD=d["BOLD"], HEAD_BAR=False, ALT="", SEL_FLAT=False).items():
        d.setdefault(k, v)
    return d


def _palette(t, paint_bg):
    if t == "default":
        return dict(RESET="\x1b[0m", DIM="\x1b[2m", BOLD="\x1b[1m", GREEN="\x1b[32m", CYAN="\x1b[36m", RED="\x1b[31m",
                    MAGENTA="\x1b[35m", BLUE="\x1b[34m", BOLD_YELLOW="\x1b[1;33m", BOLD_CYAN="\x1b[1;36m",
                    BOLD_RED="\x1b[1;31m", KEY="\x1b[1;33m", HILITE="\x1b[48;5;237;1m",
                    YELLOW="\x1b[33m", HOST="\x1b[36m", NUM="\x1b[33m")
    if t == "mono":
        b = "\x1b[1m"
        return dict(RESET="\x1b[0m", DIM="\x1b[2m", BOLD=b, GREEN="", CYAN="", RED=b, MAGENTA="", BLUE="",
                    BOLD_YELLOW=b, BOLD_CYAN=b, BOLD_RED=b, KEY=b, HILITE="\x1b[7m",
                    YELLOW="", HOST="", NUM="")
    c = lambda role, bold=False: "\x1b[%s%sm" % ("1;" if bold else "", sgr_color(t[role]))
    base = ""
    if paint_bg and t.get("bg"):
        base = "\x1b[%s;%sm" % (sgr_color(t["fg"]), sgr_color(t["bg"], bg=True))
    sel = "\x1b[%s%sm" % (sgr_color(t["sel"], bg=True), ";" + sgr_color(t["sel_fg"]) if t.get("sel_fg") else "") \
        if t.get("sel") else "\x1b[7m"
    extra = {}
    if paint_bg and t.get("head"):
        extra.update(HEAD="\x1b[1;%s;%sm" % (sgr_color(t["title"]), sgr_color(t["head"], bg=True)), HEAD_BAR=True)
    if paint_bg and t.get("alt"):
        extra["ALT"] = "\x1b[%sm" % sgr_color(t["alt"], bg=True)
    return dict(extra, SEL_FLAT=bool(t.get("sel_fg")), RESET="\x1b[0m" + base, DIM=c("dim"), BOLD=c("title", True), GREEN=c("ok"), CYAN=c("info"),
                RED=c("err"), MAGENTA=c("cancel"), BLUE=c("accent"), BOLD_YELLOW=c("warn", True),
                BOLD_CYAN=c("host", True), BOLD_RED=c("err", True), KEY=c("key", True), HILITE=sel,
                YELLOW=c("warn"), HOST=c("host"), NUM=c("key"))


def saved_theme():
    try:
        with open(P("theme")) as f:
            return f.read().strip() or "default"
    except OSError:
        return "default"


def current_theme():
    return os.environ.get("TINYSHED_THEME") or saved_theme()


def apply_theme(name=None, paint_bg=False):
    """Rebind the style constants. A broken saved theme (e.g. btop uninstalled) falls back to default."""
    global STATE_STYLE
    try:
        t = load_theme(name or current_theme())
    except (Fail, OSError, ValueError):
        t = "default"
    if isinstance(t, dict):
        t = boost(t, current_contrast())
        t.update(current_scheme())
    pal = palette(t, paint_bg)
    if not isinstance(t, dict):  # default/mono: plain terminal colors; scheme overrides the style constants
        for role, hexc in current_scheme().items():
            for k in ROLE_STYLES.get(role, ()):
                if k in pal:
                    pal[k] = "\x1b[%sm" % sgr_color(hexc)
            if role == "sel" and pal["HILITE"] not in ("", "\x1b[7m"):
                pal["HILITE"] = "\x1b[%s;1m" % sgr_color(hexc, bg=True)
    globals().update(pal)
    STATE_STYLE = dict(running=(GREEN, "▶"), queued=(YELLOW, "◌"), pending=(CYAN, "◌"), held=(CYAN, "◇"), done=(GREEN, "✓"),
                       cancelled=(MAGENTA, "■"), moved=(CYAN, "→"), paused=(YELLOW, "‖"))  # every failure: (BOLD_RED, "●")


def theme_cmd(name, contrast=None):
    if contrast is not None:
        print("contrast %g" % save_contrast(contrast))
        if not name:
            return
    if name:
        load_theme(name)  # validate
        if name in ("default", "mono") or name in THEMES or name.startswith("btop:"):
            pass
        elif os.path.isfile(os.path.expanduser(name)):
            name = os.path.abspath(os.path.expanduser(name))
        else:
            name = "btop:" + name
        os.makedirs(HOME, exist_ok=True)
        with open(P("theme"), "w") as f:
            f.write(name + "\n")
        print("theme", name)
        if os.environ.get("TINYSHED_THEME"):
            print("note: TINYSHED_THEME=%s overrides it in this shell" % os.environ["TINYSHED_THEME"], file=sys.stderr)
        return
    cur = current_theme()
    print("colors: %s (TINYSHED_TRUECOLOR=1/0 to force)" % ("24-bit truecolor" if truecolor() else "256-color approximation"))
    print("contrast: %g (tshed theme --contrast N, 0-%g: darker darks, lighter lights, more vivid colors; 0 = exactly as published; not for default/mono)" % (current_contrast(), CONTRAST_MAX))
    for n in theme_names():
        apply_theme(n)
        mark = "*" if n == cur else " "
        out([("", "%s %-26s " % (mark, n)), (GREEN, "▶ running "), (YELLOW, "◌ queued "), (CYAN, "◌ pending "),
             (BOLD_RED, "● error "), (MAGENTA, "■ cancelled "), (HOST, "host "), (KEY, "[K]"), ("", " "), (DIM, "dim "),
             (HILITE, " selected ")])
    apply_theme()


# ── color schemes: user overrides of individual roles, layered onto any theme (~/.tinyshed/scheme,
# one `role color` per line; TINYSHED_SCHEME="err=ff0000 ..." overrides). The 'default' and 'mono'
# themes are plain terminal colors, so schemes there cover the text roles only.
SCHEME_ROLES = THEME_ROLES + ("alt", "head", "sel_fg")
SCHEMES = {  # named presets, applied wholesale on top of any theme; tuned for dark palettes
    "neon":       dict(ok="39ff14", info="00e5ff", err="ff2a6d", warn="ffb400", cancel="d75cff",
                       accent="17e9e0", host="ff7edb", key="f8f8f2", sel="2b1d3a", sel_fg="f8f8f2"),
    "pastel":     dict(ok="a6e3a1", info="89dceb", err="f38ba8", warn="f9e2af", cancel="cba6f7",
                       accent="89b4fa", host="f5c2e7", key="cdd6f4", sel="45475a", sel_fg="cdd6f4"),
    "solarized":  dict(ok="859900", info="2aa198", err="dc322f", warn="b58900", cancel="d33682",
                       accent="268bd2", host="6c71c4", key="586e75", sel="eee8d5", sel_fg="586e75"),
    "hicon":      dict(ok="00ff00", info="00ffff", err="ff0000", warn="ffff00", cancel="ff00ff",
                       accent="4d4dff", host="ffffff", key="ffffff", sel="808080", sel_fg="ffffff"),
    "colorblind": dict(ok="0072b2", info="56b4e9", err="d55e00", warn="f0e442", cancel="cc79a7",
                       accent="009e73", host="e69f00", key="cccccc", sel="dddddd", sel_fg="000000"),
}
NAMED_COLORS = dict(black="000000", red="cc0000", green="00cc00", yellow="c4a000", blue="3465a4",
                    magenta="a45aa4", cyan="06989a", white="cccccc", gray="808080", grey="808080",
                    bright_black="555555", bright_red="ef2929", bright_green="8ae234", bright_yellow="fce94f",
                    bright_blue="729fcf", bright_magenta="ad7fa8", bright_cyan="34e2e2", bright_white="eeeeee")
ROLE_STYLES = dict(ok=("GREEN",), info=("CYAN",), err=("RED", "BOLD_RED"), warn=("YELLOW", "BOLD_YELLOW"),
                   cancel=("MAGENTA",), accent=("BLUE",), host=("HOST", "BOLD_CYAN"), key=("KEY", "NUM"),
                   dim=("DIM",), title=("BOLD",))


def parse_color(s):
    """'ff8800' / '#ff8800' or a basic ANSI color name -> hex. 'default' means no override."""
    c = s.lstrip("#").lower()
    if c == "default":
        return None
    if c in NAMED_COLORS:
        return NAMED_COLORS[c]
    if len(c) == 6 and all(ch in "0123456789abcdef" for ch in c):
        return c
    raise Fail("bad color %r: use 6 hex digits or a name like %s" % (s, "/".join(sorted(NAMED_COLORS)[:4])))


def scheme_dict(env):
    d = {}
    for kv in env.split():
        k, _, v = kv.partition("=")
        if k not in SCHEME_ROLES:
            raise Fail("unknown role %r; scheme roles: %s" % (k, " ".join(SCHEME_ROLES)))
        c = parse_color(v)
        if c:
            d[k] = c
    return d


def current_scheme():
    """role -> hex overrides on top of the theme. TINYSHED_SCHEME overrides the saved file."""
    env = os.environ.get("TINYSHED_SCHEME")
    if env is not None:
        return scheme_dict(env)
    d = {}
    try:
        with open(P("scheme")) as f:
            for line in f:
                w = line.split()
                if len(w) == 2 and w[0] in SCHEME_ROLES:
                    d[w[0]] = w[1]
    except OSError:
        pass
    return d


def save_scheme(d):
    os.makedirs(HOME, exist_ok=True)
    with open(P("scheme"), "w") as f:
        for k in SCHEME_ROLES:
            if k in d:
                f.write("%s %s\n" % (k, d[k]))


def scheme_cmd(a):
    sch = current_scheme()
    if a.clear:
        try:
            os.remove(P("scheme"))
        except OSError:
            pass
        sch = {}
    pairs, names = [p for p in a.pairs if "=" in p], [p for p in a.pairs if "=" not in p]
    for n in names:  # bare tokens: named presets, applied wholesale
        if n not in SCHEMES:
            raise Fail("unknown scheme %r; `tshed scheme` lists them (%s)" % (n, " ".join(SCHEMES)))
        sch = dict(SCHEMES[n])
    for kv in pairs:
        k, _, v = kv.partition("=")
        if k not in SCHEME_ROLES:
            raise Fail("unknown role %r; scheme roles: %s" % (k, " ".join(SCHEME_ROLES)))
        c = parse_color(v)
        if c:
            sch[k] = c
        else:
            sch.pop(k, None)
    if a.pairs or a.clear:
        save_scheme(sch)
        os.environ.pop("TINYSHED_SCHEME", None)
        apply_theme()
    if os.environ.get("TINYSHED_SCHEME"):
        print("note: TINYSHED_SCHEME=%s overrides the saved scheme in this shell" % os.environ["TINYSHED_SCHEME"], file=sys.stderr)
    styles = dict(ok=GREEN, info=CYAN, err=RED, warn=YELLOW, cancel=MAGENTA, accent=BLUE, host=HOST, key=KEY,
                  dim=DIM, title=BOLD, sel=HILITE, alt=ALT, head=HEAD, sel_fg=HILITE if SEL_FLAT else "")
    active = None if os.environ.get("TINYSHED_SCHEME") else next(
        (n for n, d in SCHEMES.items() if d == sch), None)
    print("scheme: %d override(s) on top of theme %s%s" % (len(sch), current_theme(),
                                                           " (%s)" % active if active else ""))
    for r in SCHEME_ROLES:
        st = styles.get(r, "")
        if r in sch:
            print("* %-8s %s%-16s%s" % (r, st, sch[r] + " sample", RESET) if st
                  else "* %-8s %s" % (r, sch[r]))
        elif not (a.pairs or a.clear) and st:
            print("  %-8s %s%-16s%s  (theme default)" % (r, st, "sample", RESET))
    print("presets:")
    for n, d in SCHEMES.items():
        mark = "*" if n == active else " "
        out([("", "%s %-10s " % (mark, n))] +
            [("\x1b[%sm" % sgr_color(d[r]) if r in d else styles.get(r, ""), t + " ")
             for r, t in (("ok", "▶ run"), ("err", "● err"), ("warn", "◌ wait"),
                          ("cancel", "■ can"), ("accent", "◆ accent"), ("host", "host"))])
    if not sch and not a.pairs and not a.clear:
        print("(no overrides; `tshed scheme <preset>` picks one, ROLE=COLOR tweaks it)")


# the style constants rebound by apply_theme(); declared so the type checker sees them
RESET = DIM = BOLD = GREEN = CYAN = RED = MAGENTA = BLUE = BOLD_YELLOW = BOLD_CYAN = BOLD_RED = KEY = HILITE = \
    YELLOW = HOST = NUM = HEAD = ALT = ""
HEAD_BAR = SEL_FLAT = False
STATE_STYLE: dict = {}
apply_theme("default")
def host_head(gpu_w=3):
    """The host table's header; gpu_w = gpu_width(hosts), the same value host_segs gets."""
    return "%-12s  %-7s %5s %5s  %7s  %10s  %9s  %11s  %-*s %4s %4s  %6s  %6s  %s" % (
        "Host", "State", "Load", "CPU%", "Cores", "Mem free", "Used/Res", "Disk free", gpu_w, "GPU", "Run", "Que", "Seen", "Freq", "Notes")

def job_head(tree_w=0):
    """The jobs table's header. tree_w is accepted for old callers: Name is NAME_W wide with or without a tree."""
    return "%-11s %3s %4s %4s  %-12s  %-*s  %9s  %9s  %5s  %4s  %4s  %4s  %11s  %-8s  %s" % (
        "State", "CPU", "GPU", "Prio", "Host", NAME_W, "Name", "Time", "Progress", "Try", "CPU%", "GPU%", "Rate", "Mem", "ID", "Command")


JOB_HEAD = job_head()


def styled(segments, width, base=""):
    """Join (style, text) segments, clipped to width columns. With base (the selection highlight) the
    background is re-applied after every reset and the row is padded to the full width."""
    out, room = [], width
    for style, text in segments:
        if room <= 0:
            break
        text = text[:room]
        room -= len(text)
        out.append("%s%s%s%s" % (base, style, text, RESET) if style or base else text)
    if base and room > 0:
        out.append(base + " " * room + RESET)
    return "".join(out)


def colors():
    return OUT.isatty() and "NO_COLOR" not in os.environ


def paint(text, style):
    return style + text + RESET if style and colors() else text


def out(segments):
    """Print a row: themed on a terminal, plain text in a pipe."""
    print(styled(segments, 10 ** 6) if colors() else "".join(t for _, t in segments).rstrip())


def fmt_dur(s, q=5):
    s = int(max(0, s or 0)) // q * q  # quantize to 5s so displays advance every 5s; limits pass q=1
    if s < 60:
        return "%ds" % s
    if s < 3600:
        return "%dm %02ds" % (s // 60, s % 60)
    if s < 86400:
        return "%dh %02dm" % (s // 3600, s % 3600 // 60)
    return "%dd %02dh" % (s // 86400, s % 86400 // 3600)


def fmt_si(v):
    """A number with an SI prefix, three significant digits: 950, 12.4k, 1.00M, 3.2e+20 past P."""
    for f, p in ((1e15, "P"), (1e12, "T"), (1e9, "G"), (1e6, "M"), (1e3, "k"), (1, "")):
        if abs(v) >= f * 0.9995 or f == 1:
            x = v / f
            return ("%.0f" if abs(x) >= 99.95 else "%.1f" if abs(x) >= 9.995 else "%.2f" if x else "%.0f") % x + p


def fmt_rate(v, unit=None):
    """12.4k tok/s; 12.4k/s without a unit."""
    return fmt_si(v) + (" %s/s" % unit if unit else "/s")


def fmt_si4(v):
    """A non-negative number in at most 4 characters with an SI prefix: 0.25 9.5 950 9.5k 12k 120k 1.2M; 999P past P."""
    for f, p in ((1, ""), (1e3, "k"), (1e6, "M"), (1e9, "G"), (1e12, "T"), (1e15, "P")):
        x = v / f
        if p == "" and x < 0.995:
            return ("%.2f" % x).lstrip("0") if x >= 0.005 else "0"
        if x < 9.95:
            return "%.1f%s" % (x, p)
        if x < 999.5 if not p else x < 999.5 and len("%.0f%s" % (x, p)) <= 4:
            return "%.0f%s" % (x, p)
    return "999P"


def job_rate(j):
    """What the Rate column shows (per second, unit in show/detail): the current rate while the job runs, the average
    once it is over, in 4 characters (12k); None if it counts nothing."""
    v = j.get("rate") if j["state"] == "running" else j.get("rate_avg")
    return None if v is None else fmt_si4(max(0.0, v))


def fmt_short(s):
    """A compact duration for narrow columns: 45s 14m 3h05 2d04."""
    s = int(max(0, s))
    return "%ds" % s if s < 60 else "%dm" % (s // 60) if s < 3600 else "%dh%02d" % (s // 3600, s % 3600 // 60) if s < 86400 \
        else "%dd%02d" % (s // 86400, s % 86400 // 3600)


def job_progress(j):
    """(fraction done, seconds left) from the job's last checkpoint; either may be None.
    The ETA extrapolates the rate up to that checkpoint (host clock throughout)."""
    done, total, _ = parse_progress(j.get("progress"))
    if done is None:
        return None, None
    f, left = min(1.0, done / total), None
    started, beat = j.get("started"), j.get("beat")
    active = (beat or 0) - (started or 0) - (j.get("paused_s") or 0)  # running time up to the checkpoint (pauses before it, roughly)
    if j["state"] == "running" and 0 < f and started and beat and active > 0:
        left = max(0.0, active * (1 - f) / f - (j["now"] - beat))
    return f, left


def clean(s):
    s = (s or "").replace("\t", "    ")
    return "".join(c if c.isprintable() else " " for c in s)


def load_hosts(db):
    return [dict(r, s=json.loads(r["status"] or "{}")) for r in db.execute("SELECT * FROM hosts ORDER BY name")]


_jcache = {}  # job id -> (stored blob, decoded payload)


def _blob(r):
    if _jcache.get(r["id"], (None,))[0] != r["j"]:
        _jcache[r["id"]] = (r["j"], unpack(r["j"]))
    return _jcache[r["id"]][1]


def job_row(r, blob):
    """A server jobs row as the tables use it: the job's payload plus the row's own columns."""
    j = dict(blob)
    j.update(id=r["id"], host=r["host"], state=r["state"], prio=r["prio"], sent=r["sent"], cancel=r["cancel"],
             stage=json.loads(r["stage"]) if r["stage"] else None, parents=json.loads(r["parents"]) if r["parents"] else [])
    return j


def host_clocks(hosts):
    """(clock skew per host, live usage per host and job): what job_times needs from the hosts table."""
    return {h["name"]: h["s"].get("skew", 0) for h in hosts}, {h["name"]: h["s"].get("jobs") or {} for h in hosts}


def job_times(j, clocks):
    """Fill j's time-dependent fields (now, t, waiting, live cpu_pct/rss_mb); returns j.
    A run counts from this attempt's start, minus time spent paused; a waiting job shows how long it has
    been waiting (since submit, or since its previous attempt ended), rendered in brackets."""
    skew, live = clocks
    j["now"] = now = time.time() + skew.get(j["host"], 0)  # the host's clock, like started/ended/beat
    started, paused_s = j.get("started"), j.get("paused_s") or 0
    if j["state"] in ("running", "paused"):
        j["t"] = (j.get("paused_at") or now if j["state"] == "paused" else now) - (started or now) - paused_s
        v = list(live.get(j["host"], {}).get(j["id"]) or ()) + [None] * 3  # hosts before GPU% send two values
        j["cpu_pct"], j["rss_mb"], j["gpu_pct"] = v[:3]
    elif j["state"] in TERMINAL and started:
        j["t"] = (j.get("ended") or started) - started - paused_s
    elif j["state"] in TERMINAL:  # ended before it ever ran (cancelled while waiting)
        j["t"], j["waiting"] = (j.get("ended") or j["created"]) - j["created"], True
    else:
        j["t"], j["waiting"] = (now - j["ended"] if j.get("attempt") and j.get("ended") else time.time() - j["created"]), True
    return j


def job_rank(j):
    """Table order: running, then waiting by priority, then finished most-recent-first; the id breaks ties.
    Only fields that change with the row (state, prio, created, ended), so a cached rank stays valid."""
    if j["state"] in TERMINAL:
        return (2, -(j.get("ended") or j["created"]), 0, j["id"])
    return (0 if j["state"] in ("running", "paused") else 1, -j["prio"], j["created"], j["id"])


TREE_DEPTH = 4  # levels of tree prefix drawn before a deep chain is cut to "…" (at most 12 columns: a name keeps 6 of NAME_W)


def tree_order(jobs):
    """Lay out dependencies as a tree in the rows: each job with parents moves right under its first parent in the list
    that is in the same section (both unfinished or both finished: a running child never sinks among finished jobs), its
    siblings in the list's own order. Sets j["tree"] (the '├─ ' / '└─ ' prefix, '' for a root) and j["tree_w"] (the widest
    prefix in the list: Name widens by it, so names are never cut) on every job; returns the new order. A job whose
    parents are not in the list (finished and hidden, filtered out) stays where it was."""
    if not any(j.get("parents") for j in jobs):
        for j in jobs:
            j["tree"], j["tree_w"] = "", 0
        return jobs
    ids = {j["id"]: j for j in jobs}
    fin = lambda j: j["state"] in TERMINAL
    kids, attached = {}, set()
    for j in jobs:
        p = next((p for p in j.get("parents") or () if p in ids and p != j["id"] and fin(ids[p]) == fin(j)), None)
        if p:
            kids.setdefault(p, []).append(j)
            attached.add(j["id"])
    out = []
    for root in jobs:
        if root["id"] in attached:
            continue
        stack = [(root, "", True, 0)]  # iterative: a 1000-step pipeline must not hit the recursion limit
        while stack:
            j, prefix, last, depth = stack.pop()  # prefix: one '│  ' or '   ' per ancestor below the root
            cap = 3 * (TREE_DEPTH - 1)  # ancestors' part: with '└─ ' and 4 letters of name it fits NAME_MAX (the prefix widens the column)
            if len(prefix) > cap:  # deep chains: keep the last levels, say the rest was cut
                prefix = "…" + prefix[1 - cap:]
            j["tree"] = prefix + ("└─ " if last else "├─ ") if depth else ""
            out.append(j)
            cs = kids.get(j["id"], [])
            sub = prefix + ("   " if last else "│  ") if depth else ""
            for i in range(len(cs) - 1, -1, -1):  # reversed onto the stack: popped in list order
                stack.append((cs[i], sub, i == len(cs) - 1, depth + 1))
    w = max(len(j["tree"]) for j in out)
    for j in out:
        j["tree_w"] = w
    return out


def load_jobs(db, hosts):
    clocks = host_clocks(hosts)
    return sorted((job_times(job_row(r, _blob(r)), clocks) for r in db.execute("SELECT * FROM jobs")), key=job_rank)


class JobList:
    """The dashboard's jobs, kept between frames in load_jobs order. A frame re-reads only the rows whose rev
    moved (usually none) and refreshes times only for the rows it draws, so its cost does not grow with the
    jobs ever run. Few changes are moved into place; many (the first load) are sorted once."""
    BULK = 256  # changed rows at which re-sorting everything beats moving each row

    def __init__(self):
        self.rev, self.by_id, self.counts, self.tree = -1, {}, {}, None
        self.keys, self.jobs, self.texts = [], [], []  # aligned: rank, job, lowercase search text
        self.found = None  # the last search: dict(rev, query, hide, pairs, matches, at)

    @staticmethod
    def search_text(j):
        return ("%s %s %s %s %s %s" % (j["state"], j["host"] or "(any)", j["id"], j.get("name") or "", j["cmd"], j.get("owner") or "")).lower()

    def refresh(self, db, clocks):
        rows = db.execute("SELECT * FROM jobs WHERE rev>? ORDER BY rev", (self.rev,)).fetchall()
        if not rows:
            return False
        bulk = len(rows) >= self.BULK
        for r in rows:
            j = job_times(job_row(r, unpack(r["j"])), clocks)
            old = self.by_id.get(j["id"])
            if old is not None:
                self.counts[old["state"]] -= 1
                if not bulk and not self._take(old):
                    bulk = True  # not where its rank says: rebuild rather than guess
            self.by_id[j["id"]] = j
            self.counts[j["state"]] = self.counts.get(j["state"], 0) + 1
            if not bulk:
                k = job_rank(j)
                i = bisect.bisect_left(self.keys, k)
                self.keys.insert(i, k)
                self.jobs.insert(i, j)
                self.texts.insert(i, self.search_text(j))
            self.rev = max(self.rev, r["rev"])
        if bulk:
            self.jobs = sorted(self.by_id.values(), key=job_rank)
            self.keys = [job_rank(j) for j in self.jobs]
            self.texts = [self.search_text(j) for j in self.jobs]
        self.found = None
        return True

    def _take(self, old):
        i = bisect.bisect_left(self.keys, job_rank(old))
        if i < len(self.jobs) and self.jobs[i] is old:
            del self.keys[i], self.jobs[i], self.texts[i]
            return True
        return False

    def shown(self, query, hide):
        """shown_flat() laid out as a dependency tree (tree_order), recomputed only when rows, query or hide changed."""
        t = self.tree
        if t and t["rev"] == self.rev and t["query"] == query and t["hide"] == hide:  # the same rows, so the same tree
            return t["out"]
        rows = self.shown_flat(query, hide)
        out = tree_order(rows)
        self.tree = dict(rev=self.rev, query=query, hide=hide, out=out,
                         at=None if out is rows else {x["id"]: n for n, x in enumerate(out)})
        return out

    def shown_flat(self, query, hide):
        """The rows the table lists: all, or the unfinished ones (a prefix: they rank first), filtered by every
        word of query. A search that only grows filters the previous matches."""
        n = bisect.bisect_left(self.keys, (2,)) if hide else len(self.jobs)
        q = query.lower()
        words = q.split()
        if not words:
            return self.jobs[:n] if hide else self.jobs
        f = self.found
        if f and f["rev"] == self.rev and f["hide"] == hide and f["query"] == q:
            return f["matches"]
        if f and f["rev"] == self.rev and f["hide"] == hide and q.startswith(f["query"]):
            pairs = f["pairs"]  # every match of the longer query matched the shorter one
        else:
            pairs = zip(self.jobs[:n], self.texts[:n]) if hide else zip(self.jobs, self.texts)
        for w in words:  # plain passes over (job, text) pairs: about 30 ns a row
            pairs = [p for p in pairs if w in p[1]]
        self.found = dict(rev=self.rev, query=q, hide=hide, pairs=pairs, matches=[p[0] for p in pairs], at=None)
        return self.found["matches"]

    def position(self, shown, jid):
        """Index of job jid in a list shown() returned, or None."""
        j = self.by_id.get(jid)
        if j is None:
            return None
        t = self.tree
        if t and t["out"] is shown and t["at"] is not None:  # rows reordered into a tree: rank no longer says where
            return t["at"].get(jid)
        i = bisect.bisect_left(self.keys, job_rank(j))  # unfiltered and unfinished-only lists share this order
        if i < len(shown) and shown[i] is j:
            return i
        f = self.found
        if f is None or f["matches"] is not shown:
            return next((n for n, x in enumerate(shown) if x is j), None)
        if f["at"] is None:
            f["at"] = {x["id"]: n for n, x in enumerate(shown)}
        return f["at"].get(jid)


def state_seg(j):
    style, glyph = STATE_STYLE.get(j["state"], (BOLD_RED, "●"))
    return style, ("%s %s%s" % (glyph, j["state"], "…" if j["cancel"] and j["state"] not in TERMINAL else "")).ljust(11)


def host_segs(h, gpu_w=3):
    s, c = h["s"], h["s"].get("counts", {})
    state = (BOLD_RED, "● down") if h["err"] else (GREEN, "✓ up") if h["seen"] else (DIM, "◌ new")
    mem = "%s/%dG" % ("?" if s.get("mem_avail_mb") is None else "%d" % (s["mem_avail_mb"] >> 10), s["mem_total_mb"] >> 10) if s.get("mem_total_mb") else "-"
    gpu = gpu_cell(s.get("gpus") or [])
    run, que = c.get("running", 0), c.get("queued", 0)
    used, res = s.get("mem_used_mb"), s.get("mem_reserved_mb")
    job_mem = "-" if used is None else "%.1f/%.1fG" % (used / 1024, res / 1024) if res is not None else "%.1f/?G" % (used / 1024)
    over_mem = used is not None and res is not None and used > res
    hot_cpu = s.get("cpu_pct") is not None and s["cpu_pct"] > 100
    dfree = s.get("disk_free") or {}
    dg = lambda g: "%.fT" % (g / 1024) if g >= 10000 else "%.f" % g if g >= 10 else "%.1f" % g  # <= 4 chars
    low_disk = any(g < DISK_MIN_GB for g in dfree.values())
    disk = " ".join(dg(dfree[p]) + c for p, c in (("~", "~"), ("/tmp", "t")) if p in dfree)
    warnings = s.get("warnings") or []
    notes = h["err"] or "; ".join(n for n in (
        "agent down" if s and not s.get("agent") else "",
        "v%s, server is v%s: run tshed install" % (s.get("version"), VERSION) if s and s.get("version") != VERSION else "",
        "SMT paired" if (s.get("topology") or {}).get("pair") else "",
        ", ".join(n for n in (battery_note(s), power_note(s)) if n),
        *warnings) if n)
    return [(HOST, "%-12s" % h["name"][:12]), ("", "  "), (state[0], "%-7s" % state[1]),
            ("", " %5s" % ("%.1f" % s["load"] if s else "-")),
            (BOLD_RED if hot_cpu else "", " %5s  " % ("%d%%" % s["cpu_pct"] if s and s.get("cpu_pct") is not None else "-")),
            (NUM, "%7s" % ("%d/%d" % (s["free"], s["cores"]) if s else "-")),
            ("", "  %10s  " % mem), (BOLD_RED if over_mem else "", "%9s  " % job_mem),
            (BOLD_RED if low_disk else "", "%11s  " % disk),
            ("", "%-*s " % (gpu_w, gpu)), (GREEN if run else DIM, "%4d" % run), ("", " "), (YELLOW if que else DIM, "%4d" % que),
            (DIM, "  %6s  " % (fmt_dur(time.time() - h["seen"]) if h["seen"] else "never")),
            ("", "%6s  " % ("%.1fGHz" % s["cpu_ghz"] if s.get("cpu_ghz") is not None else "-")),
            (BOLD_RED if h["err"] else YELLOW, clean(notes))]


def battery_note(s):
    """'battery 70%, 1hr 3min' for a laptop running on its battery (the time left is the host OS's estimate, left out
    while it has none); '' on mains and on hosts without a battery."""
    b = s.get("battery")
    if not b or not b.get("on_battery"):
        return ""
    eta = b.get("eta_min")
    left = "" if not eta else ", " + ("%dhr %dmin" % divmod(eta, 60) if eta >= 60 else "%dmin" % eta)
    return "battery %d%%%s" % (b["pct"], left)


def power_note(s):
    """Host draw for Notes: '310W' when it covers the CPU or the whole machine, else what it covers ('gpu 239W')."""
    parts, w = s.get("power_parts"), s.get("power_w")
    if w is None:
        return ""
    return "gpu %.0fW" % w if parts and set(parts) == {"gpu"} else "%.0fW" % w


def gpu_cell(gpus):
    """The host row's GPU cell, one line: each GPU's utilization and memory used/total, in index order.
    One GPU also shows its index ('88% 9.1/12G :0'); several are separated by '|' ('88% 9.1/12G | 0% 0.3/24G')."""
    if not gpus:
        return "-"
    gb = lambda v: "%.1f" % v if v < 10 else "%.f" % v
    one = lambda g: ("?" if g.get("util") is None else "%d" % g["util"]) + "%" + (
        " %s/%sG" % ("?" if g.get("mem_used") is None else gb(g["mem_used"] / 1024), gb(g["mem_total"] / 1024))
        if g.get("mem_total") else "")
    gpus = sorted(gpus, key=lambda g: g.get("index") if g.get("index") is not None else 1 << 30)
    if len(gpus) == 1:
        idx = gpus[0].get("index")
        return one(gpus[0]) + (" :%d" % idx if idx is not None else "")
    return " | ".join(map(one, gpus))


def gpu_width(hosts):
    """The GPU column fits the widest cell in the table (several GPUs need more than one)."""
    return max([len("GPU")] + [len(gpu_cell(h["s"].get("gpus") or [])) for h in hosts])


def fmt_mem(used, limit):
    """Usage against the -m limit in one unit, picked by the larger value: '32/64M', '0.3/3.2G';
    just '324M' / '3.2G' without a limit."""
    if used is None:
        return "-"
    if max(used, limit or 0) < 1024:
        return "%d/%dM" % (used, limit) if limit else "%dM" % used
    g = lambda mb: ("%.1f" % (mb / 1024)).removesuffix(".0")
    return "%s/%sG" % (g(used), g(limit)) if limit else g(used) + "G"


def fmt_share(v):
    """A GPU claim, short: 2, 1, .25, 1.5 (a two-GPU job fitted below two whole GPUs)."""
    return ("%.2f" % v).rstrip("0").rstrip(".").removeprefix("0") or "0"


def job_claims(j):
    """What a job claims now: (cores, GPU share summed over its GPUs or None, RAM MB or None). A running job's claims
    may have been fitted to its use; otherwise they are what it asked for."""
    live = j["state"] in ("running", "paused")
    gpu = json.loads(j["gpu"]) if live and j.get("gpu") else None
    cores = len(parse_cores(j["cores"])) if j["state"] == "running" and j.get("cores") else j.get("cpus") or 1
    return (cores, sum(x[1] for x in gpu) if gpu else j.get("gpus") or None,
            j.get("mem_claim") if live and j.get("mem_claim") else j.get("mem_mb") or None)


def gpu_desc(j):
    """'0 30% 2.1G, 1 100% 24G' for a job holding GPUs, '0.25 (6G each)' for one asking, '' for neither."""
    if j["state"] in ("running", "paused") and j.get("gpu"):
        return ", ".join("%d %d%% %s" % (g, round(100 * share), fmt_mem(vram, 0)) for g, share, vram in json.loads(j["gpu"]))
    if j.get("gpus"):
        return fmt_share(j["gpus"]) + (" (%s each)" % fmt_mem(j["vram_mb"], 0) if j.get("vram_mb") else "")
    return ""


def history_start(jobs):
    """Where the finished jobs (the ones H hides) begin in an ordered job list, for the blank line between them and
    the active ones; None when the list is all one or the other."""
    i = len(jobs)
    while i and jobs[i - 1]["state"] in TERMINAL:
        i -= 1
    return i if 0 < i < len(jobs) else None


def window_rows(n, top, room, split):
    """The job list's visible rows from `top`: job indexes, None for the blank line before `split` (history_start)
    when it falls inside the window (not as its first row), at most `room` rows."""
    rows, i = [], top
    while len(rows) < room and i < n:
        if i == split and rows:
            rows.append(None)
            if len(rows) == room:
                break
        rows.append(i)
        i += 1
    return rows


def job_segs(j):
    """Running jobs show live CPU% (of their assigned cores), GPU% (of their GPU share; amber above it: shares are not
    enforced) and RSS; finished ones their peak RSS. CPU, GPU and Mem's limit are the claims: what it asked for, or
    what a running job was fitted to."""
    pct, gpct = j.get("cpu_pct"), j.get("gpu_pct") if j["state"] == "running" else None
    used = j.get("rss_mb") if j["state"] in ("running", "paused") else j.get("peak_mb") or None if j["state"] in TERMINAL else None
    over = used is not None and j.get("mem_mb") and used > 0.9 * j["mem_mb"]
    cores, gpus, mem = job_claims(j)
    fit = lambda now, asked: YELLOW if now != asked else NUM  # fitted below what was asked
    segs = [state_seg(j), (fit(cores, j.get("cpus") or 1), " %3d" % cores),
            (fit(gpus, j.get("gpus") or None), " %4s" % (fmt_share(gpus) if gpus else "-")),
            (NUM, " %4d" % j["prio"]), ("", "  "), (HOST, "%-12s" % (j["host"] or "(any)")[:12]),
            ("", "  "), *name_segs(j), ("", "  %9s  " % ("(%s)" % fmt_dur(j["t"]) if j.get("waiting") else fmt_dur(j["t"]))), progress_seg(j), ("", "  "),
            (DIM, "%5s" % ("%d/%d" % (j.get("attempt") or 0, (j.get("retries") or 0) + 1))),
            (BOLD_RED if pct is not None and pct > 105 else "", "  %4s" % ("-" if pct is None else "%d%%" % round(pct))),
            (YELLOW if gpct is not None and gpct > 105 else "", "  %4s" % ("-" if gpct is None else "%d%%" % round(gpct))),
            ("", "  "), (DIM if job_rate(j) is None else "", "%4s" % (job_rate(j) or "-")),
            (BOLD_RED if over else "", "  %11s" % fmt_mem(used, mem)),
            ("", "  %-8s" % j["id"]), ("", "  " + clean(j["cmd"]))]
    if j["state"] == "queued":
        segs = [(DIM, t) for _, t in segs]
    elif j["state"] in TERMINAL and j["state"] != "done":
        segs = segs[:1] + [(DIM, t) for _, t in segs[1:]]
    elif j["state"] == "done":
        segs = [(DIM, t) for _, t in segs]
    return segs


def name_segs(j):
    """The Name column: the dependency tree's prefix (tree_order), then the whole name; the column is as wide as
    NAME_W wide in every row, so the prefix takes room from the name, which is cut to fit."""
    tree = j.get("tree") or ""
    room = NAME_W - len(tree)
    return [(DIM, tree), ("", "%-*s" % (room, clean(j.get("name") or "-")[:room]))]


def progress_seg(j):
    """The Progress column: percent done and, while running, the ETA; amber when the ETA overruns the timeout."""
    f, left = job_progress(j)
    if f is None:
        return DIM, "%9s" % "-"
    late = left is not None and j.get("timeout") and j["t"] + left > j["timeout"]
    return YELLOW if late else "", "%9s" % ("%d%%" % (100 * f) + (" " + fmt_short(left) if left is not None else ""))


def stage_segs(j):
    """Code / files / results of a job that uses --git, --push or --pull; [] otherwise."""
    st = j.get("stage")
    if not st:
        return []
    segs, g = [], st.get("git")
    if g:
        segs += [("", "Code: "), (BOLD, "%s@%s" % (os.path.basename(g["repo"]), g["sha"][:8])),
                 (YELLOW if g["dirty"] else DIM, " +uncommitted" if g["dirty"] else " clean"),
                 (DIM, "%s%s   " % (" on " + g["branch"] if g.get("branch") else "", " (base %s)" % g["base"][:8] if g["dirty"] and g.get("base") else ""))]
    if st.get("push"):
        segs += [("", "Push: "), ("", ", ".join(os.path.basename(x) + ("/" if isdir else "") + (" → " + d if d != os.path.basename(x) else "")
                                              for x, d, isdir in st["push"])), ("", "   ")]
    if g or st.get("push"):
        segs.append((BOLD_RED, "staging failed: %s   " % st["err"]) if st.get("err") else
                    (DIM, "work dir cleaned   ") if st.get("cleaned") else
                    (BOLD_RED, "clean failed: %s   " % st["clean_err"]) if st.get("clean_err") else
                    (GREEN, "staged on %s%s   " % (st["staged"], " (kept)" if st.get("keep") else "")) if st.get("staged") else (DIM, "not staged yet   "))
    if st.get("pull"):
        segs += [("", "Pull: "), ("", ", ".join("%s → %s" % (x, d.replace(os.path.expanduser("~"), "~")) for x, d in st["pull"]))]
        segs.append((BOLD_RED, "   pull failed: %s" % st["pull_err"]) if st.get("pull_err") else
                    (GREEN, "   pulled %s ago" % fmt_dur(time.time() - st["pulled"], 1)) if st.get("pulled") else
                    (DIM, "   when it ends (%s)" % ",".join(st.get("pull_on", ()))))
    return segs


def rate_segs(j):
    """Count and rate of a job that reports --count; [] otherwise."""
    if j.get("cnt") is None:
        return []
    unit = j.get("cnt_unit")
    segs = [("", "   Count: "), (NUM, fmt_si(j["cnt"]) + (" " + unit if unit else ""))]
    if j.get("rate") is not None and j["state"] == "running":
        segs += [("", "   Rate: "), (NUM, fmt_rate(j["rate"], unit))]
    if j.get("rate_avg") is not None:
        segs += [("", "   Avg: "), (NUM, fmt_rate(j["rate_avg"], unit))]
    return segs


def progress_segs(j):
    """The checkpoint line of `show` and the detail view; empty for jobs that use none of it."""
    if not (j.get("progress") or j.get("expect") or j.get("stall") or j.get("stall_off") or j.get("cnt") is not None):
        return []
    f, left = job_progress(j)
    stall = j.get("stall")
    if j.get("stall_off"):
        stall = "off (toggled)"
    elif stall:
        stall = fmt_dur(stall, 1)
    elif stall is None and j.get("expect"):
        stall = "%s (a quarter of expect, at least 20m)" % fmt_dur(stall_limit(j), 1)
    else:
        stall = "-"
    ago = j["now"] - j["beat"] if j["state"] in ("running", "paused") and j.get("beat") else None
    return [("", "Progress: "), (BOLD, clean(j.get("progress") or "-")),
            *([("", "   Done: "), (NUM, "%d%%" % (100 * f))] if f is not None else []),
            *([("", "   ETA: "), (progress_seg(j)[0], fmt_dur(left))] if left is not None else []),
            *([(DIM, "   (updated %s ago)" % fmt_dur(ago))] if ago is not None else []),
            *rate_segs(j),
            ("", "   Expect: %s   Stall after: %s" % (fmt_dur(j["expect"], 1) if j.get("expect") else "-", stall))]


def meta_segs(j):
    """The one-line summary of a job used by `show` and the detail view."""
    lim = lambda k, f: f(j[k]) if j.get(k) else "-"
    cores, _, mem = job_claims(j)
    live = j["state"] == "running"  # fitted claims: shown against what was asked
    return [("", "State: "), state_seg(j), ("", "  Prio: "), (NUM, str(j["prio"])),
            ("", "   Try: %d/%d" % (j.get("attempt") or 0, (j.get("retries") or 0) + 1)),
            ("", "   Cores: "), (NUM, "%s" % (j.get("cores") or j.get("cpus") or "-")),
            *([(YELLOW, " (asked %d)" % j["cpus"])] if live and cores < (j.get("cpus") or 1) else []),
            *([("", "   GPU: "), (NUM, gpu_desc(j))] if gpu_desc(j) else []),
            *([("", "   RAM claim: "), (YELLOW, "%s (asked %s)" % (fmt_mem(mem, 0), fmt_mem(j["mem_mb"], 0)))] if live and mem != (j.get("mem_mb") or None) else []),
            ("", "   Mem peak: %s%s" % (lim("peak_mb", lambda v: "%dM" % v), " of %dM" % j["mem_mb"] if j.get("mem_mb") else "")),
            *([("", "   CPU%%: %s%s   Mem: %s" % ("-" if j.get("cpu_pct") is None else "%d%%" % round(j["cpu_pct"]),
                                                "   GPU%%: %s" % ("-" if j.get("gpu_pct") is None else "%d%% of its %s" % (
                                                    round(j["gpu_pct"]), "share" if j.get("gpu") else "GPU"))
                                                if j.get("gpu") or j.get("gpu_pct") is not None else "", fmt_mem(j.get("rss_mb"), j.get("mem_mb"))))] if j["state"] == "running" else []),
            ("", "   Timeout: %s" % lim("timeout", lambda v: fmt_dur(v, 1))), ("", "   rc: "),
            (GREEN if j.get("rc") == 0 else BOLD_RED if j.get("rc") else DIM, "-" if j.get("rc") is None else str(j["rc"])),
            ("", "   %s: %s" % ("Waiting" if j.get("waiting") else "Ran", "(%s)" % fmt_dur(j["t"]) if j.get("waiting") else fmt_dur(j["t"]))),
            *([(YELLOW, "   Paused: %s%s" % (fmt_dur((j.get("paused_s") or 0) + (j["now"] - j["paused_at"] if j["state"] == "paused" and j.get("paused_at") else 0), 1),
                                           " (now)" if j["state"] == "paused" else " in total"))] if j.get("paused_s") or j["state"] == "paused" else [])]


def show(j, log):
    t = lambda k: time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(j[k])) if j.get(k) else "-"
    out([("", "Job: "), (BOLD_CYAN, j["id"]), ("", "   Name: "), (BOLD, clean(j.get("name") or "-")), ("", "   Host: "), (BOLD_CYAN, j["host"] or "(any)")])
    out(meta_segs(j))
    if progress_segs(j):
        out(progress_segs(j))
    if stage_segs(j):
        out(stage_segs(j))
    if deps_segs(j):
        out(deps_segs(j))
    if owner_segs(j):
        out(owner_segs(j))
    out([("", "Cmd: "), (BOLD, j["cmd"])])
    out([(DIM, "cwd %s   env %s   retry on %s   created %s   started %s   ended %s" % (
        j.get("cwd") or "~", j.get("env") if j.get("env") not in (None, "", "{}", {}) else "-", j.get("retry_on"), t("created"), t("started"), t("ended")))])
    if log:
        out([(DIM, "─" * 60)])
        sys.stdout.write(log if log.endswith("\n") else log + "\n")


def where_lines(w):
    """`tshed where` / the dashboard's W view: one segment list per line."""
    if w["state"] != "running":
        return [[(DIM, "not running (%s): no processes to show" % w["state"])]]
    L = [[(BOLD, "%-8s %-5s %11s  %s" % ("PID", "STAT", "ELAPSED", "COMMAND"))]]
    pad = " " * 28
    for r in w["procs"]:
        L.append([(NUM, "%-8d" % r["pid"]), ("", " %-5s %11s  " % (r["stat"][:5], r["etime"])),
                  ("", "  " * r["depth"] + ("└ " if r["depth"] else "")), (BOLD if not r["depth"] else "", clean(r["cmd"].replace("\\012", " ")))])
        ind = pad + "  " * r["depth"] + ("  " if r["depth"] else "")
        if r.get("line"):
            L.append([("", ind), (DIM, "at "), (HOST, "%s:%d" % (os.path.basename(r["script"]), r["line"])), ("", "  "),
                      (BOLD, clean(r["text"])[:120])])
        t = r.get("trace")
        if t:
            f_path, _, f_line = t["at"].rpartition(":")
            L.append([("", ind), (DIM, "traced "), (HOST, clean(os.path.basename(f_path) + ":" + f_line)),
                      *([(DIM, " in "), ("", " ← ".join(t["funcs"]))] if t["funcs"] else []), ("", "  "), (BOLD, clean(t["cmd"])[:160]),
                      (DIM, "   (%s ago)" % fmt_dur(t["age"], 1))])
    if not w["procs"]:
        L.append([(DIM, "(no processes found: the job may be exiting)")])
    for pid, dump in sorted(w["pyspy"].items(), key=lambda kv: int(kv[0])):
        L.append([(BOLD, "py-spy dump of %s:" % pid)])
        L += [[("", "  " + clean(l))] for l in dump.splitlines()]
    if w.get("pyspy_skipped"):
        L.append([(DIM, "(%d more python processes not dumped)" % w["pyspy_skipped"])])
    if w.get("pyspy_missing"):
        L.append([(DIM, "python stacks: install py-spy on the host (pip install py-spy); Linux may need sudo or kernel.yama.ptrace_scope=0")])
    if any(r.get("line") for r in w["procs"]):
        L.append([(DIM, "at = the line where the running command ends: exact for top-level commands, the block's last line "
                        "inside a loop or function" + ("" if w["trace_lines"] else "; exact lines: submit with --trace-lines"))])
    return L


ALT_ON = "\x1b[?1049h\x1b[?25l\x1b[?1000h\x1b[?1006h"   # alternate screen, hide cursor, SGR mouse
ALT_OFF = "\x1b[0m\x1b[?1000l\x1b[?1006l\x1b[?25h\x1b[?1049l"
KEYS_UP, KEYS_DOWN = ("\x1b[A", "\x1bOA", "\x10"), ("\x1b[B", "\x1bOB", "\x0e")
KEYS_PGUP, KEYS_PGDN = ("\x1b[5~", "\x1b[1;5A", "\x1b[1;2A"), ("\x1b[6~", "\x1b[1;5B", "\x1b[1;2B")
KEYS_LEFT, KEYS_RIGHT = ("\x1b[D", "\x1bOD"), ("\x1b[C", "\x1bOC")
PAGE = 10


def clipboard(text):
    """Put text on the clipboard: the local tool when this is a local session, else OSC 52, which the
    terminal itself handles (works over ssh; tmux needs set-clipboard on). Returns what was used."""
    if not os.environ.get("SSH_TTY"):
        for argv, need in ((["pbcopy"], None), (["wl-copy"], "WAYLAND_DISPLAY"), (["xclip", "-selection", "clipboard"], "DISPLAY"),
                           (["xsel", "-bi"], "DISPLAY")):
            if shutil.which(argv[0]) and (not need or os.environ.get(need)):
                try:
                    subprocess.run(argv, input=text.encode(), timeout=5, check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
                    return argv[0]
                except (OSError, subprocess.SubprocessError):
                    pass
    import base64
    OUT.write("\x1b]52;c;%s\x07" % base64.b64encode(text.encode()).decode())
    OUT.flush()
    return "the terminal (OSC 52)"


LOG_CACHE = 64  # job logs the dashboard keeps after fetching them
PREFETCH_AFTER = 0.25  # s the cursor rests on a job before its log is fetched, so → shows it at once


def tui(interval):
    """The dashboard, after gitss: alternate screen, synchronized double-buffered frames, type-to-filter,
    capital command keys, SGR mouse. It is also a full server loop (delivery, ingest, callbacks)."""
    import re, select, termios, tty
    fd = sys.stdin.fileno()
    saved = termios.tcgetattr(fd)
    db = sdb()
    apply_theme(paint_bg=True)
    themes = theme_names()
    st: dict = dict(sel=0, top=0, query="", hide=False, detail=None, scroll=None, msg=("", ""), prompt=None, rest=(None, 0.0),
                    fetching=False, fetched=0, synced=0, row0=0, rows=0, vis=[], syncing=False, where=None, marks=set())
    wake, stop = threading.Event(), threading.Event()
    logs: dict = {}  # job id -> (its state when fetched, None = refetch; log text), most recent last
    redraw_r, redraw_w = os.pipe()  # background results wake the screen loop, which otherwise waits on keys
    os.set_blocking(redraw_r, False)
    os.set_blocking(redraw_w, False)

    def repaint():
        with contextlib.suppress(OSError):  # full: a redraw is already due
            os.write(redraw_w, b".")

    def say(text, style=""):
        st["msg"] = (style, clean(str(text)))

    def syncer():
        while not stop.is_set():
            st["syncing"] = True
            try:
                sync_all()
                pull_due_bg()
                st["synced"] = time.time()
                repaint()
                if st["msg"][1].startswith("sync: "):
                    say("")
            except Exception as e:
                say("sync: %s" % e, BOLD_RED)
            st["syncing"] = False
            wake.wait(interval)
            wake.clear()

    def screen(on):
        OUT.write(ALT_ON if on else ALT_OFF)
        OUT.flush()
        tty.setcbreak(fd) if on else termios.tcsetattr(fd, termios.TCSADRAIN, saved)

    key_buf = []

    def get_key(timeout):  # one key per call, even when several arrive in one read (paste, key repeat)
        if not key_buf:
            ready = select.select([fd, redraw_r], [], [], timeout)[0]
            if redraw_r in ready:
                with contextlib.suppress(OSError):
                    os.read(redraw_r, 4096)
            if fd not in ready:
                return ""
            s = os.read(fd, 1024).decode("utf-8", "ignore")
            while s == "\x1b" and select.select([fd], [], [], 0.02)[0]:
                s += os.read(fd, 1024).decode("utf-8", "ignore")
            key_buf.extend(re.findall(r"\x1b(?:\[[0-9;?<]*[A-Za-z~]|O[A-Z])?|.", s, re.S))
        return key_buf.pop(0) if key_buf else ""

    def background(fn, *args):
        def go():
            try:
                with contextlib.closing(sdb()) as tdb:
                    fn(tdb, *args)
            except Exception as e:
                say(e, BOLD_RED)
            wake.set()
            repaint()
        threading.Thread(target=go, daemon=True).start()

    def fetch_log(j, dest):
        try:
            text = json.loads(remote(dest, ["rpc"], json.dumps(dict(logs=dict(id=j["id"], bytes=200000))), timeout=20))["logs"]
        except Exception as e:
            logs[j["id"]] = (None, (j.get("tail") or "") + "\n[live log unavailable: %s]" % e)  # None: try again
        else:
            logs.pop(j["id"], None)
            logs[j["id"]] = (j["state"], text)
            while len(logs) > LOG_CACHE:
                logs.pop(next(iter(logs)))
        st.update(fetching=False, fetched=time.time())
        repaint()

    def fetch_where(j, dest):  # on demand only: a py-spy dump briefly pauses python processes
        try:
            w = json.loads(remote(dest, ["rpc"], json.dumps(dict(where=j["id"])), timeout=WHERE_RPC_TIMEOUT))["where"]
            st["where"] = (j["id"], where_lines(w), time.time())
        except Exception as e:
            st["where"] = (j["id"], [[(BOLD_RED, "where: %s" % e)]], time.time())
        repaint()

    def run_fg(argv):  # hand the terminal to mosh/ssh/tail, then take it back
        screen(False)
        try:
            subprocess.call(argv)
        except (KeyboardInterrupt, OSError) as e:
            say(e)
        screen(True)

    def help_line(pairs, width):
        segs, room, sep = [], width, "   " if width >= 105 else "  "
        for k, action in pairs:  # whole pairs only: never show a clipped key
            room -= len(k) + len(action) + 3 + (len(sep) if segs else 0)
            if room < 0:
                break
            segs += [("", sep if segs else ""), (KEY, "[%s]" % k), ("", " " + action)]
        return styled(segs, width)

    def prompt_bar(W):
        label, text, _ = st["prompt"]
        hint = "[Enter: confirm, Esc: cancel, Ctrl-U: clear]"
        if label.startswith("New job"):
            hint = "[-n name (required)  -H host  -p prio  -c cpus  -m mem  -t timeout  -x expect  --stall D  -r retries, then the command]"
        text = text[-max(10, W - len(label) - 8):]
        return styled([(BOLD_YELLOW, label + " "), (BOLD_CYAN, text + "█"), ("", "   "), (DIM, hint)], W)

    def table_head(head, W):
        if HEAD_BAR:  # a colored bar replaces the rule under the header
            return [HEAD + head[:W].ljust(W) + RESET]
        return [BOLD + head[:W] + RESET, "─" * min(W, len(head) + 12)]

    def draw_main(hosts, jobs, total, counts, cur, clocks):
        W, H = shutil.get_terminal_size()
        W -= 1
        L = []
        # 1. header bar
        if st["prompt"]:
            L.append(prompt_bar(W))
        elif st["query"]:
            L.append(styled([(BOLD_CYAN, "Search Jobs: %s█" % st["query"]), ("", "   "), (BOLD, "%d/%d" % (len(jobs), total)),
                             ("", " jobs   "), (DIM, "[Esc: clear, Ctrl-U: clear]")], W))
        else:
            up = sum(1 for h in hosts if h["seen"] and not h["err"])
            failed = sum(counts.get(k, 0) for k in FAILURES)
            segs = [(BOLD_CYAN, "tshed:"), ("", " "), (BOLD, str(total)), ("", " jobs   "),
                    (GREEN if counts.get("running") else DIM, "%d running" % counts.get("running", 0)), ("", "   "),
                    (YELLOW if counts.get("queued") else DIM, "%d queued" % counts.get("queued", 0))]
            if counts.get("pending"):
                segs += [("", "   "), (CYAN, "%d pending" % counts["pending"])]
            if counts.get("held"):
                segs += [("", "   "), (CYAN, "%d held" % counts["held"])]
            if failed:
                segs += [("", "   "), (BOLD_RED, "%d failed" % failed)]
            segs += [("", "   "), (GREEN if up == len(hosts) and hosts else BOLD_RED, "%d/%d hosts up" % (up, len(hosts))),
                     ("", "   "), (DIM, "[Type to filter, Esc to exit]")]
            L.append(styled(segs, W))
        # 2. hosts
        shown = hosts[:max(1, H // 3 - 2)]
        gw = gpu_width(shown)
        L.extend(table_head(host_head(gw), W))
        L.extend(styled(host_segs(h, gw), W, ALT if i % 2 else "") for i, h in enumerate(shown))
        if not hosts:
            L.append(DIM + "  (no hosts yet: tshed install NAME=DEST)" + RESET)
        elif len(shown) < len(hosts):
            L.append(DIM + "  (+%d more hosts)" % (len(hosts) - len(shown)) + RESET)
        L.append("")
        # 3. jobs
        L.extend(table_head("  " + job_head(jobs[0].get("tree_w") or 0 if jobs else 0), W))
        room = max(1, H - len(L) - 3)
        split = history_start(jobs)
        st["top"] = max(0, min(st["top"], st["sel"], len(jobs) - room + (split is not None)))
        if st["sel"] >= st["top"] + room:
            st["top"] = st["sel"] - room + 1
        vis = window_rows(len(jobs), st["top"], room, split)
        while jobs and st["sel"] not in vis and st["sel"] > st["top"]:  # the blank line pushed the selection off the end
            st["top"] += 1
            vis = window_rows(len(jobs), st["top"], room, split)
        st.update(row0=len(L) + 1, rows=len(vis), vis=vis)
        for i in vis:
            if i is None:  # between the active jobs and the history
                L.append("")
                continue
            j = jobs[i]
            job_times(j, clocks)  # only the rows drawn: the cached list's times are as old as their last change
            gutter = (KEY, "◆ ") if j["id"] in st["marks"] else ("", "  ")  # X / ctrl-click marks
            if i == st["sel"]:  # SEL_FLAT (ratatui's reversed row): the bar's own text color, no per-cell colors
                L.append(styled([("", t) for _, t in [gutter] + job_segs(j)] if SEL_FLAT else [gutter] + job_segs(j), W, HILITE))
            else:
                L.append(styled([gutter] + job_segs(j), W, ALT if i % 2 else ""))
        if not jobs:
            L.append(DIM + ("  (no matching jobs)" if st["query"] or st["hide"] else "  (no jobs yet: press N to submit one)") + RESET)
        L.extend([""] * (H - 3 - len(L)))
        # 4. status message, 5. help line, 6. footer
        L.append(styled([st["msg"]], W))
        n = len(st["marks"])
        L.append(help_line(([("E", "rerun %d marked" % n), ("K", "cancel"), ("P", "prio"), ("Z", "pause/resume"), ("Y", "copy %d commands" % n),
                             ("X", "mark"), ("^A", "mark shown"), ("U", "unmark all")]
                            if n else [("X", "mark"), ("Y", "copy cmd"), ("Z", "pause/resume")]) + [("Enter/→", "detail"), ("W", "where"), ("N", "new"),
                            ("S", "sub-job of %d marked" % n if n else "sub-job"), ("K", "cancel"), ("E", "rerun"), ("P", "prio"), ("F", "force"), ("M", "move"), ("G", "claims"),
                            ("A", "attach"), ("O", "shell"), ("H", "show done" if st["hide"] else "hide done"), ("C", "config"), ("L", "SMT placement"),
                            ("T", "theme"), ("B/D", "contrast"), ("R", "refresh"), ("Esc", "exit")], W))
        age = "syncing…" if st["syncing"] and not st["synced"] else "synced %s ago" % fmt_dur(time.time() - st["synced"]) if st["synced"] else "not synced yet"
        L.append(styled([(DIM, "Server: %s   (%d/%d jobs shown)   " % (HOME.replace(os.path.expanduser("~"), "~"), len(jobs), total)),
                         *([(KEY, "%d marked" % n), (DIM, "   ")] if n else []), (DIM, age)], W))
        return L, H

    def draw_detail(j):
        W, H = shutil.get_terminal_size()
        W -= 1
        L = [prompt_bar(W) if st["prompt"] else styled([("", "Job: "), (BOLD_CYAN, j["id"]), ("", "   Name: "), (BOLD, clean(j.get("name") or "-")), ("", "   Host: "), (BOLD_CYAN, j["host"] or "(any)"), ("", "   "),
                                                         (DIM, "(%s on the host)" % ("~/.tinyshed/logs/%s.log" % j["id"]))], W),
             styled(meta_segs(j), W), *([styled(progress_segs(j), W)] if progress_segs(j) else []),
             *([styled(stage_segs(j), W)] if stage_segs(j) else []),
             *([styled(deps_segs(j), W)] if deps_segs(j) else []),
             *([styled(owner_segs(j), W)] if owner_segs(j) else []),
             styled([("", "Cmd: "), (BOLD, clean(j["cmd"]))], W), "─" * W]
        have = logs.get(j["id"])
        text = have[1] if have else (j.get("tail") or "")  # the event's tail until fetched
        lines = [clean(l.rsplit("\r", 1)[-1]) for l in text.rstrip("\n").split("\n")] if text else []
        wh = st["where"] if st["where"] and st["where"][0] == j["id"] else None
        if wh:  # the W view replaces the log until W is pressed again
            L.append(styled([(BOLD, "Where"), (DIM, " (as of %s ago)   [W] back to the log   [R] refresh" % fmt_dur(time.time() - wh[2], 1))], W))
            L += [styled(segs, W) for segs in wh[1][:max(1, H - len(L) - 2)]]
            L.extend([""] * (H - 2 - len(L)))
            L.append(styled([st["msg"]], W))
            L.append(help_line([("Esc/←", "back"), ("W", "log"), ("R", "refresh"), ("K", "cancel"), ("A", "attach"), ("O", "shell")], W))
            return L, H
        room = max(1, H - len(L) - 2)
        last = max(0, len(lines) - room)
        if st["scroll"] is not None and st["scroll"] >= last:
            st["scroll"] = None  # back at the bottom: follow the log again
        top = last if st["scroll"] is None else max(0, st["scroll"])
        st["rows"] = last  # for scrolling keys
        # until the log arrives, the event's tail of a longer log sits at the bottom, where the log will put it
        pad = room - len(lines) if have is None and len(text.encode()) >= TAIL_BYTES - 8 and len(lines) < room else 0
        L.extend([""] * pad)
        for l in lines[top:top + room - pad]:
            L.append((DIM + l[:W] + RESET) if l.startswith(("=== tinyshed", "=== tshed")) else l[:W])
        L.extend([""] * (H - 2 - len(L)))
        L.append(styled([st["msg"]], W) if st["msg"][1] else styled([(DIM, "Scroll: %d-%d/%d%s" % (
            top + 1, min(len(lines), top + room), len(lines), "   (following)" if st["scroll"] is None and j["state"] == "running" else "")
            if lines else "No output yet" if j["sent"] else "Not on a host yet")], W))
        L.append(help_line([("Esc/←", "back"), ("↑/↓", "scroll"), ("W", "where"), ("Z", "pause/resume"), ("K", "cancel"), ("E", "rerun"), ("P", "prio"), ("F", "force"), ("M", "move"), ("G", "claims"), ("A", "attach"), ("O", "shell"), ("C", "config"), ("R", "refresh")], W))
        return L, H

    cache = JobList()
    threading.Thread(target=syncer, daemon=True).start()
    try:
        screen(True)
        while True:
            hosts = load_hosts(db)
            dests = {h["name"]: h["dest"] for h in hosts}
            clocks = host_clocks(hosts)
            cache.refresh(db, clocks)
            everything = cache.jobs
            jobs = cache.shown(st["query"], st["hide"])
            if st["detail"]:  # stay on the same job even as the list reorders
                at = cache.position(jobs, st["detail"])
                st["sel"] = st["sel"] if at is None else at
            st["sel"] = max(0, min(st["sel"], len(jobs) - 1))
            cur = job_times(jobs[st["sel"]], clocks) if jobs else None
            if st["detail"] and not (cur and cur["id"] == st["detail"]):
                st["detail"] = None  # filtered away
            wait = 0.5
            if cur and cur["sent"] and cur["host"] in dests:
                if st["rest"][0] != cur["id"]:
                    st["rest"] = (cur["id"], time.time())
                have = logs.get(cur["id"])  # fetch when missing, older than the job's state, or live in the detail view
                need = have is None or have[0] != cur["state"] or (st["detail"] and cur["state"] == "running")
                rested = time.time() - st["rest"][1]  # the list prefetches the log the cursor stops on
                if need and not st["detail"] and rested < PREFETCH_AFTER:
                    wait = PREFETCH_AFTER - rested
                elif need and not st["fetching"] and (have is None or time.time() - st["fetched"] > 2):
                    st["fetching"] = True
                    threading.Thread(target=fetch_log, args=(cur, dests[cur["host"]]), daemon=True).start()
            L, H = draw_detail(cur) if st["detail"] else draw_main(hosts, jobs, len(everything), cache.counts, cur, clocks)
            OUT.write("\x1b[?2026h\x1b[H" + RESET + "\x1b[K\n".join(L[:H]) + "\x1b[K\x1b[J\x1b[?2026l")  # one atomic frame
            OUT.flush()
            key = get_key(wait)
            if not key:
                continue
            if st["prompt"]:
                label, text, fn = st["prompt"]
                if key in ("\r", "\n"):
                    st["prompt"] = None
                    fn(text)
                elif key in ("\x1b", "\x03"):
                    st["prompt"] = None
                elif key == "\x15":
                    st["prompt"] = (label, "", fn)
                elif key in ("\x7f", "\x08"):
                    st["prompt"] = (label, text[:-1], fn)
                elif key.isprintable():
                    st["prompt"] = (label, text + key, fn)
                continue
            say("")
            step, click, mark = 0, None, None
            m = re.match(r"\x1b\[<(\d+);(\d+);(\d+)([Mm])", key)
            if m:  # SGR mouse: wheel moves, click selects, click on the selection opens it
                button, row = int(m.group(1)), int(m.group(3))
                if button in (64, 65):
                    step = -1 if button == 64 else 1
                elif button in (0, 8, 16) and m.group(4) == "M" and not st["detail"] and st["row0"] <= row < st["row0"] + st["rows"]:
                    at = st["vis"][row - st["row0"]]  # None: the blank line between active jobs and history
                    if at is None:
                        pass
                    elif button:  # alt- or ctrl-click: toggle the mark, as in a file manager
                        mark = at
                    else:
                        click = at
            elif key in KEYS_UP + KEYS_DOWN:
                step = -1 if key in KEYS_UP else 1
            elif key in KEYS_PGUP + KEYS_PGDN:
                step = -PAGE if key in KEYS_PGUP else PAGE
            if step and st["detail"]:
                st["scroll"] = max(0, (st["rows"] if st["scroll"] is None else st["scroll"]) + step)
            elif step:
                st["sel"] += step
            elif mark is not None:
                st["marks"] ^= {jobs[mark]["id"]}
                st["sel"] = mark
            elif click is not None:
                if click == st["sel"]:
                    st.update(detail=jobs[click]["id"], fetched=0, scroll=None)
                st["sel"] = click
            elif m:
                pass
            elif key in ("Q", "\x03") or (key == "\x1b" and not st["detail"] and not st["query"] and not st["marks"]):
                break
            elif key == "\x1b" or (key in KEYS_LEFT and st["detail"]):
                if st["detail"]:
                    st.update(detail=None, where=None)
                elif st["query"]:
                    st["query"] = ""
                else:  # Esc clears marks before it exits
                    st["marks"] = set()
                    say("Marks cleared", DIM)
            elif key in ("\r", "\n") + KEYS_RIGHT and cur and not st["detail"]:
                st.update(detail=cur["id"], fetched=0, scroll=None)
            elif key == "\x15" and not st["detail"]:
                st["query"] = ""
            elif key == "R":
                st["fetched"] = 0
                have = logs.get(cur["id"]) if cur else None
                if cur and have:  # stale but still shown: no flash back to the event's tail
                    logs[cur["id"]] = (None, have[1])
                say("Refreshing…", DIM)
                if st["detail"] and st["where"] and st["where"][0] == st["detail"] and cur and cur["host"] in dests:
                    threading.Thread(target=fetch_where, args=(cur, dests[cur["host"]]), daemon=True).start()
                wake.set()
            elif key == "W" and cur and st["detail"] and st["where"] and st["where"][0] == cur["id"]:
                st["where"] = None
            elif key == "W" and cur and cur["state"] == "running" and cur["host"] in dests:
                st.update(detail=cur["id"], fetched=0, scroll=None)
                st["where"] = (cur["id"], [[(DIM, "asking %s…" % cur["host"])]], time.time())
                threading.Thread(target=fetch_where, args=(cur, dests[cur["host"]]), daemon=True).start()
            elif key == "H":
                st["hide"] = not st["hide"]
            elif key == "T":  # next theme, saved; TINYSHED_THEME (if set) only picks the starting point
                cur_t = current_theme() if st.get("theme") is None else st["theme"]
                st["theme"] = themes[(themes.index(cur_t) + 1) % len(themes) if cur_t in themes else 0]
                with open(P("theme"), "w") as f:
                    f.write(st["theme"] + "\n")
                os.environ.pop("TINYSHED_THEME", None)
                apply_theme(st["theme"], paint_bg=True)
                say("Theme: %s (%d/%d)   [T] next" % (st["theme"], themes.index(st["theme"]) + 1, len(themes)), KEY)
            elif key in ("B", "D"):  # more / less contrast, saved
                n = save_contrast(current_contrast() + (1 if key == "B" else -1))
                apply_theme(st.get("theme"), paint_bg=True)
                flat = (st.get("theme") or current_theme()) in ("default", "mono")
                say("Contrast: %g/%g%s   [B] more  [D] less%s" % (n, CONTRAST_MAX, " (colors as published)" if not n else "",
                                                             "   (no effect on the %s theme: [T])" % (st.get("theme") or current_theme()) if flat else ""), KEY)
            elif key == "L":  # placement on a host: one thread per core first, or both threads of a core first
                def flip(name):
                    name = name.strip()
                    if name not in dests:
                        return say("Unknown host %r" % name, BOLD_RED)
                    try:
                        mode, hcfg = toggle_smt(dests[name])
                    except (Fail, OSError, ValueError, subprocess.SubprocessError) as e:
                        return say("Placement on %s unchanged: %s" % (name, e), BOLD_RED)
                    topo = next(((h["s"] or {}).get("topology") for h in hosts if h["name"] == name), None)
                    say("%s: %s   [L] again to switch back%s" % (
                        name, "SMT paired: both threads of a core, then the next core, inside one L3 group" if mode == "pair"
                        else "SMT spread: one thread per physical core first", "   (running jobs re-pinned within ~2s)" if (topo or {}).get("smt") else
                        "   (no SMT siblings seen on this host: no effect)"), KEY)
                    wake.set()
                st["prompt"] = ("Switch SMT placement (spread/pair) on host:", cur["host"] if cur and cur.get("host") else "", flip)
            elif key == "C":
                ok, msg = edit_cfg(load_cfg(), "local %s" % P("config.json"), save_cfg, run_fg)
                say(msg, GREEN if ok else BOLD_RED)
            elif key == "N":
                def new(text):
                    err = io.StringIO()
                    try:
                        with contextlib.redirect_stderr(err):
                            say("Submitted " + submit(db, shlex.split(text)), GREEN)
                    except (SystemExit, Exception) as e:
                        msg = (err.getvalue().strip().splitlines() or [""])[-1] or (str(e) if str(e) not in ("", "2") else "bad arguments")
                        say("Submit failed: %s" % msg, BOLD_RED)
                    wake.set()
                st["prompt"] = ("New job:", "", new)
            elif key == "S" and ((st["marks"] and not st["detail"]) or cur):  # a sub-job: waits for the selected job, or for every marked one
                use_marks = bool(st["marks"]) and not st["detail"]
                parents = sorted(st["marks"]) if use_marks else [cur["id"]]

                def sub_job(text, parents=parents, use_marks=use_marks):
                    err = io.StringIO()
                    try:
                        with contextlib.redirect_stderr(err):
                            jid = submit(db, ["--after", ",".join(parents)] + shlex.split(text))
                        say("Submitted %s after %s" % (jid, " ".join(parents)), GREEN)
                        if use_marks:
                            st["marks"] = set()
                    except (SystemExit, Exception) as e:
                        msg = (err.getvalue().strip().splitlines() or [""])[-1] or (str(e) if str(e) not in ("", "2") else "bad arguments")
                        say("Submit failed: %s" % msg, BOLD_RED)
                    wake.set()
                st["prompt"] = ("New job after %s:" % (" ".join(parents) if len(parents) <= 3 else "%d marked jobs" % len(parents)), "-n ", sub_job)
            elif key == "K" and st["marks"] and not st["detail"]:
                live = [j["id"] for j in everything if j["id"] in st["marks"] and j["state"] not in TERMINAL]
                if not live:
                    say("None of the %d marked jobs are active" % len(st["marks"]), DIM)
                else:
                    def kill_marked(text, live=live):
                        if text.lower() in ("y", "yes"):
                            for jid in live:
                                cancel(db, jid)
                            st["marks"] = set()
                            say("Cancelling %d jobs…" % len(live), YELLOW)
                            wake.set()
                    skipped = len(st["marks"]) - len(live)
                    st["prompt"] = ("Cancel %d marked jobs%s? [y/N]:" % (len(live), " (%d already finished, skipped)" % skipped if skipped else ""), "", kill_marked)
            elif key == "P" and st["marks"] and not st["detail"]:
                waiting = [j["id"] for j in everything if j["id"] in st["marks"] and j["state"] in ("held", "pending", "queued")]
                if not waiting:
                    say("None of the %d marked jobs are waiting" % len(st["marks"]), DIM)
                else:
                    def prio_marked(text, waiting=waiting):
                        try:
                            n = int(text)
                        except ValueError:
                            return say("Priority must be an integer", BOLD_RED)

                        def go(tdb):
                            bad = []
                            for jid in waiting:
                                try:
                                    set_prio(tdb, jid, n)
                                except Fail as e:
                                    bad.append("%s: %s" % (jid, e))
                            say("Priority %d for %d jobs%s" % (n, len(waiting) - len(bad), "; failed: " + "; ".join(bad) if bad else ""),
                                BOLD_RED if bad else GREEN)
                        background(go)
                    skipped = len(st["marks"]) - len(waiting)
                    st["prompt"] = ("Priority for %d marked waiting jobs%s:" % (len(waiting), " (%d not waiting, skipped)" % skipped if skipped else ""), "", prio_marked)
            elif key == "Z" and ((st["marks"] and not st["detail"]) or cur):
                picked = [j for j in everything if j["id"] in st["marks"]] if st["marks"] and not st["detail"] else [cur]
                stop_ids = [j["id"] for j in picked if j["state"] == "running"]
                go_ids = [j["id"] for j in picked if j["state"] == "paused"]
                if not stop_ids and not go_ids:
                    say("Z pauses running jobs and resumes paused ones; nothing to do here", DIM)
                else:
                    def toggle(tdb, stop_ids=stop_ids, go_ids=go_ids):
                        res = {**(pause_jobs(tdb, stop_ids) if stop_ids else {}), **(pause_jobs(tdb, go_ids, resume=True) if go_ids else {})}
                        bad = ["%s: %s" % (k, v) for k, v in res.items() if v not in ("running", "paused")]
                        say("%s%s" % (", ".join(x for x in ("pausing %d" % len(stop_ids) if stop_ids else "", "resuming %d" % len(go_ids) if go_ids else "") if x),
                                      "; failed: " + "; ".join(bad) if bad else ""), BOLD_RED if bad else YELLOW)
                    background(toggle)
            elif key == "K" and cur and cur["state"] not in TERMINAL:
                def kill(text, jid=cur["id"]):
                    if text.lower() in ("y", "yes"):
                        cancel(db, jid)
                        say("Cancelling %s…" % jid, YELLOW)
                        wake.set()
                st["prompt"] = ("Cancel %s (%s)? [y/N]:" % (cur["id"], clean(cur["cmd"])[:40]), "", kill)
            elif key == "X" and cur and not st["detail"]:
                st["marks"] ^= {cur["id"]}
                st["sel"] += 1
            elif key == "\x01" and jobs and not st["detail"]:
                shown = {j["id"] for j in jobs}
                st["marks"] = st["marks"] - shown if shown <= st["marks"] else st["marks"] | shown
                say("%d marked" % len(st["marks"]), KEY)
            elif key == "U" and not st["detail"]:
                st["marks"] = set()
                say("Marks cleared", DIM)
            elif key == "Y" and ((st["marks"] and not st["detail"]) or cur):
                picked = [j for j in everything if j["id"] in st["marks"]] if st["marks"] and not st["detail"] else [cur]
                try:
                    how = clipboard("\n".join(j["cmd"] for j in picked) + "\n")
                    say("Copied %d command%s to %s" % (len(picked), "s" * (len(picked) != 1), how), GREEN)
                except Exception as e:
                    say("Copy failed: %s" % e, BOLD_RED)
            elif key == "E" and st["marks"] and not st["detail"]:
                picked = [j for j in everything if j["id"] in st["marks"]]

                def rerun(text, picked=picked):
                    text = text.strip()
                    if text and text != "any" and text not in dests:
                        return say("Unknown host %r: Enter keeps each job's host; or any, %s" % (text, ", ".join(dests)), BOLD_RED)
                    try:
                        ids = [add_job(db, j, (None if text == "any" else text) if text else j["host"] if j["host"] in dests else None) for j in picked]
                        st["marks"] = set()
                        say("Resubmitted %d jobs%s: %s" % (len(ids), " on " + text if text else "", " ".join(ids)), GREEN)
                    except Fail as e:
                        say("Rerun failed: %s" % e, BOLD_RED)
                    wake.set()
                st["prompt"] = ("Rerun %d marked jobs on host [Enter: each job's own | any | %s]:" % (len(picked), " | ".join(dests)), "", rerun)
            elif key == "E" and cur:
                try:
                    say("Resubmitted %s as %s" % (cur["id"], add_job(db, cur, cur["host"] if cur["host"] in dests else None)), GREEN)
                except Fail as e:
                    say("Rerun failed: %s" % e, BOLD_RED)
                wake.set()
            elif key == "P" and cur and cur["state"] in ("held", "pending", "queued"):
                def prio(text, jid=cur["id"]):
                    try:
                        n = int(text)
                    except ValueError:
                        return say("Priority must be an integer", BOLD_RED)
                    background(lambda tdb, jid=jid, n=n: (set_prio(tdb, jid, n), say("%s: prio %d" % (jid, n), GREEN)))
                st["prompt"] = ("Priority for %s (now %d):" % (cur["id"], cur["prio"]), "", prio)
            elif key == "F" and cur and cur["state"] in ("pending", "queued"):
                def force(text, jid=cur["id"]):
                    if text.lower() in ("y", "yes"):
                        say("Forcing %s…" % jid, YELLOW)
                        background(lambda tdb: say("%s: %s" % (jid, "; ".join(edit_job(tdb, jid, force=True))), GREEN))
                st["prompt"] = ("Force-start %s now, ahead of the queue (even on busy cores)? [y/N]:" % cur["id"], "", force)
            elif key == "M" and cur and cur["state"] in ("held", "pending", "queued"):
                def move(text, jid=cur["id"]):
                    text = text.strip()
                    if text:
                        host = None if text == "any" else text
                        say("Moving %s to %s…" % (jid, text), YELLOW)
                        background(lambda tdb: say("%s: %s" % (jid, "; ".join(edit_job(tdb, jid, host=host))), GREEN))
                st["prompt"] = ("Move %s (on %s) to host [%s|any]:" % (cur["id"], cur["host"] or "(any)",
                                                                      "|".join(n for n in dests if n != cur["host"])), "", move)
            elif key == "G" and cur and cur["state"] not in TERMINAL:
                def claim(text, jid=cur["id"]):
                    try:
                        want = parse_claims(text)
                    except Fail as e:
                        return say(str(e), BOLD_RED)
                    if want:
                        say("Claiming %s for %s…" % (claims_text(want), jid), YELLOW)
                        background(lambda tdb: say("%s: %s, %s (auto-fit off)" % (jid, claims_text(want), set_job_claims(tdb, jid, want)), GREEN))
                st["prompt"] = ("Claims for %s [edit, Enter]:" % cur["id"], claims_text(current_claims(cur)), claim)
            elif key in ("A", "O") and cur and cur["host"] in dests and (key == "O" or cur["sent"]):
                argv = attach_argv(dests[cur["host"]], cur["id"] if key == "A" else None)
                run_fg(argv)
                if argv[0] == "ssh":
                    say("Used ssh: mosh is not usable on %s (no mosh-server, or UDP 60000-61000 is blocked)" % cur["host"], DIM)
            elif key in ("\x7f", "\x08") and not st["detail"]:
                st["query"] = st["query"][:-1]
            elif len(key) == 1 and key.isprintable() and not key.isupper() and not st["detail"]:
                st["query"] += key
                st["sel"] = 0
    except KeyboardInterrupt:
        pass
    finally:
        stop.set()
        wake.set()
        screen(False)
        with contextlib.suppress(Exception):
            db.close()
        for pfd in (redraw_r, redraw_w):
            with contextlib.suppress(OSError):
                os.close(pfd)


# ───────────────────────────────────────────────────────────────── cli

EXAMPLES = """examples (tshed = this file, symlinked into PATH):
  tshed install gpu1=gpu1.local,gpu1 gpu2=me@gpu2    install or upgrade hosts (no hosts given: upgrade all)
  tshed hosts                                         last known load, idle cores, memory, GPUs
  tshed submit -n train -H gpu1 -p 5 -c 8 -m 32G -t 12h -r 2 -- python train.py
  tshed ls -a;  tshed show ID;  tshed logs ID;  tshed where ID;  tshed wait ID;  tshed cancel ID
  tshed edit ID -p 9 -H gpu2 --force                  re-prioritise, move, or start a waiting job now
  tshed stall ID --off; tshed stall ID --on            disable/restore stall-kill, even while a job runs
  tshed theme dracula                                 pick a color theme (tshed theme: list them)
  tshed overview                                      hosts + active jobs, one screen
  tshed config --edit                                 edit this machine's config in $EDITOR
  tshed config --host gpu1 --edit                     edit gpu1's config over ssh
  tshed                                                  dashboard
  tshed completion fish > ~/.config/fish/completions/tshed.fish

callbacks: ~/.tinyshed/hooks.py     docs: README.md, HUMANS.md"""


def overview(db, n=30, show_all=False):
    """One-shot snapshot: hosts | head -N; ---LS; ls | head -N, with a single sync_all()."""
    n = max(1, n)
    sync_all()
    hosts = load_hosts(db)
    jobs = tree_order([j for j in load_jobs(db, hosts) if show_all or j["state"] not in TERMINAL])
    width = shutil.get_terminal_size().columns - 1 if colors() else 10 ** 6
    if hosts:
        gw = gpu_width(hosts[:n - 1])
        print(paint(host_head(gw), BOLD))
        for h in hosts[:n - 1]:
            out(host_segs(h, gw))
    else:
        print("no hosts yet: tshed install NAME=DEST ...")
    print(paint("---LS", DIM))
    if jobs:
        print(paint(job_head(jobs[0].get("tree_w") or 0)[:width], BOLD))
        split = history_start(jobs[:n - 1])
        for i, j in enumerate(jobs[:n - 1]):
            if i == split:
                print()
            print(styled(job_segs(j), width)) if colors() else out(job_segs(j))
    else:
        print("no jobs" if show_all else "no active jobs (ls -a shows finished ones)")


def build_parser():
    p = argparse.ArgumentParser(prog="tshed", description=__doc__.split("\n\n")[0], epilog=EXAMPLES,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("-V", "--version", action="version", version="tshed " + VERSION)
    sub = p.add_subparsers(dest="op", metavar="COMMAND", title="commands")
    s = sub.add_parser("install", help="install or upgrade hosts over ssh and register them",
                       description="Check each host, copy tshed to ~/.tinyshed, (re)start its agent and register it. Safe to "
                                   "re-run at any time: running jobs are untouched and options you leave out keep their installed value.")
    s.add_argument("hosts", nargs="*", metavar="[NAME=]DEST", help="ssh destination, alternatives tried in order "
                   "(box.local,box), local[:DIR], or the NAME of a registered host; none = every registered host")
    s.add_argument("--cores", help="cores jobs may use, e.g. 0-15,32-47; 'all' to reset")
    s.add_argument("--home", metavar="DEST", help="ssh destination of THIS server as seen from the hosts (enables phone-home); 'none' to disable")
    s.add_argument("--no-boot", "--no-cron", action="store_true", help="do not start the agent at boot (crontab @reboot or systemd user unit)")
    s = sub.add_parser("uninstall", help="stop a host's agent, remove its boot entry, forget it")
    s.add_argument("names", nargs="+", metavar="NAME")
    s.add_argument("--purge", action="store_true", help="also delete ~/.tinyshed on the host (queue, history, logs)")
    s.add_argument("--force", action="store_true", help="proceed although the host has unfinished jobs")
    s = sub.add_parser("hosts", help="show each host's last known state (no ssh; ls, serve and the dashboard refresh it)")
    s.add_argument("--json", action="store_true", help="one JSON object per line")
    s.add_argument("--rm", metavar="NAME", help="forget a host without contacting it")
    s = sub.add_parser("score", help="hosts' CPU and GPU scores: the order host-less jobs try them in",
                       description="Each host has a CPU score (speed of one CPU) and a GPU score (speed of its best GPU). A job "
                                   "without -H goes to the best-scoring live host with room for it, else the next. Import them from "
                                   "stdbench's clpeak runs (--from DIR), or set them by hand.")
    s.add_argument("host", nargs="?", help="the host to set or import")
    s.add_argument("--cpu", type=float, help="set its CPU score (0 = none)")
    s.add_argument("--gpu", type=float, help="set its GPU score (0 = none)")
    s.add_argument("--from", dest="bench", metavar="DIR", help="import from a stdbench results folder (HOST/*.json clpeak runs), "
                   "e.g. ~/git/stdbench/bench-results")
    s.add_argument("--clear", action="store_true", help="drop the host's scores")
    s.add_argument("--json", action="store_true", help="one JSON object per host")
    s = sub.add_parser("config", help="show or edit config.json in $EDITOR",
                       description="Show, or with --edit open in $VISUAL/$EDITOR, this machine's config.json. "
                                   "With --host, read/write that registered host's config over ssh. Edits are "
                                   "validated (JSON and cores) before saving; the agent reloads config every "
                                   "second, so changes apply without restarting it.")
    s.add_argument("--edit", action="store_true", help="open in $VISUAL/$EDITOR instead of printing")
    s.add_argument("--host", action="append", metavar="HOST", help="a registered host (repeatable); default: this machine")
    sub.add_parser("submit", help="queue a job", parents=[submit_parser(add_help=False)])
    s = sub.add_parser("ls", help="list jobs")
    s.add_argument("-a", "--all", action="store_true", help="include finished jobs")
    s.add_argument("--owner", metavar="TEXT", help="only jobs whose owner contains TEXT (an agent, project or session)")
    s.add_argument("--mine", action="store_true", help="only jobs submitted with the owner id submit would use here")
    s.add_argument("--json", action="store_true", help="one JSON object per line")
    s = sub.add_parser("owner", help="who submitted what: your owner id, or an owner's jobs and session",
                       description="Without ID: print the owner id `submit` would use here, and its origin. With ID (any "
                                   "part of one): each matching owner's jobs by state, where it submitted from (repo, branch, "
                                   "worktree, cwd) and the agent's session transcript when it is on this machine.")
    s.add_argument("id", nargs="?", metavar="ID")
    s.add_argument("--json", action="store_true", help="one JSON object per owner")
    s = sub.add_parser("overview", help="one-screen snapshot of hosts and active jobs",
                       description="Non-interactive digest of `tshed hosts | head -N; echo ---LS; tshed ls | head -N`: "
                                   "ping once, then print the hosts table and the active-jobs table, each capped at -n lines.")
    s.add_argument("-n", "--lines", type=int, default=30, help="max lines per table, header included (default 30)")
    s.add_argument("-a", "--all", action="store_true", help="include finished jobs")
    s = sub.add_parser("show", help="one job in detail, with the end of its log")
    s.add_argument("id")
    s.add_argument("-n", "--bytes", type=int, default=2000, help="how much log to show")
    s = sub.add_parser("logs", help="a job's captured stdout/stderr")
    s.add_argument("id")
    s.add_argument("-n", "--bytes", type=int, default=20000, help="tail size in bytes")
    s.add_argument("-f", "--follow", action="store_true", help="follow live on the host (mosh)")
    s = sub.add_parser("where", help="where a running job is: process tree, script line, python stacks",
                       description="Ask the job's host what the job is doing now: its process tree; for each bash script, "
                                   "the line it has reached (exact for top-level commands; inside a loop or function, the "
                                   "line where that block ends); with --trace-lines at submit, the exact line, function "
                                   "stack and command of every bash process; and with py-spy on the host, the stack of "
                                   "every python process.")
    s.add_argument("id")
    s.add_argument("--json", action="store_true", help="the raw answer as JSON")
    s = sub.add_parser("stall", help="turn stall-kill off/on for a job, even while it runs",
                       description="With --off, a job is never killed for a stale checkpoint; with --on, the limit it was "
                                   "submitted with (--stall or -x) applies again. Takes effect within ~2s.")
    s.add_argument("ids", nargs="+", metavar="ID")
    g = s.add_mutually_exclusive_group(required=True)
    g.add_argument("--off", action="store_true", help="keep this job alive when it stops checkpointing")
    g.add_argument("--on", action="store_true", help="restore the submitted stall limit")
    s = sub.add_parser("pause", help="pause running jobs (SIGSTOP); their cores go back to the queue",
                       description="Stop every process of each job (SIGSTOP) and release its cores, so queued jobs can use them. "
                                   "Memory stays held. Paused time does not count against the timeout, the stall limit or the run time.")
    s.add_argument("ids", nargs="+", metavar="ID")
    s = sub.add_parser("resume", help="resume paused jobs as soon as their cores are free",
                       description="A resumed job waits for free cores in priority order, like a queued job, then continues "
                                   "(re-pinned to the cores it gets, on Linux).")
    s.add_argument("ids", nargs="+", metavar="ID")
    s = sub.add_parser("grep", help="search job logs on every host",
                       description="Search the captured output of jobs (running or finished, compressed or not) for a Python "
                                   "regular expression, on all hosts in parallel. Without IDs: every job that matches the filters.")
    s.add_argument("pattern")
    s.add_argument("ids", nargs="*", metavar="ID", help="limit to these jobs (ids or names)")
    s.add_argument("-i", "--ignore-case", action="store_true")
    s.add_argument("--name", action="append", metavar="NAME", help="only jobs with this name (repeatable)")
    s.add_argument("--state", action="append", metavar="STATE", help="only jobs in this state, e.g. error (repeatable)")
    s.add_argument("--since", type=dur, help="only jobs submitted within this long, e.g. 2d")
    s.add_argument("-m", "--max", type=int, default=20, help="matches shown per job (default 20)")
    s.add_argument("-l", "--files", action="store_true", help="only list the jobs that match")
    s = sub.add_parser("stats", help="runs, failures and runtimes per job name",
                       description="From the server's records (no host contact): per job name, how many runs, how many "
                                   "succeeded or failed, and the median / 90th percentile / max runtime of successful runs, "
                                   "next to the latest --expect. Use it to pick -x for a new run.")
    s.add_argument("names", nargs="*", metavar="NAME")
    s.add_argument("--since", type=dur, help="only jobs submitted within this long, e.g. 30d")
    s.add_argument("--json", action="store_true", help="one JSON object per name")
    s = sub.add_parser("checkout", help="a --git job's code from its snapshot: into a folder, or its changes as a diff",
                       description="Rebuild the exact code a --git job ran from tshed's snapshot store (no host contact, also "
                                   "after its work dir was cleaned): the files into DIR (default ./NAME-ID, must not exist "
                                   "or be empty), or with --diff the changes the snapshot carried on top of its base commit.")
    s.add_argument("id")
    s.add_argument("dir", nargs="?")
    s.add_argument("--diff", action="store_true", help="print the uncommitted changes the job ran with (git diff base..snapshot)")
    s.add_argument("--stat", action="store_true", help="with --diff: only the list of changed files")
    s = sub.add_parser("fetch", help="copy a job's results from its host now",
                       description="Copy files from a job's host into local folders now, whatever its state (a running job "
                                   "gives a snapshot). Without SRC: the job's --pull list. A folder's contents land in the "
                                   "destination folder; a file lands inside it. Each destination gets tshed-ID.json.")
    s.add_argument("id")
    s.add_argument("srcs", nargs="*", metavar="SRC", help="paths relative to the job's working directory on the host")
    s.add_argument("--to", metavar="DIR", help="local folder for everything (default: each --pull DEST, or results/{name}/{id})")
    s = sub.add_parser("wait", help="block until jobs finish (exit 0 all done, 1 any failed, 2 timeout)")
    s.add_argument("ids", nargs="+", metavar="ID")
    s.add_argument("-t", "--timeout", type=dur, default=0, help="give up after e.g. 30m")
    s.add_argument("-i", "--interval", type=float, default=5, help="poll seconds")
    s = sub.add_parser("cancel", help="cancel queued or running jobs")
    s.add_argument("ids", nargs="+", metavar="ID")
    s.add_argument("-f", "--force", action="store_true",
                   help="declare it cancelled now, without asking its host: for a host that is down. The host still hears the cancel when it comes back")
    s = sub.add_parser("prio", help="change a waiting job's priority")
    s.add_argument("id")
    s.add_argument("prio", type=int)
    s = sub.add_parser("claim", help="set a job's cores, RAM, GPU share or VRAM by hand, even while it runs",
                       description="Change what a waiting, running or paused job claims; give any of the flags. A running job "
                                   "gets more cores, RAM, GPU share or VRAM at once if its host has them free (it keeps the "
                                   "GPUs it holds), and -m is also its new RSS limit. Auto-fit to measured use is turned off "
                                   "for the job, so what you set stays.")
    s.add_argument("id")
    s.add_argument("-c", "--cpus", type=int, help="cores")
    s.add_argument("-m", "--mem", type=size, help="RAM to claim and RSS limit, e.g. 16G (0 = none)")
    s.add_argument("-g", "--gpus", type=gpu_count, help="GPU share of one (0.5), or the whole number it already holds")
    s.add_argument("--vram", type=size, help="GPU memory per GPU, e.g. 12G")
    s = sub.add_parser("edit", help="change a waiting job: priority, host, or force it to start now",
                       description="Edit a held, pending or queued job. -H moves it to another host ('any' unpins it); a job "
                                   "already queued on a host is withdrawn from there first, only if it has not started. "
                                   "--force starts it right away, ahead of the queue and even on busy cores.")
    s.add_argument("id")
    s.add_argument("-p", "--prio", type=int, help="new priority (higher runs first)")
    s.add_argument("-H", "--host", help="move to this host; 'any' lets the server pick")
    s.add_argument("-f", "--force", action="store_true", help="start now: skip the queue order, share busy cores if needed")
    s = sub.add_parser("rebalance", help="move queued jobs from a host to K candidate hosts to reduce completion time",
                       description="Estimate each host's queue completion time from its resources (cores, RAM, GPUs) and "
                                   "expected job lengths (-x, historical medians, or timeout/2). If moving queued jobs from "
                                   "HOST to CANDIDATES reduces overall expected completion time, move them.")
    s.add_argument("host", nargs="?", metavar="HOST", help="source host (default: busiest live host with queued jobs)")
    s.add_argument("candidates", nargs="*", metavar="CANDIDATE", help="candidate destination hosts (default: all other live hosts)")
    s.add_argument("-n", "--dry-run", action="store_true", help="show the plan without moving any jobs")
    s.add_argument("--json", action="store_true", help="output the plan and result as JSON")
    s = sub.add_parser("reallocate", help="move waiting jobs off down host(s) to live hosts",
                       description="Reallocate waiting jobs pinned to unreachable hosts onto live capable hosts. By default "
                                   "only undelivered pending jobs are unpinned (zero double-run risk). With --queued, jobs "
                                   "already queued on the down host are also replaced on a live host and the old id is "
                                   "marked cancelled for when the host returns. For automatic reallocation, set "
                                   "`auto_reallocate: true` in config.json or pass `--auto-reallocate` to `serve`.")
    s.add_argument("hosts", nargs="*", metavar="HOST", help="down hosts to reallocate from (default: all down hosts)")
    s.add_argument("--queued", action="store_true", help="also replace jobs already queued on the down host (cancels old id on reconnect)")
    s.add_argument("--down-after", type=dur, default=0, metavar="DUR", help="only hosts down for at least DUR (default 0)")
    s.add_argument("-n", "--dry-run", action="store_true", help="show what would be reallocated without changing anything")
    s.add_argument("--json", action="store_true", help="output as JSON")
    s = sub.add_parser("serve", help="headless server loop: deliver jobs, ingest events, run callbacks")
    s.add_argument("-i", "--interval", type=float, default=10, help="poll seconds")
    s.add_argument("--auto-reallocate", action="store_true", help="automatically reallocate waiting jobs off hosts that go down (default on)")
    s.add_argument("--no-auto-reallocate", action="store_true", help="disable automatic reallocation off down hosts")
    s.add_argument("--down-after", type=dur, default=None, metavar="DUR", help="seconds a host must stay down before auto-reallocation (default 600s)")
    s.add_argument("--reallocate-queued", action="store_true", help="with --auto-reallocate: also replace jobs already queued on down hosts (default on)")
    s = sub.add_parser("tui", help="interactive dashboard (the default); also the server loop while open")
    s.add_argument("-i", "--interval", type=float, default=5, help="poll seconds")
    s = sub.add_parser("theme", help="list color themes, or pick one",
                       description="Without NAME: list the built-in themes and installed btop themes, each as a sample row "
                                   "(* = current). With NAME (a theme name, btop:NAME, or a path to a btop .theme file): save "
                                   "it for this server's cli and dashboard. TINYSHED_THEME overrides the saved choice.")
    s.add_argument("name", nargs="?", metavar="NAME")
    s.add_argument("--contrast", type=float, metavar="N",
                   help="contrast level 0-10 (default 4): each level makes dark shades darker, light ones lighter and colors "
                        "more vivid. 0 = colors exactly as published. Saved; TINYSHED_CONTRAST overrides")
    s = sub.add_parser("scheme", help="list or set per-role color overrides on top of the theme",
                       description="Without arguments: list every color role with its current color (* = overridden) "
                                   "and the named preset schemes. With a preset name (" + " ".join(SCHEMES) + "): apply "
                                   "it wholesale (saved in ~/.tinyshed/scheme). With ROLE=COLOR pairs: override "
                                   "individual colors on top of any theme. COLOR is 6 hex digits or a basic color name "
                                   "(red, bright_cyan, ...); COLOR `default` removes the override. "
                                   "TINYSHED_SCHEME='err=ff0000 warn=ffc000' overrides per shell.")
    s.add_argument("pairs", nargs="*", metavar="PRESET | ROLE=COLOR",
                   help="presets: " + " ".join(SCHEMES) + "; roles: " + " ".join(SCHEME_ROLES))
    s.add_argument("--clear", action="store_true", help="remove every override")
    s = sub.add_parser("progress", help="report a checkpoint from inside a job (does nothing outside one)",
                       description="Write a checkpoint for the running job to $TINYSHED_PROGRESS. Every call resets the "
                                   "--stall clock; a leading DONE/TOTAL or PCT% gives the dashboard a percentage and an ETA. "
                                   "Outside a tshed job it does nothing, so scripts run unchanged elsewhere. "
                                   "Without python: printf '%s\\n' \"3/10 msg\" > \"$TINYSHED_PROGRESS\". "
                                   "--count N reports a cumulative counter (tokens, FLOPs, samples); tshed shows its rate "
                                   "over the last minute of running time and its average. Without python: "
                                   "printf '%s tok\\n' \"$n\" > \"$TINYSHED_COUNT\".")
    s.add_argument("words", nargs="*", metavar="[DONE/TOTAL|PCT%] MESSAGE")
    s.add_argument("--count", type=float, metavar="N", help="cumulative count so far (tokens, FLOPs, ...): tshed shows its rate")
    s.add_argument("--unit", metavar="UNIT", help="what --count counts, one word: tok, flop, sample (shown as UNIT/s)")
    s = sub.add_parser("completion", help="print a shell completion script")
    s.add_argument("shell", choices=("fish", "zsh", "bash"))
    public = [c.dest for c in sub._choices_actions]
    # internal: run on hosts (setup/teardown/agent/rpc/follow/_run), by hosts on the server (ingest), or by completions
    s = sub.add_parser("setup")
    s.add_argument("--name")
    s.add_argument("--cores")
    s.add_argument("--home")
    s.add_argument("--boot", action="store_true")
    s = sub.add_parser("teardown")
    s.add_argument("--purge", action="store_true")
    s.add_argument("--force", action="store_true")
    s = sub.add_parser("agent")
    s.add_argument("-d", "--daemon", action="store_true")
    sub.add_parser("rpc")
    sub.add_parser("udp-probe")
    s = sub.add_parser("follow")
    s.add_argument("id")
    sub.add_parser("ingest")
    s = sub.add_parser("_run")
    s.add_argument("id")
    s = sub.add_parser("_complete")
    s.add_argument("kind")
    return p, sub, public


def completion(shell, sub, public):
    """Generate the completion script from the argparse definition, so it cannot drift from the cli."""
    helps = {c.dest: c.help for c in sub._choices_actions}
    q = lambda t: "'%s'" % (t or "").split(";")[0].split(":")[0].split(" (")[0].replace("'", "")[:70]
    spec = []  # (command, [(option strings, takes a value, help)], what its positional completes to)
    for name in public:
        flags, kind = [], ""
        for act in sub.choices[name]._actions:
            if act.option_strings and act.dest != "help":
                flags.append((act.option_strings, act.nargs != 0, act.help))
            elif act.dest in ("id", "ids") and name != "owner":
                kind = "active" if name in ("wait", "cancel", "prio", "edit", "claim", "pause", "resume") else "jobs"
            elif act.dest in ("hosts", "host", "candidates") or (act.dest == "names" and name == "uninstall"):
                kind = "hosts"
            elif act.dest == "shell":
                kind = "shells"
        spec.append((name, flags, kind))
    if shell == "fish":
        o = ["# tshed completions: tshed completion fish > ~/.config/fish/completions/tshed.fish", "complete -c tshed -f"]
        for name, flags, kind in spec:
            o.append("complete -c tshed -n __fish_use_subcommand -a %s -d %s" % (name, q(helps[name])))
            seen = "'__fish_seen_subcommand_from %s'" % name
            for opts, arg, h in flags:
                names = " ".join("-s " + x[1:] if len(x) == 2 else "-l " + x[2:] for x in opts)
                value = " -x -a '(tshed _complete hosts)'" if set(opts) & {"--host", "--rm"} else " -x" if arg else ""
                o.append("complete -c tshed -n %s %s%s -d %s" % (seen, names, value, q(h)))
            if kind:
                o.append("complete -c tshed -n %s -a '(tshed _complete %s)'" % (seen, kind))
        return "\n".join(o)
    cases = []
    for name, flags, kind in spec:
        words = " ".join(x for opts, _, _ in flags for x in opts)
        dyn = "$(tshed _complete %s 2>/dev/null | cut -f1)" % kind if kind else ""
        cases.append((name, words, dyn))
    if shell == "zsh":
        body = "\n".join("    %s) if [[ $words[CURRENT] == -* ]]; then compadd -- %s; else compadd -- ${(f)\"%s\"}; fi ;;" % c for c in cases)
        return ("#compdef tshed\n# tshed completions: eval \"$(tshed completion zsh)\"  (after compinit)\n_tshed() {\n"
                "  local -a cmds; cmds=(%s)\n  if (( CURRENT == 2 )); then _describe command cmds; return; fi\n"
                "  if [[ $words[CURRENT-1] == (-H|--host|--rm) ]]; then compadd -- ${(f)\"$(tshed _complete hosts 2>/dev/null | cut -f1)\"}; return; fi\n"
                "  case $words[2] in\n%s\n  esac\n}\ncompdef _tshed tshed"
                % (" ".join("'%s:%s'" % (n, q(helps[n])[1:-1]) for n in public), body))
    body = "\n".join("      %s) if [[ $cur == -* ]]; then words=\"%s\"; else words=\"%s\"; fi ;;" % c for c in cases)
    return ("# tshed completions: eval \"$(tshed completion bash)\"\n_tshed() {\n"
            "  local cur=${COMP_WORDS[COMP_CWORD]} prev=${COMP_WORDS[COMP_CWORD-1]} words=\n"
            "  if (( COMP_CWORD == 1 )); then words=\"%s\"\n"
            "  elif [[ $prev == -H || $prev == --host || $prev == --rm ]]; then words=$(tshed _complete hosts 2>/dev/null | cut -f1)\n"
            "  else\n    case ${COMP_WORDS[1]} in\n%s\n    esac\n  fi\n"
            "  COMPREPLY=($(compgen -W \"$words\" -- \"$cur\"))\n}\ncomplete -F _tshed tshed" % (" ".join(public), body))


def complete(db, kind):
    """Candidates for the completion scripts, as `value<TAB>description`. Reads the mirror only: instant."""
    if kind == "hosts":
        for r in db.execute("SELECT name, dest FROM hosts ORDER BY name"):
            print("%s\t%s" % (r["name"], r["dest"]))
    elif kind == "shells":
        print("fish\nzsh\nbash")
    else:
        where = "WHERE state NOT IN (%s)" % ",".join("'%s'" % t for t in TERMINAL) if kind == "active" else ""
        for r in db.execute("SELECT id, host, state, j FROM jobs %s ORDER BY created DESC LIMIT 40" % where):
            b = unpack(r["j"])
            print("%s\t%s %s %s: %s" % (r["id"], b.get("name") or "-", r["state"], r["host"] or "(any)", clean(b.get("cmd"))[:40]))


def progress_cmd(words, count=None, unit=None):
    """`tshed progress`: one atomic write of the checkpoint file the job's watchdog polls, and of the counter file
    with --count. --count alone leaves the checkpoint as it was."""
    if unit is not None and count is None:
        raise Fail("progress: --unit needs --count")
    if unit is not None and (not unit or any(c.isspace() for c in unit)):
        raise Fail("progress: --unit is one word, e.g. tok, flop, sample")
    if count is not None and not math.isfinite(count):
        raise Fail("progress: --count must be a finite number")
    writes = []
    if words or count is None:
        writes.append(("TINYSHED_PROGRESS", " ".join(words)))
    if count is not None:
        writes.append(("TINYSHED_COUNT", "%.17g%s" % (count, " " + unit if unit else "")))
    for var, text in writes:
        path = os.environ.get(var)
        if not path:  # outside a job (or, for the count, under a watchdog older than --count)
            continue
        tmp = "%s.%d" % (path, os.getpid())
        try:
            with open(tmp, "w") as f:
                f.write(text + "\n")
            os.replace(tmp, path)
        except OSError as e:
            raise Fail("progress: %s" % e)
    return 0


def main():
    global ECHO, STAGE_MODE
    p, sub, public = build_parser()
    a = p.parse_args()
    STAGE_MODE = "bg" if a.op in (None, "tui", "serve") else "sync" if a.op in ("submit", "wait", "edit", "fetch", "rebalance", "reallocate") else None

    if a.op == "setup":
        return setup(a)
    if a.op == "teardown":
        return teardown(a)
    if a.op == "agent":
        return detach(["agent"]) and None if a.daemon else agent()
    if a.op == "follow":
        return follow(a.id)
    if a.op == "udp-probe":
        return udp_probe()
    if a.op == "rpc":
        return print(json.dumps(rpc(json.load(sys.stdin))))
    if a.op == "_run":
        return run_job(a.id)
    if a.op == "progress":
        return progress_cmd(a.words, a.count, a.unit)
    if a.op == "completion":
        return print(completion(a.shell, sub, public))

    apply_theme()
    if a.op == "theme":
        return theme_cmd(a.name, a.contrast)
    if a.op == "scheme":
        return scheme_cmd(a)
    zmod()  # fail early, with a clear message, if this machine has no zstd
    with contextlib.closing(sdb()) as db:
        return _main_db(db, a)


def _main_db(db, a):
    global ECHO
    known = {r["name"]: r["dest"] for r in db.execute("SELECT name, dest FROM hosts")}
    if a.op == "config":
        return config_cmd(a, known)
    if a.op == "_complete":
        return complete(db, a.kind)
    if a.op == "ingest":
        req = json.load(sys.stdin)
        return print(json.dumps(dict(ack=ingest(db, req["host"], req["epoch"], req["events"]))))
    if a.op in (None, "tui"):
        if not sys.stdin.isatty() or not OUT.isatty():
            raise Fail("the dashboard needs a terminal; see tshed --help for commands")
        return tui(getattr(a, "interval", 5))
    if a.op == "serve":
        global AUTO_REALLOCATE
        if a.no_auto_reallocate:
            AUTO_REALLOCATE = False
        elif a.auto_reallocate or a.down_after is not None or a.reallocate_queued:
            AUTO_REALLOCATE = dict(down_after=DOWN_AFTER_DEFAULT if a.down_after is None else a.down_after,
                                   include_queued=True if a.reallocate_queued else REALLOCATE_QUEUED_DEFAULT)
        ECHO = True
        ar_on = AUTO_REALLOCATE is not False and (AUTO_REALLOCATE or load_cfg().get("auto_reallocate", AUTO_REALLOCATE_DEFAULT))
        print("tshed %s serving %d hosts every %gs%s" % (VERSION, len(known), a.interval,
                                                         " (auto-reallocate)" if ar_on else ""), flush=True)
        while True:
            sync_all()
            pull_due_bg()
            time.sleep(a.interval)
    if a.op == "install":
        pairs = []
        for h in a.hosts or sorted(known):
            pairs.append(tuple(h.split("=", 1)) if "=" in h else (h, known[h]) if h in known
                         else (h.split(",")[0].split("@")[-1].split(":")[0].split(".")[0], h))
        if not pairs:
            raise Fail("no hosts registered yet: tshed install NAME=DEST ...")
        home = a.home
        if home and home != "none":  # hosts will run this exact command on the server to push events
            if P("tinyshed.py") != SELF:
                shutil.copy(SELF, P("tinyshed.py"))
            home = json.dumps(dict(dest=a.home, cmd="env TINYSHED_HOME=%s %s %s ingest" % (shlex.quote(HOME), shlex.quote(sys.executable), shlex.quote(P("tinyshed.py")))))
        results = {}

        def one(pair):
            try:
                results[pair[0]] = install(pair[0], pair[1], a.cores, home, not a.no_boot)
            except Exception as e:
                results[pair[0]] = e
        par(one, pairs)
        print(paint("%-12s  %-7s %-5s %-8s %-10s %5s  %-13s %s" % ("Host", "Result", "Ver", "Python", "Zstd", "Cores", "Boot", "Notes"), BOLD))
        for name, dest in pairs:
            r = results[name]
            if isinstance(r, Exception):
                out([(HOST, "%-12s" % name), ("", "  "), (BOLD_RED, "● FAILED "), ("", str(r) or type(r).__name__)])
                continue
            db.execute("INSERT INTO hosts(name,dest) VALUES(?,?) ON CONFLICT(name) DO UPDATE SET dest=excluded.dest", (name, dest))
            out([(HOST, "%-12s" % name), ("", "  "), (GREEN, "✓ ok    ") if r["agent"] else (BOLD_RED, "● BROKEN"),
                 ("", "%-5s %-8s %-10s " % (r["version"], r["python"], r["zstd"])), (NUM, "%5s" % r["cores"]),
                 ("", "  %-13s " % ((r["boot"] or "-") + ("+home" if r["phone_home"] else ""))), (YELLOW, install_notes(r))])
        par(sync_host, [n for n, _ in pairs if not isinstance(results[n], Exception)])
        return 1 if any(isinstance(r, Exception) or not r["agent"] for r in results.values()) else 0
    if a.op == "uninstall":
        rc = 0
        for name in a.names:
            try:
                if name not in known:
                    raise Fail("unknown host")
                r = json.loads(remote(known[name], ["teardown"] + ["--purge"] * a.purge + ["--force"] * a.force))
            except Exception as e:
                out([(HOST, "%-12s" % name), ("", "  "), (BOLD_RED, "● FAILED "), ("", "%s" % e)])
                rc = 1
                continue
            db.execute("DELETE FROM hosts WHERE name=?", (name,))
            out([(HOST, "%-12s" % name), ("", "  "), (GREEN, "✓ removed"), ("", "  %s%s" % (
                "data purged" if r["purged"] else "data kept in ~/.tinyshed on the host",
                "; %d unfinished jobs left behind" % r["unfinished"] if r["unfinished"] else ""))])
        return rc
    if a.op == "hosts":
        if a.rm and not db.execute("DELETE FROM hosts WHERE name=?", (a.rm,)).rowcount:
            raise Fail("unknown host %r" % a.rm)
        hosts = load_hosts(db)  # last known state, instant: the Seen column says how old it is
        if a.json:
            for h in hosts:
                print(json.dumps(dict(h["s"], name=h["name"], dest=h["dest"], up=bool(h["seen"] and not h["err"]), err=h["err"], seen=h["seen"],
                                      cpu_score=h["cpu_score"], gpu_score=h["gpu_score"])))
        elif not hosts:
            print("no hosts yet: tshed install NAME=DEST ...", file=sys.stderr)
        else:
            gw = gpu_width(hosts)
            print(paint(host_head(gw), BOLD))
            for h in hosts:
                out(host_segs(h, gw))
    elif a.op == "score":
        score_cmd(db, a)
    elif a.op == "owner":
        owner_cmd(db, a.id, a.json)
    elif a.op == "overview":
        overview(db, a.lines, a.all)
    elif a.op == "submit":
        if not known:
            raise Fail("no hosts yet: tshed install NAME=DEST ...")
        jid = submit(db, a, stage_now=True)
        sync_all()
        r = db.execute("SELECT host, state FROM jobs WHERE id=?", (jid,)).fetchone()
        print(jid, r["state"], r["host"] or "(any)")
        if r["state"] == "held":
            print("note: held until %s ended done" % " ".join(json.loads(db.execute("SELECT parents FROM jobs WHERE id=?", (jid,)).fetchone()[0])),
                  file=sys.stderr)
        elif r["state"] == "pending":
            print("note: " + ("host %s is unreachable; the job is delivered on reconnect" % r["host"] if r["host"] else
                              "waiting for a host with enough idle cores; the next sync places it (tshed wait/ls, serve or the dashboard)"), file=sys.stderr)
    elif a.op == "ls":
        sync_all()
        mine = owner_origin()[0] if a.mine else None
        jobs = [j for j in load_jobs(db, load_hosts(db)) if (a.all or j["state"] not in TERMINAL)
                and (not a.owner or a.owner in (j.get("owner") or "")) and (not mine or j.get("owner") == mine)]
        if a.json:
            keys = ("id", "name", "host", "state", "prio", "attempt", "rc", "cmd", "created", "started", "ended", "peak_mb",
                    "cpus", "mem_mb", "gpus", "vram_mb", "adjust", "cores", "gpu", "mem_claim", "cpu_pct", "gpu_pct", "rss_mb", "timeout", "expect", "stall", "stall_off", "progress", "beat", "cnt", "cnt_unit", "rate", "rate_avg", "paused_s", "stage", "owner", "parents", "why")
            for j in jobs:
                f, left = job_progress(j)
                print(json.dumps(dict({k: j.get(k) for k in keys}, done=f, eta=left, **{"wait" if j.get("waiting") else "ran": round(j["t"], 1)})))
        elif not jobs:
            print("no jobs" if a.all else "no active jobs (ls -a shows finished ones)", file=sys.stderr)
        else:
            width = shutil.get_terminal_size().columns - 1 if colors() else 10 ** 6
            jobs = tree_order(jobs)
            print(paint(job_head(jobs[0]["tree_w"])[:width], BOLD))
            split = history_start(jobs)
            for i, j in enumerate(jobs):
                if i == split:  # active above, history below
                    print()
                print(styled(job_segs(j), width)) if colors() else out(job_segs(j))
    elif a.op == "show":
        jid = resolve(db, a.id)
        sync_all()
        j = next(j for j in load_jobs(db, load_hosts(db)) if j["id"] == jid)
        log = j.get("tail") or ""
        if j["sent"] and a.bytes and j["host"] in known:
            with contextlib.suppress(Exception):
                log = json.loads(remote(known[j["host"]], ["rpc"], json.dumps(dict(logs=dict(id=jid, bytes=a.bytes)))))["logs"]
        log = log[-a.bytes:] if a.bytes else ""
        show(j, log.split("\n", 1)[-1] if len(log) >= a.bytes else log)  # drop the partial first line
    elif a.op == "checkout":
        jid = resolve(db, a.id)
        r = db.execute("SELECT j, stage FROM jobs WHERE id=?", (jid,)).fetchone()
        g = (json.loads(r["stage"]) if r["stage"] else {}).get("git")
        if not g:
            raise Fail("%s was not submitted with --git: there is no snapshot" % jid)
        gd = ["--git-dir", g["store"]] if g.get("store") else ["-C", g["repo"]]
        if subprocess.run(["git", *gd, "cat-file", "-e", g["sha"] + "^{commit}"], capture_output=True).returncode:
            raise Fail("snapshot %s of %s is gone from %s" % (g["sha"][:8], jid, g.get("store") or g["repo"]))
        if a.stat and not a.diff:
            raise Fail("--stat needs --diff")
        if a.diff:
            if not g["dirty"]:
                print("%s ran on %s itself: no uncommitted changes" % (jid, g["sha"][:8]))
                return 0
            base = g.get("base") or "4b825dc642cb6eb9a060e54bf8d69288fbee4904"  # the empty tree: a repo without commits
            return subprocess.call(["git", *gd, "diff", *(["--stat"] if a.stat else []), base, g["sha"]])
        dst = os.path.abspath(os.path.expanduser(a.dir or "%s-%s" % (unpack(r["j"]).get("name") or "job", jid)))
        if os.path.exists(dst) and (not os.path.isdir(dst) or os.listdir(dst)):
            raise Fail("%s exists and is not empty" % dst)
        os.makedirs(dst, exist_ok=True)
        with subprocess.Popen(["git", *gd, "archive", g["sha"]], stdout=subprocess.PIPE) as arc:
            tar = subprocess.run(["tar", "-x", "-C", dst], stdin=arc.stdout)
            if arc.stdout:
                arc.stdout.close()
            arc_rc = arc.wait()
        if arc_rc or tar.returncode:
            raise Fail("could not extract the snapshot into %s" % dst)
        print("%s code at %s%s → %s" % (jid, g["sha"][:8], " (+uncommitted changes on %s)" % (g.get("base") or "")[:8] if g["dirty"] else "", dst))
    elif a.op == "fetch":
        jid = resolve(db, a.id)
        host = db.execute("SELECT host FROM jobs WHERE id=?", (jid,)).fetchone()["host"]
        if host in known:
            sync_host(host)  # the latest state, for the manifest
        done, errs = pull_job(db, jid, os.path.abspath(os.path.expanduser(a.to)) if a.to else None, a.srcs or None)
        for x in done:
            print(jid, "pulled", x)
        for e in errs:
            print("tshed: %s %s" % (jid, e), file=sys.stderr)
        return 1 if errs else 0
    elif a.op == "stall":
        rc = 0
        for jid in [resolve(db, i) for i in a.ids]:
            try:
                state = set_stall_off(db, jid, off=a.off)
                print(jid, "stall-kill off" if a.off else "stall-kill on", "(%s)" % state)
            except Fail as e:
                rc = 1
                print("tshed: %s" % e, file=sys.stderr)
        return rc
    elif a.op in ("pause", "resume"):
        ids = [resolve(db, i) for i in a.ids]
        rc = 0
        for jid, state in pause_jobs(db, ids, resume=a.op == "resume").items():
            ok = state in ("running", "paused")
            rc |= not ok
            print(jid, ({"pause": {"running": "pausing", "paused": "paused"}, "resume": {"paused": "resuming (waits for free cores)",
                                                                                      "running": "running"}}[a.op].get(state, state)))
        return rc
    elif a.op == "grep":
        try:
            re.compile(a.pattern)
        except re.error as e:
            raise Fail("bad pattern: %s" % e)
        want = {resolve(db, i) for i in a.ids}
        since = time.time() - a.since if a.since else 0
        jobs = [j for j in load_jobs(db, load_hosts(db)) if j["sent"] and j["host"] in known and (not want or j["id"] in want)
                and (not a.name or j.get("name") in a.name) and (not a.state or j["state"] in a.state) and j["created"] >= since]
        by_host, found, errs = {}, {}, []
        for j in jobs:
            by_host.setdefault(j["host"], []).append(j["id"])

        def one(host):
            try:
                req = dict(grep=dict(pattern=a.pattern, ignore_case=a.ignore_case, ids=by_host[host], per_job=1 if a.files else a.max, max=10 ** 6))
                found.update(json.loads(remote(known[host], ["rpc"], json.dumps(req), timeout=300))["grep"])
            except Exception as e:
                errs.append("%s: %s" % (host, e))
        par(one, list(by_host))
        for j in sorted((j for j in jobs if j["id"] in found), key=lambda j: j["created"]):
            hits = found[j["id"]]
            out([(BOLD_CYAN, j["id"]), ("", "  "), (BOLD, clean(j.get("name") or "-")), ("", "  "), (HOST, j["host"]), ("", "  "), state_seg(j)])
            for n, text in [] if a.files else hits:
                out([(DIM, "%7d: " % n), ("", clean(text))])
        for e in errs:
            print("tshed: grep on %s" % e, file=sys.stderr)
        return 0 if found else 1
    elif a.op == "stats":
        rows = job_stats(db, set(a.names) or None, time.time() - a.since if a.since else 0)
        if a.json:
            for g in rows:
                print(json.dumps(g))
            return
        if not rows:
            raise Fail("no jobs%s" % (" named " + ", ".join(a.names) if a.names else ""))
        d = lambda v: fmt_dur(v, 1) if v is not None else "-"
        print(paint("%-16s %5s %5s %6s %5s  %9s %9s %9s  %9s  %8s  %s" % ("Name", "Runs", "Done", "Failed", "Fail%", "Median", "P90", "Max",
                                                                        "Expect", "Peak mem", "Last run"), BOLD))
        for g in rows:
            ratio = g["median"] / g["expect"] if g["median"] and g["expect"] else None
            out([("", "%-*s" % (NAME_MAX, clean(g["name"])[:NAME_MAX])), (NUM, " %5d %5d" % (g["runs"], g["done"])),
                 (BOLD_RED if g["failed"] else DIM, " %6d" % g["failed"]), (BOLD_RED if g["fail_pct"] >= 50 else "", " %4d%%" % g["fail_pct"]),
                 ("", "  %9s %9s %9s  " % (d(g["median"]), d(g["p90"]), d(g["max"]))),
                 (YELLOW if ratio and not 0.5 <= ratio <= 1.5 else "", "%9s" % d(g["expect"])),
                 ("", "  %8s  " % fmt_mem(g["peak_mb"], None)), (DIM, "%s ago%s" % (fmt_dur(time.time() - g["last"]),
                                                                                  "; failed as " + ",".join(g["states"]) if g["states"] else "")),
                 *([(GREEN, "  %d active" % g["active"])] if g["active"] else [])])
    elif a.op == "where":
        r = db.execute("SELECT * FROM jobs WHERE id=?", (resolve(db, a.id),)).fetchone()
        if not r["sent"] or r["host"] not in known:
            raise Fail("job %s is %s and not on a host" % (r["id"], r["state"]))
        w = json.loads(remote(known[r["host"]], ["rpc"], json.dumps(dict(where=r["id"])), timeout=WHERE_RPC_TIMEOUT))["where"]
        if a.json:
            return print(json.dumps(w))
        b = unpack(r["j"])
        out([("", "Job: "), (BOLD_CYAN, r["id"]), ("", "   Name: "), (BOLD, clean(b.get("name") or "-")), ("", "   Host: "), (BOLD_CYAN, r["host"]),
             *([("", "   Progress: "), (BOLD, clean(b["progress"]))] if b.get("progress") else [])])
        for line in where_lines(w):
            out(line)
    elif a.op == "wait":
        ids = list(dict.fromkeys(resolve(db, i) for i in a.ids))
        deadline = time.time() + a.timeout if a.timeout else None
        while True:
            sync_all()
            states = {i: db.execute("SELECT state FROM jobs WHERE id=?", (i,)).fetchone()[0] for i in ids}
            if all(s in TERMINAL for s in states.values()) or (deadline and time.time() > deadline):
                break
            time.sleep(min(a.interval, max(0.0, deadline - time.time())) if deadline else a.interval)
        pulled = {}
        due = set(pulls_due(db))
        for i in ids:
            if i in due:
                try:
                    done, errs = pull_job(db, i)
                    pulled[i] = "; ".join(["pulled " + x for x in done] + ["pull failed: " + e for e in errs])
                except Fail as e:
                    pulled[i] = "pull failed: %s" % e
        for i in clean_due(db, set(ids)):
            clean_job(db, i)
        for i, s in states.items():
            print(i, s, *([pulled[i]] if i in pulled else []))
        return 2 if any(s not in TERMINAL for s in states.values()) else 0 if all(s == "done" for s in states.values()) else 1
    elif a.op == "cancel":
        ids = [resolve(db, i) for i in a.ids]
        for jid in ids:
            cancel(db, jid, force=a.force)
        if not a.force:  # forced: do not sit out an unreachable host's ssh timeout; the serve loop delivers it
            sync_all()
        for jid in ids:
            s = db.execute("SELECT state FROM jobs WHERE id=?", (jid,)).fetchone()[0]
            print(jid, s if s in TERMINAL else "cancelling")
    elif a.op == "claim":
        jid = resolve(db, a.id)
        want = {k: v for k, v in (("cpus", a.cpus), ("mem_mb", a.mem), ("gpus", a.gpus), ("vram_mb", a.vram)) if v is not None}
        if "cpus" in want and want["cpus"] < 1:
            raise Fail("-c must be at least 1")
        print(jid, set_job_claims(db, jid, want), claims_text(want))
    elif a.op == "edit":
        jid = resolve(db, a.id)
        if a.prio is None and a.host is None and not a.force:
            raise Fail("nothing to change: give -p PRIO, -H HOST or --force")
        host = False if a.host is None else None if a.host in ("any", "") else a.host
        print(jid, "; ".join(edit_job(db, jid, a.prio, host, a.force)))
    elif a.op == "rebalance":
        sync_all()
        res = rebalance(db, a.host, a.candidates or None, dry_run=a.dry_run)
        if a.json:
            print(json.dumps(res))
            return 1 if res["failed"] else 0
        if not res["moves"]:
            if res["source"] is None:
                print("no queued jobs to rebalance")
            else:
                print("no rebalancing improves completion time (%s: %s; %s)" % (
                    res["source"], fmt_dur(res["before"][res["source"]], 1),
                    ", ".join("%s: %s" % (h, fmt_dur(res["before"][h], 1)) for h in res["candidates"])))
            return 0
        verb = "would move" if a.dry_run else "moved"
        items = res["moves"] if a.dry_run else res["moved"]
        for m in items:
            print("%s %s (%s) %s → %s" % (verb, m["id"], m.get("name") or "-", m["from_host"], m["to_host"]))
        for m in res["failed"]:
            print("tshed: failed to move %s: %s" % (m["id"], m["error"]), file=sys.stderr)
        print("queue time: " + ", ".join("%s %s → %s" % (h, fmt_dur(res["before"][h], 1), fmt_dur(res["after"][h], 1))
                                         for h in [res["source"]] + res["candidates"]))
        return 1 if res["failed"] else 0
    elif a.op == "reallocate":
        sync_all()
        actions, touched = reallocate_down(db, hosts=a.hosts or None, down_after=a.down_after,
                                           include_queued=a.queued, dry_run=a.dry_run)
        if touched and not a.dry_run:
            par(sync_host, touched)
        if a.json:
            print(json.dumps(dict(reallocated=actions, dry_run=a.dry_run)))
            return 0
        if not actions:
            print("nothing to reallocate")
            return 0
        verb = "would reallocate" if a.dry_run else "reallocated"
        for act in actions:
            ids = "%s → %s" % (act["id"], act["new_id"]) if act["mode"] == "replace" and act.get("new_id") else act["id"]
            print("%s %s (%s) off %s → %s [%s]" % (verb, ids, act.get("name") or "-", act["from_host"], act.get("to_host") or "(any)", act["mode"]))
        return 0
    elif a.op == "prio":
        jid = resolve(db, a.id)
        waiting_job(db, jid, "re-prioritised")
        set_prio(db, jid, a.prio)
        print(jid, "prio", a.prio)
    elif a.op == "logs":
        r = db.execute("SELECT * FROM jobs WHERE id=?", (resolve(db, a.id),)).fetchone()
        if not r["sent"]:
            raise Fail("job %s has not reached a host yet, so it has no log" % r["id"])
        if r["host"] not in known:
            raise Fail("host %s is no longer registered" % r["host"])
        if a.follow:
            argv = attach_argv(known[r["host"]], r["id"])
            os.execvp(argv[0], argv)
        try:
            sys.stdout.write(json.loads(remote(known[r["host"]], ["rpc"], json.dumps(dict(logs=dict(id=r["id"], bytes=a.bytes)))))["logs"])
        except Exception as e:  # host unreachable: fall back to the tail that came with the last event
            sys.stdout.write(unpack(r["j"]).get("tail") or "")
            raise Fail("host unreachable (%s); that was the last tail the server has" % e)


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Fail as e:
        sys.exit("tshed: %s" % e)
    except KeyboardInterrupt:
        sys.exit(130)
    except BrokenPipeError:  # e.g. `tshed ls -a | head`
        os.dup2(os.open(os.devnull, os.O_WRONLY), sys.stdout.fileno())
        sys.exit(141)

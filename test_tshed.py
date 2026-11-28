#!/usr/bin/env python3
"""Unit tests for tshed.py: stdlib unittest, no ssh, no daemons, never the live ~/.tinyshed.

    python3 -m unittest -v test_tshed      (or ./test_tshed.py)

Every test runs in its own temporary TINYSHED_HOME; process launches (`detach`) are stubbed out.
End-to-end behaviour (agents, watchdogs, ssh) is still exercised with fake hosts, see AGENTS.md.
"""
import contextlib, importlib.util, io, json, os, re, shutil, sqlite3, subprocess, sys, tempfile, threading, time, unittest
from unittest import mock
from typing import Any, cast

os.environ["TINYSHED_HOME"] = tempfile.mkdtemp(prefix="tshed-test-")  # before import: HOME is read at import time
os.environ["NO_COLOR"] = "1"
_spec = importlib.util.spec_from_file_location("tshed", os.path.join(os.path.dirname(os.path.abspath(__file__)), "tshed.py"))
assert _spec is not None and _spec.loader is not None  # narrow ModuleSpec|None for the checker
t = cast(Any, importlib.util.module_from_spec(_spec))  # Any: stubs patch tshed attrs onto it
_spec.loader.exec_module(t)


class Base(unittest.TestCase):
    """A fresh home per test, hooks recorded instead of loaded from hooks.py, no child processes."""

    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory(prefix="tshed-test-")
        self.home = self._tmp.name
        self._saved = {k: getattr(t, k) for k in ("HOME", "detach", "fire", "agent_alive", "disk_free", "sync_all", "tx", "connect",
                                                  "cpu_topology", "ioreg_battery", "vm_stat", "ioreg_gpu", "nvidia_smi",
                                                  "ioreg_gpu_clients", "pid_sids")}
        self._dbs = []
        t.connect = lambda *a, _c=t.connect: self._dbs.append(_c(*a)) or self._dbs[-1]  # closed in tearDown
        t.HOME = self.home
        t._disk_warned[0] = 0.0
        self.fired, self.launched = [], []
        t.fire = lambda ev: self.fired.append(ev)
        t.detach = lambda args, **kw: self.launched.append(args) or FakeProc()
        t.agent_alive = lambda: True
        t.cpu_topology = lambda cfg: {}  # hermetic: not the test machine's own CPU layout
        t.ioreg_battery = lambda: ""  # nor its battery
        t.vm_stat = lambda: ""  # nor its memory
        t.ioreg_gpu = lambda: ""  # nor its GPU (an Apple Silicon test machine has one)
        t.nvidia_smi = lambda *a: ""
        t.ioreg_gpu_clients = lambda: ""
        t._agx[0] = None
        t._gpu_inv[:] = [0.0, {}, {}]
        self.cfg({"name": "h1", "cores": "0-1"})

    def tearDown(self):
        for db in self._dbs:
            db.close()
        for k, v in self._saved.items():
            setattr(t, k, v)
        self._tmp.cleanup()

    def cfg(self, cfg):
        with open(os.path.join(self.home, "config.json"), "w") as f:
            json.dump(cfg, f)

    def kinds(self):
        return [e["kind"] for e in self.fired]


class FakeProc:
    def poll(self):
        return None


def job(jid, **kw):
    """A job as the server sends it to a host."""
    return dict(t.SPEC, id=jid, name=jid, cmd="true", created=time.time(), **kw)


# ───────────────────────────────────────────────────────────────── parsers and formatters

class TestParsers(unittest.TestCase):
    def test_dur(self):
        for s, want in (("90", 90), ("90s", 90), ("30m", 1800), ("2h", 7200), ("1d", 86400), (" 1.5H ", 5400), (45, 45)):
            with self.subTest(s=s):
                self.assertEqual(t.dur(s), want)
        with self.assertRaises(ValueError):
            t.dur("soon")

    def test_size(self):
        for s, want in (("500", 500), ("500M", 500), ("8G", 8192), ("8gb", 8192), ("1T", 1 << 20), ("2048K", 2)):
            with self.subTest(s=s):
                self.assertEqual(t.size(s), want)

    def test_parse_progress(self):
        cases = {"3/10 epoch": (3, 10, "epoch"), "45% halfway": (45, 100, "halfway"), "2.5/5": (2.5, 5, ""),
                 "warming up": (None, None, "warming up"), "1/0 bad total": (None, None, "1/0 bad total"),
                 "": (None, None, ""), None: (None, None, "")}
        for s, want in cases.items():
            with self.subTest(s=s):
                self.assertEqual(t.parse_progress(s), want)

    def test_parse_count(self):
        cases = {"1200 tok": (1200, "tok"), "1.5e9 flop": (1.5e9, "flop"), "42": (42, None), " 7  sample ": (7, "sample"),
                 "tok 12": None, "": None, None: None, "nan tok": None, "inf": None}
        for s, want in cases.items():
            with self.subTest(s=s):
                self.assertEqual(t.parse_count(s), want)

    def test_fmt_si4(self):
        for v, want in ((0, "0"), (0.004, "0"), (0.25, ".25"), (0.999, "1.0"), (5, "5.0"), (9.96, "10"), (950, "950"),
                        (999.6, "1.0k"), (9500, "9.5k"), (12400, "12k"), (120000, "120k"), (999600, "1.0M"), (2.5e9, "2.5G"), (3e18, "999P")):
            with self.subTest(v=v):
                self.assertEqual(t.fmt_si4(v), want)
                self.assertLessEqual(len(t.fmt_si4(v)), 4)

    def test_fmt_si_and_rate(self):
        for v, want in ((0, "0"), (5, "5.00"), (950, "950"), (999.6, "1.00k"), (12400, "12.4k"), (1e6, "1.00M"),
                        (3.21e12, "3.21T"), (0.25, "0.25")):
            with self.subTest(v=v):
                self.assertEqual(t.fmt_si(v), want)
        self.assertEqual(t.fmt_rate(12400, "tok"), "12.4k tok/s")
        self.assertEqual(t.fmt_rate(2e9), "2.00G/s")

    def test_rate_window_average_and_restart(self):
        r = t.Rate(window=60)
        self.assertEqual((r.now, r.avg), (None, None))
        r.add(0, 0)
        self.assertEqual((r.now, r.avg), (None, None))  # one sample: no rate yet
        for s in range(10, 121, 10):  # 10/s for two minutes
            r.add(s, 10 * s)
        r.add(130, 1300 + 1000)  # then a burst: 100/s for the last 10 s
        self.assertAlmostEqual(r.now, (2300 - 700) / 60)  # measured over the last minute only
        self.assertAlmostEqual(r.avg, 2300 / 130)  # from the first count
        r.add(140, 50)  # the counter went down: it starts over
        self.assertEqual((r.now, r.avg), (None, None))
        r.add(150, 150)
        self.assertEqual((r.now, r.avg), (10, 10))

    def test_parse_cores(self):
        self.assertEqual(t.parse_cores("0-3"), [0, 1, 2, 3])
        self.assertEqual(t.parse_cores("0,2,4-5"), [0, 2, 4, 5])
        self.assertEqual(t.parse_cores("7"), [7])

    def test_check_cfg(self):
        self.assertEqual(t.check_cfg({"cores": "0-1"}), {"cores": "0-1"})
        for mode in ("spread", "pair"):
            self.assertEqual(t.check_cfg({"smt": mode})["smt"], mode)
        with self.assertRaisesRegex(t.Fail, "bad config smt"):
            t.check_cfg({"smt": "paired"})
        for bad in ([], {"cores": "a-b"}, {"cores": 3}):
            with self.subTest(cfg=bad), self.assertRaises(t.Fail):
                t.check_cfg(bad)

    def test_job_name(self):
        self.assertEqual(t.job_name(" train-1 "), "train-1")
        for bad in ("", "has space", "x" * (t.NAME_MAX + 1), "tab\there"):
            with self.subTest(name=bad), self.assertRaises(Exception):
                t.job_name(bad)

    def test_stall_limit(self):
        self.assertEqual(t.stall_limit(dict(stall=0, expect=100)), 0)  # explicit off
        self.assertEqual(t.stall_limit(dict(stall=60, expect=100)), 60)  # explicit wins
        self.assertEqual(t.stall_limit(dict(stall=None, expect=16 * 3600)), 4 * 3600)  # a quarter of --expect
        self.assertEqual(t.stall_limit(dict(stall=None, expect=600)), 1200)  # at least 20 min
        self.assertEqual(t.stall_limit(dict(stall=None, expect=0)), 0)  # neither: no limit
        self.assertEqual(t.stall_limit(dict(stall=60, expect=100, stall_off=1)), 0)  # live toggle wins

    def test_stall_parser(self):
        p, _, _ = t.build_parser()
        a = p.parse_args(["stall", "j1", "j2", "--off"])
        self.assertEqual((a.op, a.ids, a.off, a.on), ("stall", ["j1", "j2"], True, False))
        self.assertTrue(p.parse_args(["stall", "j1", "--on"]).on)
        with self.assertRaises(SystemExit):
            p.parse_args(["stall", "j1"])  # one of --off/--on is required

    def test_fmt_dur(self):
        for s, want in ((0, "0s"), (7, "5s"), (59, "55s"), (61, "1m 00s"), (3725, "1h 02m"), (90000, "1d 01h"), (None, "0s"), (-5, "0s")):
            with self.subTest(s=s):
                self.assertEqual(t.fmt_dur(s), want)
        self.assertEqual(t.fmt_dur(7, q=1), "7s")

    def test_fmt_short(self):
        for s, want in ((45, "45s"), (840, "14m"), (11100, "3h05"), (187200, "2d04")):
            with self.subTest(s=s):
                self.assertEqual(t.fmt_short(s), want)

    def test_clean(self):
        self.assertEqual(t.clean("a\tb\x1b[31mc\n"), "a    b [31mc ")
        self.assertEqual(t.clean(None), "")


class TestPack(unittest.TestCase):
    def test_roundtrip(self):
        obj = dict(id="abc", n=3, nested=[1, {"x": None}], s="ünïcode")
        blob = t.pack(obj)
        self.assertIsInstance(blob, bytes)
        self.assertEqual(t.unpack(blob), obj)

    def test_legacy_plain_json_rows(self):
        self.assertEqual(t.unpack('{"a": 1}'), {"a": 1})  # rows written before compression


# ───────────────────────────────────────────────────────────────── host db

class TestHostDb(Base):
    def test_meta(self):
        db = t.hdb()
        self.assertIsNone(t.meta(db, "nope"))
        self.assertEqual(t.meta(db, "k", 1.5), "1.5")  # values come back as strings
        self.assertEqual(t.meta(db, "k"), "1.5")

    def test_epoch_is_stable(self):
        e1 = t.meta(t.hdb(), "epoch")
        self.assertTrue(e1)
        self.assertEqual(t.meta(t.hdb(), "epoch"), e1)

    def test_migrates_old_queue(self):
        """A v0.1 host.db without the newer columns keeps its jobs and gains the columns."""
        db = sqlite3.connect(os.path.join(self.home, "host.db"))
        db.executescript("CREATE TABLE jobs(id TEXT PRIMARY KEY, cmd TEXT, cwd TEXT, env TEXT, prio INT, cpus INT, mem_mb INT, "
                         "timeout REAL, retries INT, retry_on TEXT, retry_delay REAL, created REAL, state TEXT, attempt INT DEFAULT 0, "
                         "not_before REAL DEFAULT 0, cores TEXT, pid INT, rc INT, started REAL, ended REAL, peak_mb INT, cancel INT DEFAULT 0);"
                         "INSERT INTO jobs(id, cmd, state) VALUES('old1', 'sleep 1', 'queued');")
        db.close()
        db = t.hdb()
        cols = {r[1] for r in db.execute("PRAGMA table_info(jobs)")}
        self.assertTrue({"force", "name", "expect", "stall", "stall_off", "progress", "pause", "work", "owner", "origin",
                         "gpus", "vram_mb", "adjust", "gpu", "mem_claim", "cnt", "cnt_unit", "rate", "rate_avg"} <= cols)
        self.assertEqual(db.execute("SELECT state FROM jobs WHERE id='old1'").fetchone()[0], "queued")


# ioreg -r -d 1 -c IOAccelerator on an M4 Pro (2026-11-27), trimmed
IOREG_M4 = """+-o AGXAcceleratorG16X  <class AGXAcceleratorG16X, id 0x1000005d5, registered, matched, active, busy 0 (0 ms), retain 47>
    {
      "PerformanceStatistics" = {"In use system memory (driver)"=0,"Alloc system memory"=9365880832,"Tiler Utilization %"=5,"Renderer Utilization %"=12,"Device Utilization %"=37,"In use system memory"=1792163840}
      "model" = "Apple M4 Pro"
      "gpu-core-count" = 20
      "IOClass" = "AGXAcceleratorG16X"
    }
"""


class TestAppleGpu(Base):
    def test_parse(self):
        g = t.parse_apple_gpu(IOREG_M4, 24576)
        self.assertEqual(g, dict(index=0, name="Apple M4 Pro (20-core GPU)", util=20, mem_used=1709, mem_total=18432, power=None))
        self.assertIsNone(t.parse_apple_gpu("", 24576))  # no AGX (Linux, an Intel Mac)
        self.assertEqual(t.gpu_cell([g]), "20% 1.7/18G :0")
        # Device − Renderer − Tiler, never below 0
        self.assertEqual(t.apple_util('"Device Utilization %" = 88,"Renderer Utilization %"=0,"Tiler Utilization %"=0'), 88)
        self.assertEqual(t.apple_util('"Device Utilization %"=50,"Renderer Utilization %"=45,"Tiler Utilization %"=12'), 0)

    def test_per_process_gpu_time(self):
        """Each client diffed on its own, summed per pid, over the time between samples (the user's awk recipe)."""
        def clients(ws, py, py2=None):
            c = ('+-o AGXDeviceUserClient  <class AGXDeviceUserClient, id 0x1000a1, registered>\n  {\n    "AppUsage" = ()\n'
                 '    "IOUserClientCreator" = "pid 400, runningboardd"\n  }\n'
                 '+-o AGXDeviceUserClient  <class AGXDeviceUserClient, id 0x1000b2, registered>\n  {\n'
                 '    "AppUsage" = ({"API"="Metal","lastSubmittedTime"=1,"accumulatedGPUTime"=%d},{"API"="Metal","accumulatedGPUTime"=10})\n'
                 '    "IOUserClientCreator" = "pid 396, WindowServer"\n  }\n'
                 '+-o AGXDeviceUserClient  <class AGXDeviceUserClient, id 0x1000c3, registered>\n  {\n'
                 '    "IOUserClientCreator" = "pid 7378, python3.14"\n    | "accumulatedGPUTime" = %d\n  }\n' % (ws, py))
            if py2 is not None:  # a second Metal device the same process opened since
                c += ('+-o AGXDeviceUserClient  <class AGXDeviceUserClient, id 0x1000d4, registered>\n  {\n'
                      '    "AppUsage" = ({"API"="Metal","accumulatedGPUTime"=%d})\n    "IOUserClientCreator" = "pid 7378, python3.14"\n  }\n' % py2)
            return c
        self.assertEqual(t.parse_agx_clients(clients(1000, 5000)),
                         {"0x1000a1": (400, 0), "0x1000b2": (396, 1010), "0x1000c3": (7378, 5000)})
        t.ioreg_gpu = lambda: IOREG_M4  # 20% busy, 1709 MB in use
        t.pid_sids = lambda pids: {396: 396, 7378: 7000}
        clock = [100.0]
        t.time = mock.Mock(wraps=time, monotonic=lambda: clock[0])
        self.addCleanup(setattr, t, "time", time)
        t.ioreg_gpu_clients = lambda: clients(1000, 5000)
        self.assertEqual(t.apple_gpu_procs(), ({0: [20, 1709]}, []))  # first sample: nothing to diff yet
        clock[0] += 5  # 5 s later: WindowServer used 0.5 s of GPU, python 2 s on one device and 1 s on a new one
        t.ioreg_gpu_clients = lambda: clients(1000 + 5e8, 5000 + 2e9, 1e9)
        gpus, procs = t.apple_gpu_procs()
        self.assertEqual({p[0]: (p[1], p[3], p[4]) for p in procs}, {400: (None, 0, 0.0), 396: (396, 244, 10.0), 7378: (7000, 1465, 60.0)})

    def test_every_job_gets_gpu_pct_on_apple(self):
        """Default on: on an Apple host a job without -g gets its processes' share of the GPU, in % of the whole GPU."""
        t.ioreg_gpu = lambda: IOREG_M4
        t.rpc(dict(submit=[job("plain"), job("claimed", gpus=0.5)]))
        db = t.hdb()
        db.execute("UPDATE jobs SET state='running', pid=7000, cores='0' WHERE id='plain'")
        db.execute("UPDATE jobs SET state='running', pid=8000, cores='1', gpu=? WHERE id='claimed'", (json.dumps([[0, 0.5, 2000]]),))
        sample = (time.time(), {0: [20, 1709]}, [[7378, 7000, 0, 1282, 15.0], [8001, 8000, 0, 0, 4.0], [396, 396, 0, 427, 1.0]])
        t.report_gpus(db, dict(gpu=sample, gpu_rep_at=time.time()))
        jobs = t.rpc(dict(status=True))["status"]["jobs"]
        self.assertEqual((jobs["plain"][2], jobs["claimed"][2]), (15.0, 8.0))  # 4% of the GPU on a 0.5 share = 8%


    def test_inventory_status_and_sample(self):
        t.ioreg_gpu = lambda: IOREG_M4
        ram = t.host_mem_mb({})
        self.assertEqual(t.gpu_inventory({}), {0: int(ram * t.APPLE_GPU_MEM)})
        self.assertEqual(t.gpu_inventory({"gpus": ""}), {})  # config can still withhold it
        t._agx[0] = None
        t.ioreg_gpu_clients = lambda: ""
        self.assertEqual(t.gpu_procs(), ({0: [20, 1709]}, []))
        st = t.rpc(dict(status=True))["status"]
        self.assertEqual(([g["name"] for g in st["gpus"]], st["gpu_claimable"]), (["Apple M4 Pro (20-core GPU)"], [0]))

    def test_job_gpu_pct_reaches_status(self):
        """Without per-process readings (the first sample): the one job holding the GPU gets the GPU's utilization, over its share."""
        t.rpc(dict(submit=[job("g1", gpus=0.25)]))
        db = t.hdb()
        db.execute("UPDATE jobs SET state='running', pid=?, cores='0', gpu=? WHERE id='g1'", (os.getpid(), json.dumps([[0, 0.25, 2000]])))
        st = dict(gpu=(time.time(), {0: [20, 3000]}, []), gpu_rep_at=time.time())  # a fresh sample, no new one due
        t.report_gpus(db, st)
        self.assertEqual(t.rpc(dict(status=True))["status"]["jobs"]["g1"][2], 80.0)
        db.execute("UPDATE jobs SET state='done', pid=NULL WHERE id='g1'")
        t.report_gpus(db, st)
        self.assertEqual(t.meta(db, "jobgpu"), "{}")  # no GPU job left: nothing stale stays


class TestRpc(Base):
    def test_config_put_and_toggle_smt(self):
        """config_put sets some keys and keeps the rest; toggle_smt flips spread <-> pair over that rpc."""
        out = t.rpc(dict(config_put=dict(smt="pair")))
        self.assertEqual((out["config"]["smt"], out["config"]["cores"], out["config"]["name"]), ("pair", "0-1", "h1"))
        self.assertTrue(t.smt_pair(t.load_cfg()))
        self.assertIn("bad config smt", t.rpc(dict(config_put=dict(smt="both")))["config_error"])
        self.assertEqual(t.load_cfg()["smt"], "pair")  # a refused put leaves the file alone
        calls = []
        with mock.patch.object(t, "remote", lambda dest, args, inp: calls.append(json.loads(inp)) or json.dumps(t.rpc(json.loads(inp)))):
            self.assertEqual(t.toggle_smt("h1")[0], "spread")
            self.assertEqual(t.toggle_smt("h1")[0], "pair")
        self.assertEqual(calls[1], dict(config_put=dict(smt="spread")))
        self.assertTrue(t.rpc(dict(status=True))["status"]["topology"] is None)  # tests stub topology to flat

    def test_switching_smt_re_places_running_jobs(self):
        """L / a config change: running jobs keep their CPU count and move to the new placement, with an adjust event."""
        t.cpu_topology = lambda cfg: LLAMA2
        self.cfg({"name": "h1", "cores": "0-29"})
        t.rpc(dict(submit=[job("big", cpus=16), job("small", cpus=4)]))
        db = t.hdb()
        t.schedule(db, t.load_cfg(), [])
        db.execute("UPDATE jobs SET pid=4242 WHERE state='running'")
        cores = lambda jid: db.execute("SELECT cores FROM jobs WHERE id=?", (jid,)).fetchone()[0]
        self.assertEqual(t.cpu_list(t.parse_cores(cores("big"))), "0-15")
        self.assertEqual(t.relayout(db, t.load_cfg()), {})  # nothing changed: nothing moves
        self.cfg({"name": "h1", "cores": "0-29", "smt": "pair"})
        moved = t.relayout(db, t.load_cfg())
        self.assertEqual(moved["big"], "0-7,16-23")
        small = t.parse_cores(cores("small"))
        self.assertEqual((len(small), len({LLAMA2[c][0] for c in small}), {LLAMA2[c][1] for c in small}), (4, 2, {8}))
        ev = [e for e in self.fired if e["kind"] == "adjust" and e["job"] == "big"][-1]["data"]
        self.assertEqual((ev["why"], ev["after"]["cores"]), ("smt pair", "0,1,2,3,4,5,6,7,16,17,18,19,20,21,22,23"))
        self.cfg({"name": "h1", "cores": "0-29", "smt": "spread"})
        t.relayout(db, t.load_cfg())
        self.assertEqual(len({LLAMA2[c][0] for c in t.parse_cores(cores("big"))}), 16)  # back to 16 physical cores

    def test_apply_smt_remembers_the_mode_it_applied(self):
        """A switch made while no agent was running (or before an upgrade) is applied by the next agent."""
        t.cpu_topology = lambda cfg: LLAMA2
        self.cfg({"name": "h1", "cores": "0-29", "smt": "pair"})  # switched; this agent has never applied a mode
        t.rpc(dict(submit=[job("big", cpus=16)]))
        db = t.hdb()
        db.execute("INSERT INTO jobs(id, cmd, state, cpus, cores, pid, prio, created, cancel, gpus) "
                   "VALUES('old', 'x', 'running', 16, '0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15', 4242, 0, 0, 0, 0)")
        self.assertEqual(t.apply_smt(db, t.load_cfg()), {"old": "0-7,16-23"})
        self.assertEqual(t.meta(db, "smt"), "pair")
        self.assertEqual(t.apply_smt(db, t.load_cfg()), {})  # applied once, not every tick
        self.cfg({"name": "h1", "cores": "0-29"})
        self.assertEqual(len(t.apply_smt(db, t.load_cfg())), 1)
        self.assertEqual(t.meta(db, "smt"), "spread")

    def test_pair_host_places_both_threads_of_a_core(self):
        t.cpu_topology = lambda cfg: LLAMA2
        self.cfg({"name": "h1", "cores": "0-29", "smt": "pair"})
        t.rpc(dict(submit=[job("p16", cpus=16)]))
        db = t.hdb()
        t.schedule(db, t.load_cfg(), [])
        self.assertEqual(db.execute("SELECT cores FROM jobs WHERE id='p16'").fetchone()[0], "0,1,2,3,4,5,6,7,16,17,18,19,20,21,22,23")

    def test_submit_is_idempotent(self):
        req = dict(submit=[job("j1")])
        t.rpc(req)
        t.rpc(req)  # the server may re-send anything
        db = t.hdb()
        self.assertEqual(db.execute("SELECT count(*) FROM jobs").fetchone()[0], 1)
        self.assertEqual(self.kinds(), ["queued"])
        self.assertEqual(t.state_of(db, "j1"), "queued")

    def test_cancel_queued(self):
        t.rpc(dict(submit=[job("j1")]))
        t.rpc(dict(cancel=["j1"]))
        t.rpc(dict(cancel=["j1"]))
        self.assertEqual(t.state_of(t.hdb(), "j1"), "cancelled")
        self.assertEqual(self.kinds(), ["queued", "cancelled"])
        self.assertTrue(self.fired[-1]["data"]["final"])

    def test_cancel_running_only_sets_flag(self):
        t.rpc(dict(submit=[job("j1")]))
        db = t.hdb()
        db.execute("UPDATE jobs SET state='running' WHERE id='j1'")
        t.rpc(dict(cancel=["j1"]))
        r = db.execute("SELECT state, cancel FROM jobs WHERE id='j1'").fetchone()
        self.assertEqual((r[0], r[1]), ("running", 1))  # the watchdog kills it

    def test_withdraw_then_resubmit_requeues(self):
        t.rpc(dict(submit=[job("j1")]))
        out = t.rpc(dict(withdraw=["j1"]))
        self.assertEqual(out["withdrawn"], {"j1": "moved"})
        t.rpc(dict(submit=[job("j1", prio=7)]))
        r = t.hdb().execute("SELECT state, prio FROM jobs WHERE id='j1'").fetchone()
        self.assertEqual((r[0], r[1]), ("queued", 7))
        self.assertEqual(self.kinds(), ["queued", "moved", "queued"])

    def test_events_after_cursor(self):
        t.rpc(dict(submit=[job("j1"), job("j2")]))
        evs = t.rpc(dict(after=0))["events"]
        self.assertEqual([(e["job"], e["kind"]) for e in evs], [("j1", "queued"), ("j2", "queued")])
        self.assertEqual(t.rpc(dict(after=evs[0]["eid"]))["events"][0]["job"], "j2")
        self.assertEqual(t.rpc(dict(after=evs[-1]["eid"]))["events"], [])

    def test_prio_update(self):
        t.rpc(dict(submit=[job("j1")]))
        t.rpc(dict(prio={"j1": "9"}))
        self.assertEqual(t.hdb().execute("SELECT prio FROM jobs WHERE id='j1'").fetchone()[0], 9)
        self.assertEqual(self.fired[-1]["kind"], "update")

    def test_stall_toggle(self):
        t.rpc(dict(submit=[job("j1", stall=60)]))
        out = t.rpc(dict(stall_off={"j1": 1}))
        self.assertEqual(out["stall_toggle"], {"j1": "queued"})
        db = t.hdb()
        self.assertEqual(db.execute("SELECT stall, stall_off FROM jobs WHERE id='j1'").fetchone()[:], (60, 1))
        self.assertEqual(self.kinds(), ["queued", "update"])
        t.rpc(dict(stall_off={"j1": 1}))  # idempotent: no extra event
        self.assertEqual(len(self.kinds()), 2)
        t.rpc(dict(stall_off={"j1": 0}))
        self.assertEqual(db.execute("SELECT stall_off FROM jobs WHERE id='j1'").fetchone()[0], 0)
        self.assertEqual(db.execute("SELECT stall FROM jobs WHERE id='j1'").fetchone()[0], 60)  # limit kept

    def test_revives_dead_agent(self):
        t.agent_alive = lambda: False
        t.rpc({})
        self.assertIn(["agent"], self.launched)


class TestUserClaims(Base):
    """`tshed claim`: claims set by hand, on waiting and running jobs; auto-fit turns off."""

    def setUp(self):
        super().setUp()
        self.cfg({"name": "h1", "cores": "0-7", "mem": "16G"})
        self.repinned = []
        for p in (mock.patch.object(t, "repin", lambda sid, cores: self.repinned.append(cores)),
                  mock.patch.object(t, "gpu_inventory", lambda cfg: {0: 24000, 1: 24000})):
            p.start()
            self.addCleanup(p.stop)
        self.db = t.hdb()

    def running(self, jid, cores, mem=0, gpu=None, **kw):
        t.rpc(dict(submit=[job(jid, cpus=len(t.parse_cores(cores)), mem_mb=mem, **kw)]))
        self.db.execute("UPDATE jobs SET state='running', pid=4242, cores=?, mem_claim=?, gpu=? WHERE id=?",
                        (cores, mem or None, json.dumps(gpu) if gpu else None, jid))

    def row(self, jid):
        return self.db.execute("SELECT * FROM jobs WHERE id=?", (jid,)).fetchone()

    def claim(self, jid, **want):
        return t.rpc(dict(claims={jid: want}))["claimed"][jid]

    def test_waiting_job_takes_new_claims(self):
        t.rpc(dict(submit=[job("q", cpus=1, mem_mb=1000)]))
        self.assertEqual(self.claim("q", cpus=4, mem_mb=8000), "queued")
        r = self.row("q")
        self.assertEqual((r["cpus"], r["mem_mb"], r["adjust"]), (4, 8000, 0))

    def test_running_job_grows_and_shrinks_cores(self):
        self.running("r", "0,1")
        self.running("other", "2,3")
        self.assertEqual(self.claim("r", cpus=4), "running")
        cores = t.parse_cores(self.row("r")["cores"])
        self.assertEqual(len(cores), 4)
        self.assertFalse({2, 3} & set(cores))  # only free cores are added
        self.assertEqual(self.repinned[-1], self.row("r")["cores"])
        self.assertEqual(self.row("r")["adjust"], 0)
        self.claim("r", cpus=1)
        self.assertEqual(len(t.parse_cores(self.row("r")["cores"])), 1)
        self.assertIn("adjust", self.kinds())

    def test_running_job_refused_beyond_free_cores(self):
        self.running("r", "0-5")
        got = self.claim("r", cpus=10)
        self.assertTrue(got.startswith("error: 4 more cores wanted, 2 free"), got)
        self.assertEqual(self.row("r")["cores"], "0-5")  # unchanged

    def test_running_job_ram_within_free(self):
        self.running("r", "0", mem=2048)
        self.running("big", "1", mem=12 * 1024)
        self.assertEqual(self.claim("r", mem_mb=4096), "running")
        self.assertEqual((self.row("r")["mem_mb"], self.row("r")["mem_claim"]), (4096, 4096))
        got = self.claim("r", mem_mb=8192)  # 16G - 12G held by big = 4G
        self.assertTrue(got.startswith("error: 8G RAM wanted, 4G free"), got)

    def test_running_job_gpu_share_and_vram(self):
        self.running("g", "0", gpus=0.25, gpu=[[0, 0.25, 6000]])
        self.running("h", "1", gpus=0.5, gpu=[[0, 0.5, 12000]])
        self.assertEqual(self.claim("g", gpus=0.5, vram_mb=10000), "running")
        self.assertEqual(json.loads(self.row("g")["gpu"]), [[0, 0.5, 10000]])
        self.assertTrue(self.claim("g", gpus=0.75).startswith("error: GPU 0: 0.50 of it"))
        self.assertTrue(self.claim("g", gpus=2).startswith("error: a started job keeps its 1 GPU"))

    def test_finished_job_refused(self):
        t.rpc(dict(submit=[job("d")]))
        self.db.execute("UPDATE jobs SET state='done' WHERE id='d'")
        self.assertTrue(self.claim("d", cpus=2).startswith("error: d is done"))

    def test_parse_and_format_claims(self):
        want = t.parse_claims("-c 4 -m 8G -g 0.5 --vram 12G")
        self.assertEqual(want, dict(cpus=4, mem_mb=8192, gpus=0.5, vram_mb=12288))
        self.assertEqual(t.parse_claims(t.claims_text(want)), want)
        for bad in ("-c", "-x 3", "-c 0", "-g 1.5"):
            with self.subTest(text=bad), self.assertRaises(t.Fail):
                t.parse_claims(bad)

    def test_current_claims_of_a_running_job(self):
        j = dict(cores="0-3", cpus=2, mem_mb=4096, gpus=0.25, vram_mb=0, gpu=json.dumps([[1, 0.25, 6000]]))
        self.assertEqual(t.current_claims(j), dict(cpus=4, mem_mb=4096, gpus=0.25, vram_mb=6000))

    def test_watchdog_reads_raised_memory_limit(self):
        os.makedirs(os.path.join(self.home, "run"), exist_ok=True)
        hog = "%s -c 'b = bytearray(60 << 20); import time; time.sleep(3)'" % sys.executable  # 60 MB held
        t.rpc(dict(submit=[dict(job("m", mem_mb=20), cmd=hog)]))  # over its 20 MB limit until that is lifted
        def lift():  # as `tshed claim -m 0` would, from another process
            with contextlib.closing(sqlite3.connect(t.P("host.db"), isolation_level=None)) as db:
                db.execute("UPDATE jobs SET mem_mb=0 WHERE id='m'")
        raise_it = __import__("threading").Timer(0.5, lift)
        raise_it.start()
        self.addCleanup(raise_it.cancel)
        t.run_job("m")
        self.assertEqual(self.row("m")["state"], "done")


class TestProgressCmd(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory(prefix="tshed-test-")
        self.prog, self.cnt = (os.path.join(self._tmp.name, n) for n in ("j.progress", "j.count"))
        self.addCleanup(self._tmp.cleanup)

    def read(self, p):
        with open(p) as f:
            return f.read()

    def test_writes_checkpoint_and_count(self):
        with mock.patch.dict(os.environ, TINYSHED_PROGRESS=self.prog, TINYSHED_COUNT=self.cnt):
            t.progress_cmd(["3/10", "epoch"], 1.5e9, "tok")
            self.assertEqual((self.read(self.prog), self.read(self.cnt)), ("3/10 epoch\n", "1500000000 tok\n"))
            t.progress_cmd([], 2e9)  # --count alone leaves the checkpoint as it was
            self.assertEqual((self.read(self.prog), self.read(self.cnt)), ("3/10 epoch\n", "2000000000\n"))
            t.progress_cmd([])  # a bare call is still a heartbeat
            self.assertEqual(self.read(self.prog), "\n")
        self.assertEqual(t.parse_count(self.read(self.cnt)), (2e9, None))

    def test_outside_a_job_does_nothing_but_still_checks(self):
        with mock.patch.dict(os.environ, clear=True):
            self.assertEqual(t.progress_cmd(["x"], 5, "tok"), 0)
            for args in ((["x"], None, "tok"), (["x"], 5, "two words"), (["x"], float("inf"), None)):
                with self.subTest(args=args), self.assertRaises(t.Fail):
                    t.progress_cmd(*args)
        self.assertFalse(os.path.exists(self.cnt))


class TestStallHeartbeat(Base):
    def setUp(self):
        super().setUp()
        os.makedirs(os.path.join(self.home, "run"), exist_ok=True)  # the agent makes it; without it no checkpoint lands

    def test_watchdog_default_stall_survives_checkpoints(self):
        """--expect without --stall: the watchdog applies the default limit (was KeyError 'expect')."""
        cmd = 'printf "1/3 a\\n" > "$TINYSHED_PROGRESS"; sleep 1.5; printf "2/3 b\\n" > "$TINYSHED_PROGRESS"; sleep 1.5'
        t.rpc(dict(submit=[dict(job("w1"), cmd=cmd, expect=3600, stall=None)]))
        t.run_job("w1")
        self.assertEqual(t.hdb().execute("SELECT state FROM jobs WHERE id='w1'").fetchone()[0], "done")

    def test_watchdog_output_counts_as_checkpoint(self):
        """A job that prints is not stalled, with no progress file and a limit shorter than the run."""
        t.rpc(dict(submit=[dict(job("w2"), cmd="for i in 1 2 3 4; do echo $i; sleep 0.6; done", stall=1.5)]))
        t.run_job("w2")
        self.assertEqual(t.hdb().execute("SELECT state FROM jobs WHERE id='w2'").fetchone()[0], "done")

    def test_watchdog_records_count_and_rate(self):
        """--count samples become the job's count, unit and average rate; a count write is a heartbeat too."""
        cmd = 'for i in 0 1 2 3; do printf "%d tok\\n" $((i * 100)) > "$TINYSHED_COUNT"; sleep 1.1; done'
        t.rpc(dict(submit=[dict(job("c1"), cmd=cmd, stall=2)]))
        t.run_job("c1")
        r = t.hdb().execute("SELECT state, cnt, cnt_unit, rate, rate_avg FROM jobs WHERE id='c1'").fetchone()
        self.assertEqual((r["state"], r["cnt"], r["cnt_unit"]), ("done", 300, "tok"))
        self.assertTrue(60 < r["rate_avg"] < 150, r["rate_avg"])  # 300 tok over ~3.3 s
        self.assertTrue(60 < r["rate"] < 150, r["rate"])

    def test_watchdog_rate_leaves_out_paused_time(self):
        cmd = 'i=0; while [ $i -le 20 ]; do printf "%d\\n" $((i * 10)) > "$TINYSHED_COUNT"; i=$((i + 1)); sleep 0.25; done'
        t.rpc(dict(submit=[dict(job("c2"), cmd=cmd)]))

        def set_(sql):
            with contextlib.closing(sqlite3.connect(t.P("host.db"), isolation_level=None)) as db:
                db.execute(sql)
        timers = [threading.Timer(1.5, set_, ("UPDATE jobs SET pause=1 WHERE id='c2'",)),  # as rpc pause would
                  threading.Timer(5.5, set_, ("UPDATE jobs SET pause=0, state='running', cores='0' WHERE id='c2'",))]  # the agent
        for x in timers:
            x.start()
            self.addCleanup(x.cancel)
        t.run_job("c2")
        r = t.hdb().execute("SELECT state, cnt, rate_avg, paused_s FROM jobs WHERE id='c2'").fetchone()
        self.assertEqual((r["state"], r["cnt"]), ("done", 200))
        self.assertTrue(25 < r["rate_avg"] < 55, r["rate_avg"])  # ~40/s running; ~20/s if the ~3 s pause counted

    def test_watchdog_silent_job_stalls(self):
        t.rpc(dict(submit=[dict(job("w3"), cmd="sleep 4", stall=1.5)]))
        t.run_job("w3")
        self.assertEqual(t.hdb().execute("SELECT state FROM jobs WHERE id='w3'").fetchone()[0], "stalled")

    def test_agent_refreshes_only_stall_off_jobs(self):
        db = t.hdb()
        t.rpc(dict(submit=[job("off", stall_off=1), job("on")]))
        db.execute("UPDATE jobs SET state='running'")
        paths = {}
        for jid in ("off", "on"):
            p = os.path.join(self.home, "run", jid + ".progress")
            os.makedirs(os.path.dirname(p), exist_ok=True)
            with open(p, "w") as f:
                f.write("1/3 epoch")
            paths[jid] = p
        before = {jid: os.stat(p).st_mtime_ns for jid, p in paths.items()}
        time.sleep(0.01)
        t.keep_stalls_off(db)
        self.assertGreater(os.stat(paths["off"]).st_mtime_ns, before["off"])
        self.assertEqual(os.stat(paths["on"]).st_mtime_ns, before["on"])
        with open(paths["off"]) as f:
            self.assertEqual(f.read(), "1/3 epoch")  # the checkpoint text is unchanged
        db.execute("UPDATE jobs SET stall_off=0 WHERE id='off'")
        after = os.stat(paths["off"]).st_mtime_ns
        time.sleep(0.01)
        t.keep_stalls_off(db)
        self.assertEqual(os.stat(paths["off"]).st_mtime_ns, after)  # toggling back on stops the heartbeat


class TestFinish(Base):
    def start(self, jid="j1", **kw):
        t.rpc(dict(submit=[job(jid, **kw)]))
        db = t.hdb()
        db.execute("UPDATE jobs SET state='running', attempt=attempt+1, started=? WHERE id=?", (time.time(), jid))
        return db

    def test_retryable_failure_requeues_with_backoff(self):
        db = self.start(retries=2, retry_delay=30)
        t.finish(db, "j1", "error", rc=1)
        r = db.execute("SELECT state, not_before FROM jobs WHERE id='j1'").fetchone()
        self.assertEqual(r[0], "queued")
        self.assertAlmostEqual(r[1] - time.time(), 30, delta=2)
        self.assertFalse(self.fired[-1]["data"]["final"])
        db.execute("UPDATE jobs SET state='running', attempt=2 WHERE id='j1'")
        t.finish(db, "j1", "error", rc=1)
        self.assertAlmostEqual(db.execute("SELECT not_before FROM jobs WHERE id='j1'").fetchone()[0] - time.time(), 60, delta=2)

    def test_retries_exhausted_is_final(self):
        db = self.start(retries=0)
        t.finish(db, "j1", "error", rc=1)
        self.assertEqual(t.state_of(db, "j1"), "error")
        self.assertTrue(self.fired[-1]["data"]["final"])

    def test_not_in_retry_on_is_final(self):
        db = self.start(retries=3, retry_on="error")
        t.finish(db, "j1", "timeout")
        self.assertEqual(t.state_of(db, "j1"), "timeout")

    def test_cancel_flag_wins_over_failure(self):
        db = self.start(retries=3)
        db.execute("UPDATE jobs SET cancel=1 WHERE id='j1'")
        t.finish(db, "j1", "error", rc=143)
        self.assertEqual(t.state_of(db, "j1"), "cancelled")

    def test_final_log_is_compressed(self):
        db = self.start()
        os.makedirs(os.path.join(self.home, "logs"), exist_ok=True)
        with open(os.path.join(self.home, "logs", "j1.log"), "w") as f:
            f.write("line one\nlast line\n")
        t.finish(db, "j1", "done", rc=0)
        self.assertFalse(os.path.exists(os.path.join(self.home, "logs", "j1.log")))
        self.assertTrue(os.path.exists(os.path.join(self.home, "logs", "j1.log.zst")))
        self.assertTrue(t.log_tail("j1").endswith("last line\n"))
        self.assertEqual(t.log_tail("j1", 5), "line\n")


class TestSchedule(Base):
    def queue(self, *specs):
        t.rpc(dict(submit=[job(jid, **kw) for jid, kw in specs]))
        return t.hdb()

    def started(self, db):
        return sorted(r[0] for r in db.execute("SELECT id FROM jobs WHERE state='running'"))

    def test_priority_order(self):
        db = self.queue(("lo", dict(prio=1)), ("hi", dict(prio=5)))
        t.schedule(db, dict(cores="0"), [])
        self.assertEqual(self.started(db), ["hi"])
        self.assertEqual(self.launched, [["_run", "hi"]])

    def test_no_backfill_past_a_job_that_does_not_fit(self):
        db = self.queue(("big", dict(prio=5, cpus=2)), ("small", dict(prio=1, cpus=1)))
        db.execute("INSERT INTO jobs(id, state, cores, cpus, prio, created) VALUES('busy', 'running', '0', 1, 0, 0)")
        t.schedule(db, dict(cores="0-1"), [])
        self.assertEqual(self.started(db), ["busy"])

    def test_forced_job_starts_on_busy_cores(self):
        db = self.queue(("big", dict(prio=5, cpus=2)), ("small", dict(prio=1, cpus=1)))
        db.execute("INSERT INTO jobs(id, state, cores, cpus, prio, created) VALUES('busy', 'running', '0,1', 2, 0, 0)")
        t.rpc(dict(force=["small"]))
        t.schedule(db, dict(cores="0-1"), [])
        self.assertEqual(self.started(db), ["busy", "small"])

    def test_cores_are_pinned_disjointly(self):
        db = self.queue(("a", dict(cpus=1)), ("b", dict(cpus=1)), ("c", dict(cpus=1)))
        t.schedule(db, dict(cores="0-1"), [])
        cores = sorted(r[0] for r in db.execute("SELECT cores FROM jobs WHERE state='running'"))
        self.assertEqual(cores, ["0", "1"])
        self.assertEqual(t.used_cores(db), {0, 1})

    def test_backoff_is_respected(self):
        db = self.queue(("a", {}))
        db.execute("UPDATE jobs SET not_before=? WHERE id='a'", (time.time() + 60,))
        t.schedule(db, dict(cores="0"), [])
        self.assertEqual(self.started(db), [])


class TestCheckDisk(Base):
    def setUp(self):
        super().setUp()
        self.free = {"~": 1.0, "/tmp": 50.0}
        t.disk_free = lambda: dict(self.free)
        self.db = t.hdb()

    def disk_events(self):
        return self.db.execute("SELECT count(*) FROM events WHERE kind='critical_disk'").fetchone()[0]

    def test_alerts_once_then_rate_limits(self):
        t.check_disk(self.db)
        t.check_disk(self.db)
        self.assertEqual(self.disk_events(), 1)
        self.assertEqual(self.kinds(), ["critical_disk"])
        ev = self.fired[0]
        self.assertIsNone(ev["job"])
        self.assertEqual(ev["data"], {"~": 1.0, "min_gb": t.DISK_MIN_GB})

    def test_rewarns_after_interval(self):
        t.check_disk(self.db)
        t.meta(self.db, "disk_warn", time.time() - t.DISK_REWARN_S - 1)
        t._disk_warned[0] = 0.0
        t.check_disk(self.db)
        self.assertEqual(self.disk_events(), 2)

    def test_recovery_writes_once_and_rearms(self):
        t.check_disk(self.db)
        self.free["~"] = 100.0
        writes = []
        self.db.set_trace_callback(lambda q: writes.append(q) if q.split()[0] in ("INSERT", "DELETE", "UPDATE") else None)
        for _ in range(5):
            t.check_disk(self.db)
        self.db.set_trace_callback(None)
        self.assertEqual(len(writes), 1)  # one delete, not a write per tick
        self.assertIsNone(t.meta(self.db, "disk_warn"))
        self.free["~"] = 1.0
        t.check_disk(self.db)
        self.assertEqual(self.disk_events(), 2)  # a new drop alerts at once

    def test_full_disk_still_fires_hook(self):
        def full(db):
            raise sqlite3.OperationalError("database or disk is full")
        t.tx = full
        t.check_disk(self.db)
        t.check_disk(self.db)  # rate-limited in memory although nothing could be stored
        self.assertEqual(self.kinds(), ["critical_disk"])
        self.assertIsNone(self.fired[0]["eid"])

    def test_status_reports_disk_without_note(self):
        self.free["~"] = 0.5
        st = t.status(self.db, dict(cores="0"))
        self.assertEqual(st["disk_free"]["~"], 0.5)
        self.assertFalse(any("disk" in w for w in st["warnings"]))  # the red Disk cell says it


# ───────────────────────────────────────────────────────────────── server db

class ServerBase(Base):
    def setUp(self):
        super().setUp()
        self.db = t.sdb()
        self.db.execute("INSERT INTO hosts(name, dest) VALUES('h1', 'local:/nowhere')")

    def ev(self, eid, jid="j1", kind="queued", state="queued", **data):
        return dict(eid=eid, ts=time.time(), job=jid, kind=kind,
                    data=dict(id=jid, prio=0, state=state, created=1.0, **data) if jid else data)


class TestIngest(ServerBase):
    def test_exactly_once(self):
        evs = [self.ev(1), self.ev(2, kind="start", state="running")]
        self.assertEqual(t.ingest(self.db, "h1", "E", evs), 2)
        self.assertEqual(t.ingest(self.db, "h1", "E", evs), 2)  # pull and phone-home overlap
        self.assertEqual(self.db.execute("SELECT count(*) FROM events").fetchone()[0], 2)
        self.assertEqual(self.kinds(), ["queued", "start"])
        self.assertEqual(self.db.execute("SELECT state, sent FROM jobs WHERE id='j1'").fetchone()[:], ("running", 1))

    def test_out_of_order_keeps_newest_state(self):
        t.ingest(self.db, "h1", "E", [self.ev(2, kind="done", state="done")])
        t.ingest(self.db, "h1", "E", [self.ev(1, kind="start", state="running")])
        self.assertEqual(self.db.execute("SELECT state FROM jobs WHERE id='j1'").fetchone()[0], "done")

    def test_host_level_event_has_no_job_row(self):
        t.ingest(self.db, "h1", "E", [self.ev(1, jid=None, kind="critical_disk", **{"~": 1.0})])
        self.assertEqual(self.db.execute("SELECT count(*) FROM jobs").fetchone()[0], 0)
        self.assertEqual(self.kinds(), ["critical_disk"])
        self.assertEqual(self.fired[0]["host"], "h1")

    def test_new_epoch_resends_unfinished_jobs(self):
        t.ingest(self.db, "h1", "E1", [self.ev(1)])
        cursor = t.ingest(self.db, "h1", "E2", [self.ev(5, kind="start", state="running")])
        self.assertEqual(cursor, 0)  # events read against the stale cursor are dropped
        r = self.db.execute("SELECT state, sent, eid FROM jobs WHERE id='j1'").fetchone()
        self.assertEqual(r[:], ("pending", 0, 0))
        self.assertEqual(self.db.execute("SELECT count(*) FROM events").fetchone()[0], 0)

    def test_unknown_host(self):
        with self.assertRaises(t.Fail):
            t.ingest(self.db, "ghost", "E", [])


class TestServerJobs(ServerBase):
    def add(self, name, host=None, **spec):
        return t.add_job(self.db, dict(name=name, cmd="true", **spec), host=host)

    def test_add_job_unknown_host(self):
        with self.assertRaises(t.Fail):
            self.add("x", host="ghost")

    def test_migrates_old_server_db(self):
        """A server.db from before the indexes keeps its rows and gains them on connect; the first, mis-ordered
        per-host index goes."""
        self.db.close()
        for suffix in ("", "-wal", "-shm"):
            with contextlib.suppress(FileNotFoundError):
                os.remove(os.path.join(self.home, "server.db" + suffix))
        db = sqlite3.connect(os.path.join(self.home, "server.db"))
        db.executescript("CREATE TABLE jobs(id TEXT PRIMARY KEY, host TEXT, prio INT, state TEXT, created REAL,"
                         " sent INT DEFAULT 0, cancel INT DEFAULT 0, eid INT DEFAULT 0, j TEXT, stage TEXT);"
                         "CREATE INDEX jobs_out ON jobs(host, state, sent, cancel);"
                         "INSERT INTO jobs(id, host, state) VALUES('old1', 'h1', 'done');")
        db.close()
        db = t.sdb()
        idx = {r[1] for r in db.execute("PRAGMA index_list(jobs)")}
        self.assertTrue({"jobs_host", "jobs_queue"} <= idx)
        self.assertNotIn("jobs_out", idx)
        self.assertEqual(db.execute("SELECT state FROM jobs WHERE id='old1'").fetchone()[0], "done")
        db.close()

    def test_per_host_queries_use_the_whole_index(self):
        """The three per-host sync queries match every column of jobs_host, the cancel one too (state last)."""
        plan = lambda q, args: " ".join(r[3] for r in self.db.execute("EXPLAIN QUERY PLAN " + q, args))
        terminal = ",".join("?" * len(t.TERMINAL))
        for q, args, cols in (("SELECT id FROM jobs WHERE host=? AND sent=0 AND cancel=0 AND state='pending'", ("h1",),
                               "host=? AND sent=? AND cancel=? AND state=?"),
                              ("SELECT id FROM jobs WHERE host=? AND sent=1 AND cancel=1 AND state NOT IN (%s)" % terminal,
                               ("h1",) + t.TERMINAL, "host=? AND sent=? AND cancel=?"),
                              ("SELECT j FROM jobs WHERE host=? AND sent=0 AND state='pending'", ("h1",), "host=? AND sent=?")):
            with self.subTest(q=q):
                self.assertIn("USING INDEX jobs_host (%s" % cols, plan(q, args))

    def test_resolve(self):
        a = t.add_job(self.db, dict(name="train", cmd="true"), jid="abc12345")
        b = t.add_job(self.db, dict(name="train", cmd="true"), jid="abd99999")
        self.assertEqual(t.resolve(self.db, "abc"), a)
        with self.assertRaises(t.Fail):
            t.resolve(self.db, "ab")  # ambiguous prefix
        with self.assertRaises(t.Fail):
            t.resolve(self.db, "train")  # two unfinished jobs share the name
        self.db.execute("UPDATE jobs SET state='done' WHERE id=?", (a,))
        self.assertEqual(t.resolve(self.db, "train"), b)  # the unfinished one wins
        with self.assertRaises(t.Fail):
            t.resolve(self.db, "nothing")

    def test_set_stall_off_on_waiting_job(self):
        jid = self.add("x", stall=120)
        self.assertEqual(t.set_stall_off(self.db, jid, True), "waiting")
        blob = t._blob(self.db.execute("SELECT * FROM jobs WHERE id=?", (jid,)).fetchone())
        self.assertEqual((blob["stall"], blob["stall_off"]), (120, 1))
        self.assertEqual(t.set_stall_off(self.db, jid, False), "waiting")
        blob = t._blob(self.db.execute("SELECT * FROM jobs WHERE id=?", (jid,)).fetchone())
        self.assertEqual(blob["stall_off"], 0)
        self.db.execute("UPDATE jobs SET state='done' WHERE id=?", (jid,))
        with self.assertRaises(t.Fail):
            t.set_stall_off(self.db, jid, True)

    def test_cancel_unsent_job_never_reaches_host(self):
        jid = self.add("x")
        t.cancel(self.db, jid)
        self.assertEqual(self.db.execute("SELECT state, cancel FROM jobs WHERE id=?", (jid,)).fetchone()[:], ("cancelled", 1))
        self.assertEqual(self.kinds(), ["cancelled"])

    def test_force_cancel_of_running_job_is_final_on_the_server(self):
        jid = self.add("x")
        self.db.execute("UPDATE jobs SET state='running', sent=1 WHERE id=?", (jid,))
        t.cancel(self.db, jid, force=True)
        self.assertEqual(self.db.execute("SELECT state, cancel FROM jobs WHERE id=?", (jid,)).fetchone()[:], ("cancelled", 1))
        self.assertEqual(self.kinds(), ["cancelled"])
        self.assertTrue(self.fired[-1]["data"]["final"])

    def status(self, name, free, cores=None, queued=0, seen=None, err=None):
        self.db.execute("INSERT OR REPLACE INTO hosts(name, dest, seen, err, status) VALUES(?,?,?,?,?)",
                        (name, "local", time.time() if seen is None else seen, err,
                         json.dumps(dict(free=free, cores=cores or free, queued_cpus=queued))))

    def test_dispatch_picks_most_idle_live_host(self):
        self.status("h1", 2)
        self.status("h2", 8)
        self.status("stale", 64, seen=time.time() - 3600)
        self.status("down", 64, err="unreachable")
        jid = self.add("x", cpus=2)
        self.assertEqual(t.dispatch(self.db), {"h2"})
        self.assertEqual(self.db.execute("SELECT host FROM jobs WHERE id=?", (jid,)).fetchone()[0], "h2")

    def test_dispatch_counts_unsent_jobs(self):
        self.status("h1", 4)
        for i in range(3):
            self.add("x%d" % i, cpus=2)
        t.dispatch(self.db)
        hosts = [r[0] for r in self.db.execute("SELECT host FROM jobs ORDER BY created")]
        self.assertEqual(hosts, ["h1", "h1", None])  # the third does not fit: it waits on the server

    def test_dispatch_priority_first(self):
        self.status("h1", 1)
        lo = self.add("lo", prio=0)
        hi = self.add("hi", prio=9)
        t.dispatch(self.db)
        placed = {r[0]: r[1] for r in self.db.execute("SELECT id, host FROM jobs")}
        self.assertEqual((placed[hi], placed[lo]), ("h1", None))


class TestJobList(ServerBase):
    """The dashboard's cached job list must always equal a fresh load_jobs: order, counts, search, positions."""

    def setUp(self):
        super().setUp()
        self.rng = __import__("random").Random(7)
        self.cache = t.JobList()
        self.clocks = t.host_clocks([])

    def add(self, n):
        for _ in range(n):
            t.add_job(self.db, dict(name=self.rng.choice(["train", "eval", "sweep"]), cmd="python run.py --seed %d" % self.rng.randrange(99),
                                    prio=self.rng.randrange(3), owner=self.rng.choice(["clau-a-x", "maki-b-y", None])))

    def churn(self, n):
        """What syncs do to rows: state changes (with an end time), re-prioritising, being placed on a host."""
        ids = [r[0] for r in self.db.execute("SELECT id FROM jobs")]
        for jid in self.rng.sample(ids, min(n, len(ids))):
            b = t.unpack(self.db.execute("SELECT j FROM jobs WHERE id=?", (jid,)).fetchone()[0])
            state = self.rng.choice(["pending", "queued", "running", "done", "error", "cancelled"])
            b.update(state=state, ended=time.time() + self.rng.random() if state in t.TERMINAL else None,
                     started=time.time() if state != "pending" else None)
            self.db.execute("UPDATE jobs SET state=?, prio=?, host=?, j=? WHERE id=?",
                            (state, self.rng.randrange(3), self.rng.choice([None, "h1"]), t.pack(b), jid))

    def check(self):
        self.cache.refresh(self.db, self.clocks)
        fresh = t.load_jobs(self.db, [])
        self.assertEqual([j["id"] for j in self.cache.jobs], [j["id"] for j in fresh])
        want = {}
        for j in fresh:
            want[j["state"]] = want.get(j["state"], 0) + 1
        self.assertEqual({k: v for k, v in self.cache.counts.items() if v}, want)
        for query, hide in (("", True), ("train", False), ("train 1", False), ("clau", True), ("nothing-matches", False)):
            words = query.lower().split()
            expect = [j["id"] for j in fresh if not (hide and j["state"] in t.TERMINAL)
                      and all(w in ("%s %s %s %s %s %s" % (j["state"], j["host"], j["id"], j.get("name") or "", j["cmd"],
                                                         j.get("owner") or "")).lower() for w in words)]
            with self.subTest(query=query, hide=hide):
                shown = self.cache.shown(query, hide)
                self.assertEqual([j["id"] for j in shown], expect)
                for n in (0, len(shown) // 2, len(shown) - 1) if shown else ():
                    self.assertEqual(self.cache.position(shown, shown[n]["id"]), n)

    def test_rev_counts_every_insert_and_update(self):
        self.add(2)
        revs = [r[0] for r in self.db.execute("SELECT rev FROM jobs ORDER BY rev")]
        self.assertEqual(revs, [1, 2])
        self.db.execute("UPDATE jobs SET prio=5 WHERE rev=1")
        self.assertEqual(sorted(r[0] for r in self.db.execute("SELECT rev FROM jobs")), [2, 3])

    def test_old_server_db_gains_revs(self):
        self.db.execute("DROP TRIGGER jobs_rev_insert")
        self.db.execute("DROP TRIGGER jobs_rev_update")
        self.db.execute("DROP INDEX jobs_rev")
        self.db.execute("ALTER TABLE jobs DROP COLUMN rev")
        self.db.execute("INSERT INTO jobs(id, state, created, j) VALUES('old1', 'done', 1, ?)", (t.pack(dict(t.SPEC, id="old1", cmd="x", created=1.0)),))
        db = t.sdb()
        self.assertEqual(db.execute("SELECT rev FROM jobs WHERE id='old1'").fetchone()[0], 0)
        self.cache.refresh(db, self.clocks)  # rev 0 rows load on the first refresh
        self.assertEqual([j["id"] for j in self.cache.jobs], ["old1"])
        db.execute("UPDATE jobs SET state='error' WHERE id='old1'")
        self.assertGreater(db.execute("SELECT rev FROM jobs WHERE id='old1'").fetchone()[0], 0)

    def test_incremental_changes_match_a_full_load(self):
        self.add(120)
        self.check()  # first load: bulk
        for _ in range(12):  # small batches: each row moved into place
            self.churn(5)
            self.add(2)
            self.check()

    def test_bulk_changes_match_a_full_load(self):
        self.add(50)
        self.check()
        t.JobList.BULK, saved = 4, t.JobList.BULK
        try:
            self.churn(30)
            self.check()
        finally:
            t.JobList.BULK = saved

    def test_quiet_frames_read_nothing(self):
        self.add(10)
        self.assertTrue(self.cache.refresh(self.db, self.clocks))
        self.assertFalse(self.cache.refresh(self.db, self.clocks))
        first = self.cache.shown("train", False)
        self.assertIs(self.cache.shown("train", False), first)  # same search, no change: the same list

    def test_growing_search_narrows_previous_matches(self):
        self.add(40)
        self.cache.refresh(self.db, self.clocks)
        wide = self.cache.shown("python", False)
        narrow = self.cache.shown("python run.py --seed 1", False)
        self.assertTrue(set(map(id, narrow)) <= set(map(id, wide)))
        self.assertEqual([j["id"] for j in self.cache.shown("python", False)], [j["id"] for j in wide])  # shrinking: from scratch


# ───────────────────────────────────────────────────────────────── rendering and cli

class TestGpu(unittest.TestCase):
    def test_parse_gpu(self):
        self.assertEqual(t.parse_gpu("0, NVIDIA GeForce RTX 4070 Ti SUPER, 88, 9318, 16376, 238.63"),
                         dict(index=0, name="NVIDIA GeForce RTX 4070 Ti SUPER", util=88, mem_used=9318, mem_total=16376, power=238.63))
        g = t.parse_gpu("1, NVIDIA H100 80GB HBM3, [N/A], [N/A], 81559, [N/A]")  # unreported fields do not drop the GPU
        self.assertEqual((g["index"], g["util"], g["mem_used"], g["mem_total"], g["power"]), (1, None, None, 81559, None))

    def test_gpu_cell(self):
        g = lambda i, u, mu, mt: dict(index=i, name="NVIDIA RTX A6000", util=u, mem_used=mu, mem_total=mt, power=100.0)
        cases = (([], "-"),
                 ([g(0, 88, 9318, 12282)], "88% 9.1/12G :0"),
                 ([g(0, None, None, 81559)], "?% ?/80G :0"),
                 ([dict(util=50, mem_used=1000, mem_total=8000)], "50% 1.0/7.8G"),  # host not yet upgraded: no index
                 ([g(1, 0, 300, 24576), g(0, 100, 24000, 24564)], "100% 23/24G | 0% 0.3/24G"),  # index order
                 ([g(0, 7, 100, 8192), g(1, None, None, 8192), g(2, 50, 4096, 0)], "7% 0.1/8.0G | ?% ?/8.0G | 50%"))
        for gpus, want in cases:
            with self.subTest(want=want):
                self.assertEqual(t.gpu_cell(gpus), want)

    def test_gpu_width_fits_the_widest_host(self):
        hosts = [dict(s={}), dict(s=dict(gpus=[dict(index=0, util=5, mem_used=1, mem_total=8192)])),
                 dict(s=dict(gpus=[dict(index=i, util=100, mem_used=80000, mem_total=81559) for i in range(8)]))]
        self.assertEqual(t.gpu_width(hosts[:1]), 3)
        self.assertEqual(t.gpu_width(hosts), len(t.gpu_cell(hosts[2]["s"]["gpus"])))

class TestPower(Base):
    def setUp(self):
        super().setUp()
        self._rapl, t.RAPL = t.RAPL, os.path.join(self.home, "powercap")
        self._system_w, t.system_w = t.system_w, lambda: None
        self.db = t.hdb()

    def tearDown(self):
        t.RAPL, t.system_w = self._rapl, self._system_w
        super().tearDown()

    def domain(self, n, uj, name="package-0", mode=0o644):
        d = os.path.join(t.RAPL, n)
        os.makedirs(d, exist_ok=True)
        for f, v in (("energy_uj", uj), ("name", name), ("max_energy_range_uj", 262143328850)):
            with open(os.path.join(d, f), "w") as fh:
                fh.write("%s\n" % v)
        os.chmod(os.path.join(d, "energy_uj"), mode)

    def poll(self, dt=1.0):
        """Two readings dt apart: the first only stores a baseline."""
        t.rapl_w(self.db)
        prev = json.loads(t.meta(self.db, "power"))
        t.meta(self.db, "power", json.dumps(dict(prev, ts=prev["ts"] - dt)))

    def test_domains_skip_subdomains_and_mmio(self):
        for n in ("intel-rapl:0", "intel-rapl:0:0", "intel-rapl:1", "intel-rapl-mmio:0"):
            self.domain(n, 0)
        self.assertEqual(t.rapl_domains(), ["intel-rapl:0", "intel-rapl:1"])

    def test_packages_summed(self):
        self.domain("intel-rapl:0", 1_000_000)
        self.domain("intel-rapl:1", 1_000_000, "package-1")
        self.domain("intel-rapl-mmio:0", 1_000_000)  # same package again: must not double the reading
        self.poll()
        for n, uj in (("intel-rapl:0", 41_000_000), ("intel-rapl:1", 21_000_000), ("intel-rapl-mmio:0", 41_000_000)):
            self.domain(n, uj)
        w, kind = t.rapl_w(self.db)
        self.assertEqual(kind, "cpu")
        self.assertAlmostEqual(w, 60, delta=1)

    def test_psys_is_the_whole_machine(self):
        self.domain("intel-rapl:0", 0)
        self.domain("intel-rapl:1", 0, "psys")
        self.poll()
        self.domain("intel-rapl:0", 20_000_000)
        self.domain("intel-rapl:1", 35_000_000, "psys")
        w, kind = t.rapl_w(self.db)
        self.assertEqual(kind, "system")
        self.assertAlmostEqual(w, 35, delta=1)

    def test_counter_wrap(self):
        self.domain("intel-rapl:0", 262143328850 - 5_000_000)
        self.poll()
        self.domain("intel-rapl:0", 5_000_000)
        self.assertAlmostEqual(t.rapl_w(self.db)[0], 10, delta=0.5)

    def test_first_reading_is_only_a_baseline(self):
        self.domain("intel-rapl:0", 1)
        self.assertEqual(t.rapl_w(self.db), (None, None))

    @unittest.skipIf(os.geteuid() == 0, "root reads anything")
    def test_unreadable_rapl(self):
        self.domain("intel-rapl:0", 1, mode=0o400)
        os.chmod(os.path.join(t.RAPL, "intel-rapl:0", "energy_uj"), 0)
        self.assertIs(t.rapl_readable(), False)
        self.assertEqual(t.rapl_w(self.db), (None, None))
        self.assertIn("RAPL", t.install_notes(dict(agent=True, taskset=True, boot="systemd", mosh=True, rapl=False)))

    def test_no_rapl(self):
        self.assertIsNone(t.rapl_readable())
        self.assertEqual(t.power_parts(self.db, []), {})

    def test_parts_cpu_plus_gpu(self):
        self.domain("intel-rapl:0", 0)
        self.poll()
        self.domain("intel-rapl:0", 65_000_000)
        parts = t.power_parts(self.db, [dict(power=200.0), dict(power=39.0), dict(power=None)])
        self.assertAlmostEqual(parts["cpu"], 65, delta=1)
        self.assertEqual(parts["gpu"], 239.0)

    def test_parts_gpu_only_when_rapl_unreadable(self):
        self.assertEqual(t.power_parts(self.db, [dict(power=238.63)]), {"gpu": 238.63})

    def test_system_reading_already_includes_gpu(self):
        t.system_w = lambda: 90.0  # battery / macOS
        self.assertEqual(t.power_parts(self.db, [dict(power=50.0)]), {"system": 90.0})

    IOREG = """+-o AppleSmartBattery  <class AppleSmartBattery, id 0x1000>
    {
      "CurrentCapacity" = %d
      "TimeRemaining" = %d
      "Amperage" = %d
      "ExternalConnected" = %s
      "AppleRawBatteryVoltage" = 12000
      "BatteryInstalled" = Yes
      "MaxCapacity" = %d
      "AdapterDetails" = {"Watts"=65,"Current"=3250}
    }
"""

    def test_parse_battery(self):
        b = t.parse_battery(self.IOREG % (70, 63, -1000, "No", 100))
        self.assertEqual(b, dict(pct=70, on_battery=True, eta_min=63, watts=12.0))
        self.assertEqual(t.parse_battery(self.IOREG % (70, 63, (1 << 64) - 1000, "No", 100))["watts"], 12.0)  # unsigned print
        self.assertIsNone(t.parse_battery(self.IOREG % (70, 65535, -1000, "No", 100))["eta_min"])  # still estimating
        self.assertEqual(t.parse_battery(self.IOREG % (96, 19, 1555, "Yes", 100)),  # charging: 19 is time to full
                         dict(pct=96, on_battery=False, eta_min=None, watts=None))
        self.assertEqual(t.parse_battery(self.IOREG % (3500, 63, -1000, "No", 5000))["pct"], 70)  # intel macs: mAh
        self.assertIsNone(t.parse_battery(""))  # desktop, or not macOS

    def test_system_w_macos(self):
        t.ioreg_battery = lambda: self.IOREG % (70, 63, -1000, "No", 100)
        self.assertEqual(self._system_w(), 12.0)  # on battery: the discharge rate
        self.assertEqual(t.status(self.db, dict(cores="0"))["battery"], dict(pct=70, on_battery=True, eta_min=63))
        t.ioreg_battery = lambda: self.IOREG % (96, 19, 1555, "Yes", 100)
        self.assertEqual(self._system_w(), 65)  # on mains: the charger's rating
        t.ioreg_battery = lambda: ""
        self.assertIsNone(self._system_w())
        self.assertIsNone(t.status(self.db, dict(cores="0"))["battery"])

    def test_parse_dvfs(self):
        pair = lambda f: f.to_bytes(4, "little").hex() + "2a030000"
        table = lambda n, fs: '    | "voltage-states%d-sram" = <%s>\n' % (n, "".join(map(pair, fs)))
        m4 = table(1, [1020000, 2592000]) + table(5, [1260000, 4512000]) + table(9, [0, 99999999])  # kHz; 9 is not a CPU
        self.assertEqual(t.parse_dvfs(m4), 4.512)
        self.assertEqual(t.parse_dvfs(table(1, [600000000, 2064000000]) + table(5, [600000000, 3204000000])), 3.204)  # M1: Hz
        self.assertIsNone(t.parse_dvfs(""))

    def test_parse_vm_stat(self):
        out = ("Mach Virtual Memory Statistics: (page size of 16384 bytes)\nPages free:      22680.\n"
               "Pages active:   461689.\nPages inactive:  458241.\nPages speculative:  3369.\nPages wired down:  201149.\n")
        self.assertEqual(t.parse_vm_stat(out), (22680 + 458241 + 3369) * 16384 >> 20)
        self.assertIsNone(t.parse_vm_stat(""))
        t.vm_stat = lambda: out
        self.assertEqual(t.status(self.db, dict(cores="0"))["mem_avail_mb"], 7567)

    def test_battery_note(self):
        bat = lambda **kw: dict(battery=dict(dict(pct=70, on_battery=True, eta_min=63), **kw))
        self.assertEqual(t.battery_note(bat()), "battery 70%, 1hr 3min")
        self.assertEqual(t.battery_note(bat(eta_min=45)), "battery 70%, 45min")
        self.assertEqual(t.battery_note(bat(eta_min=None)), "battery 70%")
        self.assertEqual(t.battery_note(bat(on_battery=False)), "")
        self.assertEqual(t.battery_note(dict(battery=None)), "")
        self.assertEqual(t.battery_note({}), "")  # host not yet upgraded
        self.assertIn("battery 70%, 1hr 3min, 12W", row(status(power_w=12.0, power_parts=dict(system=12.0), **bat())))
        self.assertNotIn("battery", row(status(power_w=65.0, power_parts=dict(system=65.0), **bat(on_battery=False))))

    def test_power_note(self):
        self.assertEqual(t.power_note(dict(power_w=303.6, power_parts=dict(cpu=65, gpu=238.6))), "304W")
        self.assertEqual(t.power_note(dict(power_w=238.6, power_parts=dict(gpu=238.6))), "gpu 239W")
        self.assertEqual(t.power_note(dict(power_w=12.0, power_parts=dict(system=12.0))), "12W")
        self.assertEqual(t.power_note(dict(power_w=65.0)), "65W")  # host not yet upgraded: no breakdown
        self.assertEqual(t.power_note(dict(power_w=None)), "")
        self.assertIn("gpu 239W", row(status(power_w=238.6, power_parts=dict(gpu=238.6))))


def status(**kw):
    s = dict(load=0.4, cpu_pct=6, free=32, cores=32, mem_avail_mb=118 << 10, mem_total_mb=125 << 10, mem_used_mb=2048,
             mem_reserved_mb=8192, gpus=[], counts={}, cpu_ghz=3.1, power_w=None, agent=True, version=t.VERSION,
             disk_free={"~": 412, "/tmp": 3.5})
    s.update(kw)
    return s


def row(s, **h):
    return "".join(x for _, x in t.host_segs(dict(dict(name="gpu1", err=None, seen=time.time(), s=s), **h)))


class TestHostRow(unittest.TestCase):
    def col(self, text, name):
        """The text under column `name`: the header right-aligns, so take the header cell's span."""
        m = re.search(r"\s*" + re.escape(name), t.host_head())
        return text[m.start():m.end()].strip()

    def test_smt_pair_note(self):
        self.assertIn("SMT paired", row(status(topology=dict(l3=["0-7,16-23"], smt=True, pair=True))))
        self.assertNotIn("SMT", row(status(topology=dict(l3=["0-7,16-23"], smt=True, pair=False))))
        self.assertNotIn("SMT", row(status(topology=None)))

    def test_disk_cell(self):
        for dfree, want in (({"~": 412, "/tmp": 3.5}, "412~ 3.5t"), ({"~": 18}, "18~"), ({}, ""),
                            ({"~": 9999, "/tmp": 12345}, "9999~ 12Tt"), ({"~": 0.4}, "0.4~")):
            with self.subTest(dfree=dfree):
                self.assertEqual(self.col(row(status(disk_free=dfree)), "Disk free"), want)

    def test_columns_stay_aligned(self):
        """Every cell before Notes has a fixed width, whatever the values: Notes starts where its header does,
        with the GPU column sized to the widest host in the table."""
        eight = [dict(index=i, util=100, mem_used=80000, mem_total=81559) for i in range(8)]
        table = [status(), status(disk_free={"~": 9999, "/tmp": 12345}), status(disk_free={}),
                 status(gpus=[dict(util=50)] * 3, cpu_pct=150, mem_used_mb=9000, power_w=65.0),
                 status(gpus=[dict(index=0, util=88, mem_used=9318, mem_total=12282)]), status(gpus=eight), {}]
        hosts = [dict(name="a-very-long-hostname", err=None if s else "ssh: timeout", seen=time.time(), s=s) for s in table]
        gw = t.gpu_width(hosts)
        notes_at = t.host_head(gw).index("Notes")
        for h in hosts:
            with self.subTest(s=h["s"]):
                self.assertEqual(sum(len(x) for _, x in t.host_segs(h, gw)[:-1]), notes_at)

    def test_notes(self):
        self.assertIn("run tshed install", row(status(version="0.1")))
        self.assertIn("agent down", row(status(agent=False)))
        self.assertIn("ssh: no route", row(status(), err="ssh: no route"))
        self.assertNotIn("disk", row(status(disk_free={"~": 0.1})))


# ───────────────────────────────────────────────────────────────── GPU and RAM claims

def free_gpus(*shares, total=24000):
    """gpu_free() as a host with these free shares per GPU (index order) reports it; VRAM free in proportion."""
    return {i: [f, round(f * total), total] for i, f in enumerate(shares)}


class TestFitGpus(unittest.TestCase):
    def test_share_packs_onto_the_first_gpu_with_room(self):
        self.assertEqual(t.fit_gpus(0.25, 0, free_gpus(0.5, 1, 1)), [[0, 0.25, 6000]])
        self.assertEqual(t.fit_gpus(0.25, 0, free_gpus(0.2, 1)), [[1, 0.25, 6000]])
        self.assertIsNone(t.fit_gpus(0.25, 0, free_gpus(0.2, 0.1)))

    def test_whole_gpus_need_untouched_ones(self):
        self.assertEqual(t.fit_gpus(1, 0, free_gpus(0.75, 1, 1)), [[1, 1.0, 24000]])
        self.assertEqual(t.fit_gpus(2, 0, free_gpus(1, 0.9, 1, 1)), [[0, 1.0, 24000], [2, 1.0, 24000]])
        self.assertIsNone(t.fit_gpus(4, 0, free_gpus(1, 1, 1, 0.95)))  # 3 of 4: it waits

    def test_vram_per_gpu(self):
        free = free_gpus(1, 1)
        free[0][1] = 4000  # someone's share claims little compute but most of the memory
        free[0][0] = 0.9
        self.assertEqual(t.fit_gpus(0.1, 6000, free), [[1, 0.1, 6000]])
        self.assertEqual(t.fit_gpus(0.1, 3000, free), [[0, 0.1, 3000]])
        self.assertEqual(t.fit_gpus(0.5, 99999, free_gpus(1)), [[0, 0.5, 24000]])  # never more than the GPU has

    def test_shares_add_up_exactly(self):
        free = free_gpus(1)
        for _ in range(10):
            gpu = t.fit_gpus(0.1, 0, free)
            self.assertIsNotNone(gpu)
            t.take_gpus(free, gpu)
        self.assertIsNone(t.fit_gpus(0.1, 0, free))

    def test_force_takes_the_least_claimed(self):
        self.assertEqual(t.fit_gpus(1, 0, free_gpus(0.2, 0.6, 0.1), force=True), [[1, 1.0, 24000]])

    def test_gpu_count(self):
        for s, want in (("0.25", 0.25), ("1", 1), ("2", 2), ("2.0", 2), ("0", 0)):
            self.assertEqual(t.gpu_count(s), want)
        for s in ("1.5", "-1", "x", "inf", "nan"):
            with self.subTest(s=s), self.assertRaises(t.argparse.ArgumentTypeError):
                t.gpu_count(s)

    def test_fmt_share(self):
        self.assertEqual([t.fmt_share(v) for v in (2, 1, 0.25, 0.3, 1.5, 0.05)], ["2", "1", ".25", ".3", "1.5", ".05"])


class TestScheduleClaims(Base):
    def setUp(self):
        super().setUp()
        self._inv = t.gpu_inventory
        t.gpu_inventory = lambda cfg: {i: 24000 for i in range(4)}

    def tearDown(self):
        t.gpu_inventory = self._inv
        super().tearDown()

    def run_queue(self, *specs, cfg=None):
        t.rpc(dict(submit=[dict(job(jid, **kw), created=i + 1) for i, (jid, kw) in enumerate(specs)]))
        db = t.hdb()
        t.schedule(db, cfg or dict(cores="0-15", mem="64G"), [])
        return db, {r["id"]: (json.loads(r["gpu"]) if r["gpu"] else None) for r in db.execute("SELECT id, gpu FROM jobs WHERE state='running'")}

    def test_one_gpu_each_first_come_first_served(self):
        _, run = self.run_queue(*[("j%d" % i, dict(gpus=1)) for i in range(5)])
        self.assertEqual(run, {"j%d" % i: [[i, 1.0, 24000]] for i in range(4)})  # j4 waits for a GPU

    def test_head_waiting_for_gpus_blocks_gpus_not_cores(self):
        db = t.hdb()
        db.execute("INSERT INTO jobs(id, state, cores, cpus, prio, created, gpu) VALUES('busy', 'running', '0', 1, 0, 0, ?)",
                   (json.dumps([[0, 1.0, 24000]]),))
        _, run = self.run_queue(("four", dict(gpus=4, cpus=4, prio=9)), ("one", dict(gpus=1)), ("cpu", dict(cpus=4)))
        self.assertEqual(sorted(run), ["busy", "cpu"])  # 'one' would fit on a free GPU, but 'four' is ahead of it
        cores = {r["id"]: r["cores"] for r in db.execute("SELECT id, cores FROM jobs WHERE state='running'")}
        self.assertEqual(cores["cpu"], "6,7,8,9")  # 1-4 are held back for 'four', 5 for 'one'

    def test_shares_pack(self):
        _, run = self.run_queue(*[("q%d" % i, dict(gpus=0.25)) for i in range(5)], ("w", dict(gpus=1)))
        self.assertEqual([run["q%d" % i][0][0] for i in range(5)], [0, 0, 0, 0, 1])
        self.assertEqual(run["w"], [[2, 1.0, 24000]])

    def test_ram_claims_gate(self):
        db, run = self.run_queue(("a", dict(mem_mb=40000)), ("b", dict(mem_mb=30000)), ("c", dict(mem_mb=0)))
        self.assertEqual(sorted(run), ["a", "c"])  # b waits for RAM and holds back what is free; c claims none
        self.assertEqual(t.mem_claimed(db), 40000)
        db.execute("UPDATE jobs SET mem_claim=10000 WHERE id='a'")  # fitted to its use
        t.schedule(db, dict(cores="0-15", mem="64G"), [])
        self.assertEqual(sorted(r[0] for r in db.execute("SELECT id FROM jobs WHERE state='running'")), ["a", "b", "c"])

    def test_no_gpus_here_waits_without_blocking(self):
        t.gpu_inventory = lambda cfg: {}
        _, run = self.run_queue(("g", dict(gpus=1, prio=9)), ("cpu", dict(cpus=16)))
        self.assertEqual(sorted(run), ["cpu"])

    def test_paused_job_keeps_its_gpu(self):
        db = t.hdb()
        db.execute("INSERT INTO jobs(id, state, cpus, prio, created, gpu, mem_claim) VALUES('p', 'paused', 1, 0, 0, ?, 60000)",
                   (json.dumps([[0, 1.0, 24000]]),))
        _, run = self.run_queue(("g", dict(gpus=1)), ("m", dict(mem_mb=8000)))
        self.assertEqual(run["g"], [[1, 1.0, 24000]])
        self.assertNotIn("m", run)

    def test_finish_releases_claims(self):
        db, run = self.run_queue(("g", dict(gpus=1, mem_mb=1000)))
        t.finish(db, "g", "done", rc=0)
        r = db.execute("SELECT gpu, mem_claim FROM jobs WHERE id='g'").fetchone()
        self.assertEqual((r[0], r[1]), (None, None))
        self.assertEqual(t.gpu_claims(db), {})

    def test_status_reports_claims(self):
        db, _ = self.run_queue(("g", dict(gpus=0.5, mem_mb=1000)), ("q", dict(gpus=4)))
        with mock.patch.object(t.shutil, "which", lambda name: None):  # no nvidia-smi, taskset or py-spy here
            s = t.status(db, dict(cores="0-15", mem="64G"))
        self.assertEqual((s["mem_claimed_mb"], s["mem_cap_mb"], s["queued_gpus"]), (1000, 65536, 4))
        self.assertEqual(s["gpu_claimable"], [0, 1, 2, 3])


class FakeClock:
    def __init__(self):
        self.now = 1_000_000.0

    def __call__(self):
        return self.now


class TestAdjust(Base):
    """The agent fits a running job's claims to its peak use after ADJUST_WINDOW seconds of samples."""

    def setUp(self):
        super().setUp()
        self.clock = FakeClock()
        self.cpu_s, self.rss, self.swap, self.vram, self.util = 0.0, 1000, 0, 2000, 20  # rss: resident + swapped
        self.repinned = []
        patches = [mock.patch.object(t.time, "time", self.clock),
                   mock.patch.object(t, "session_usage", lambda sids, swap=False: {str(s): [self.rss - self.swap, self.cpu_s] + [self.swap] * swap
                                                                                    for s in sids}),
                   mock.patch.object(t, "per_core_ticks", lambda: {c: [self.clock.now * 100, self.clock.now * (100 - 30 * (c >= 2))]
                                                                     for c in range(4)}),  # cores 2, 3 busy
                   mock.patch.object(t, "repin", lambda sid, cores: self.repinned.append(cores)),
                   mock.patch.object(t, "gpu_inventory", lambda cfg: {0: 24000}),
                   mock.patch.object(t, "sample_gpus_bg", lambda st: st.__setitem__(
                       "gpu", (self.clock.now, {0: [self.util, self.vram]}, [[4242, "4242", 0, self.vram, self.util]])))]
        for p in patches:
            p.start()
            self.addCleanup(p.stop)
        t.rpc(dict(submit=[job("j", cpus=4, mem_mb=5000, gpus=1)]))
        self.db = t.hdb()
        self.db.execute("UPDATE jobs SET state='running', pid=4242, cores='0,1,2,3', mem_claim=5000, gpu=? WHERE id='j'",
                        (json.dumps([[0, 1.0, 24000]]),))
        self.st = {}

    def run_for(self, seconds, cores=0.9):
        for _ in range(int(seconds / t.ADJUST_EVERY)):
            self.clock.now += t.ADJUST_EVERY
            self.cpu_s += cores * t.ADJUST_EVERY
            t.adjust(self.db, {}, self.st)

    def row(self):
        r = self.db.execute("SELECT cores, mem_claim, gpu FROM jobs WHERE id='j'").fetchone()
        return r[0], r[1], json.loads(r[2])

    def test_fits_claims_to_peak_use(self):
        self.run_for(t.ADJUST_WINDOW - 10)
        self.assertEqual(self.row(), ("0,1,2,3", 5000, [[0, 1.0, 24000]]))  # not yet
        self.run_for(20)
        # 0.9 cores / 0.8 -> 2 cores, the busiest; 1000M / 0.8 -> 1300M; 20% / 0.8 -> 25%; 2000M / 0.8 -> 2500M
        self.assertEqual(self.row(), ("2,3", 1300, [[0, 0.25, 2500]]))
        self.assertEqual(self.repinned, ["2,3"])
        ev = [e for e in self.fired if e["kind"] == "adjust"][-1]["data"]
        self.assertEqual((ev["why"], ev["before"]["cores"], ev["after"]["cores"]), ("fit", "0,1,2,3", "2,3"))

    def test_memory_grows_back_compute_does_not(self):
        self.run_for(t.ADJUST_WINDOW + 10)
        self.rss, self.vram = 1500, 4000
        self.run_for(4, cores=3.5)
        cores, mem, gpu = self.row()
        self.assertEqual((cores, mem, gpu[0][1:]), ("2,3", 1900, [0.25, 5000]))  # up to 1500/0.8, 4000/0.8
        self.rss = 99999
        self.run_for(4)
        self.assertEqual(self.row()[1], 5000)  # never past what was submitted

    def test_settles_then_samples_a_fresh_window(self):
        self.run_for(t.ADJUST_WINDOW + 10)
        self.assertEqual(self.row()[0], "2,3")
        n = len(self.fired)
        self.run_for(t.ADJUST_WINDOW, cores=0.5)
        self.assertEqual(len(self.fired), n)  # 0.5 / 0.8 -> 1 core, but the new window has not closed yet
        self.run_for(t.ADJUST_SETTLE + 2 * t.ADJUST_EVERY, cores=0.5)
        self.assertEqual(self.row()[0], "2")  # equally busy: the lower core stays

    def test_unused_gpu_is_not_fitted(self):
        self.vram, self.util = 5, 0  # still loading data on the CPU: it has not touched its GPU yet (idle GPUs report a few MB)
        self.run_for(t.ADJUST_WINDOW + 10)
        self.assertEqual(self.row()[2], [[0, 1.0, 24000]])

    def test_swapped_out_memory_still_counts(self):
        """bigd, live: zram swapped an idle 500 MB buffer out; RSS fell to 1 MB, but the job still holds it."""
        self.rss, self.swap = 500, 499
        self.run_for(t.ADJUST_WINDOW + 10)
        self.assertEqual(self.row()[1], 700)  # 500 / 0.8, not 1 / 0.8

    def test_no_adjust(self):
        self.db.execute("UPDATE jobs SET adjust=0")
        self.run_for(t.ADJUST_WINDOW + 10)
        self.assertEqual(self.row(), ("0,1,2,3", 5000, [[0, 1.0, 24000]]))

    def test_slack_from_config(self):
        self.run_for(10)
        self.run_for(t.ADJUST_WINDOW)
        self.db.execute("UPDATE jobs SET cores='0,1,2,3', mem_claim=5000")
        st = {}
        for _ in range(int((t.ADJUST_WINDOW + 10) / t.ADJUST_EVERY)):
            self.clock.now += t.ADJUST_EVERY
            self.cpu_s += 0.9 * t.ADJUST_EVERY
            t.adjust(self.db, dict(slack=0.5), st)
        self.assertEqual(self.row()[:2], ("2,3", 2000))  # 0.9 / 0.5 -> 2 cores, 1000M / 0.5 -> 2000M
        with self.assertRaises(t.Fail):
            t.check_cfg(dict(slack=1))


PMON = """# gpu         pid   type     sm    mem    enc    dec    jpg    ofa    command
# Idx           #    C/G      %      %      %      %      %      %    name
    0    1748482     C     98     68      -      -      -      -    python
    0    3579225   C+G      -      -      -      0      -      -    kwin_wayland
    0    3579339     G      -      -      -      -      -      -    Xwayland
    0    3579340     G      -      -      -      -      -      -    kscreenlocker_g
"""


class TestGpuProcs(unittest.TestCase):
    def test_real_output(self):
        """nvidia-smi 5xx on a desktop: a CUDA job next to the compositor's graphics processes."""
        answers = {"--query-gpu=index,uuid,utilization.gpu,memory.used": "0, GPU-5f1c, 99, 21300\n",
                   "--query-compute-apps=pid,gpu_uuid,used_memory": "1748482, GPU-5f1c, 20480\n3579225, GPU-5f1c, 312\n",
                   "pmon": PMON}
        smi = lambda *a: answers.get(a[0], "")
        with mock.patch.object(t, "nvidia_smi", smi), \
                mock.patch.object(t, "pid_sids", lambda pids: {1748482: "1748400", 3579225: "3579000"}):
            gpus, procs = t.gpu_procs()
        self.assertEqual(gpus, {0: [99, 21300]})
        self.assertEqual(procs, [[1748482, "1748400", 0, 20480, 98], [3579225, "3579000", 0, 312, None],
                                 [3579339, None, 0, 0, None], [3579340, None, 0, 0, None]])
        # the job is the python process's session: 98% of the GPU, its 20 GB; the desktop is nobody's
        use = t.job_gpu_usage({"j": (1748400, [[0, 1.0, 24000]])}, gpus, procs)
        self.assertEqual(use, {"j": {0: [98, 20480]}})

    def test_idle_job_next_to_a_busy_stranger(self):
        """bigd, live: a light tshed job ('-' in pmon) shares GPU 0 with someone's 99% training run outside tshed.
        The GPU's 100% is not the job's: pmon measures this GPU, so '-' means idle."""
        procs = [[1748482, "4095563", 0, 11266, 99], [1773238, "1773238", 0, 458, None], [3579225, "3167", 0, 18, None]]
        use = t.job_gpu_usage({"j": (1773238, [[0, 1.0, 16376]])}, {0: [100, 12231]}, procs)
        self.assertEqual(use, {"j": {0: [0, 458]}})


class TestJobGpuUsage(unittest.TestCase):
    def test_processes_are_summed_per_job_and_gpu(self):
        jobs = {"a": (100, [[0, 0.5, 1000]]), "b": (200, [[0, 0.5, 1000]])}
        procs = [[101, "100", 0, 300, 10], [102, "100", 0, 200, 5], [201, "200", 0, 700, None], [999, "999", 0, 50, 1]]
        self.assertEqual(t.job_gpu_usage(jobs, {0: [40, 2000]}, procs), {"a": {0: [15, 500]}, "b": {0: [0, 700]}})  # b: '-' where pmon measures

    def test_invisible_processes_fall_back_to_a_sole_claimant(self):
        jobs = {"a": (100, [[0, 1.0, 24000]]), "b": (200, [[1, 0.5, 1000]]), "c": (300, [[1, 0.5, 1000]])}
        self.assertEqual(t.job_gpu_usage(jobs, {0: [60, 9000], 1: [80, 5000]}, []), {"a": {0: [60, 9000]}})
        # a listed process without SM %: the GPU's utilization stands in when the job is alone on it
        self.assertEqual(t.job_gpu_usage(jobs, {0: [60, 9000]}, [[101, "100", 0, 8000, None]]), {"a": {0: [60, 8000]}})
        # ... but not when another process loads that GPU
        self.assertEqual(t.job_gpu_usage(jobs, {0: [60, 9000]}, [[101, "100", 0, 8000, None], [7, "7", 0, 900, None]]),
                         {"a": {0: [None, 8000]}})
        self.assertEqual(t.job_gpu_usage(jobs, {0: [60, 9000]}, [[101, "100", 0, 8000, None], [7, "7", 0, 18, None]]),
                         {"a": {0: [60, 8000]}})  # a compositor's 18 MB is not load
        # a --no-adjust or paused job also holds GPU 0: the GPU's readings are no longer a's alone
        self.assertEqual(t.job_gpu_usage(jobs, {0: [60, 9000]}, [], holders={0: 2, 1: 2}), {})


class TestGpuDispatch(ServerBase):
    def status(self, name, ngpu, claimed=0.0, free=8, queued_gpus=0):
        gpus = [dict(index=i, util=0, mem_used=0, mem_total=24000, claimed=claimed if i == 0 else 0, vram_claimed=0) for i in range(ngpu)]
        self.db.execute("INSERT OR REPLACE INTO hosts(name, dest, seen, status) VALUES(?,?,?,?)", (name, "local", time.time(), json.dumps(dict(
            free=free, cores=8, queued_cpus=0, gpus=gpus, gpu_claimable=list(range(ngpu)), queued_gpus=queued_gpus,
            mem_cap_mb=64000, mem_claimed_mb=0, queued_mem_mb=0))))

    def add(self, name, **spec):
        return t.add_job(self.db, dict(name=name, cmd="true", **spec))

    def test_gpu_jobs_go_where_gpus_are_free(self):
        self.db.execute("DELETE FROM hosts")
        self.status("cpu", 0, free=64)
        self.status("g1", 1, claimed=0.5)
        self.status("g2", 2, claimed=1.0)
        a = self.add("a", gpus=1)
        b = self.add("b", gpus=0.5)
        c = self.add("c", cpus=4)
        t.dispatch(self.db)
        host = lambda jid: self.db.execute("SELECT host FROM jobs WHERE id=?", (jid,)).fetchone()[0]
        self.assertEqual((host(a), host(b), host(c)), ("g2", "g1", "cpu"))

    def test_job_no_host_can_run_is_passed_over(self):
        self.db.execute("DELETE FROM hosts")
        self.status("g1", 1)
        never = self.add("never", gpus=2, prio=9)
        later = self.add("later", gpus=1)
        t.dispatch(self.db)
        host = lambda jid: self.db.execute("SELECT host FROM jobs WHERE id=?", (jid,)).fetchone()[0]
        self.assertEqual((host(never), host(later)), (None, "g1"))

    def test_waiting_gpu_job_holds_back_the_queue(self):
        self.db.execute("DELETE FROM hosts")
        self.status("g1", 1, queued_gpus=1)
        first = self.add("first", gpus=1, prio=9)
        cpu = self.add("cpu")
        t.dispatch(self.db)
        host = lambda jid: self.db.execute("SELECT host FROM jobs WHERE id=?", (jid,)).fetchone()[0]
        self.assertEqual((host(first), host(cpu)), (None, None))

    def test_submit_refuses_impossible_gpu_claims(self):
        self.db.execute("DELETE FROM hosts")
        self.status("g1", 1)
        self.db.execute("INSERT INTO hosts(name, dest, seen, status) VALUES('old', 'x', ?, ?)",
                        (time.time(), json.dumps(dict(free=8, cores=8, queued_cpus=0))))
        sub = lambda *argv: t.submit(self.db, ["-n", "x", *argv, "--", "true"])
        with mock.patch.dict(os.environ, NO_AGENT):
            self.assertTrue(sub("-g", "1"))
            self.assertTrue(sub("-g", "0.5", "-H", "g1", "--vram", "4G"))
            with self.assertRaisesRegex(t.Fail, "no host has 2 GPUs"):
                sub("-g", "2")
            with self.assertRaisesRegex(t.Fail, "run tshed install"):
                sub("-g", "1", "-H", "old")
            with self.assertRaisesRegex(t.Fail, "--vram needs --gpus"):
                sub("--vram", "4G")
        j = t.unpack(self.db.execute("SELECT j FROM jobs WHERE host='g1'").fetchone()[0])
        self.assertEqual((j["gpus"], j["vram_mb"], j["adjust"]), (0.5, 4096, 1))


class TestJobRow(unittest.TestCase):
    def test_columns_follow_the_header_and_show_fitted_claims(self):
        j = dict(state="running", cancel=0, cpus=4, cores="2,3", gpus=1, gpu=json.dumps([[0, 0.25, 2500]]), mem_mb=5000,
                 mem_claim=1300, rss_mb=900, prio=0, host="h1", id="abcd1234", t=60, attempt=1, retries=0, name="n", cmd="c",
                 cpu_pct=40.0, now=time.time())
        text = "".join(x for _, x in t.job_segs(j))
        head = t.JOB_HEAD
        cell = lambda name: text[:re.search(r"\b%s\b" % re.escape(name), head).end()].split()[-1]  # right-aligned cells
        self.assertEqual((cell("CPU"), cell("GPU"), cell("Mem")), ("2", ".25", "0.9/1.3G"))
        self.assertEqual(text.index("abcd1234"), head.index("ID"))
        self.assertIn("0 25% 2.4G", t.gpu_desc(j))
        meta = "".join(x for _, x in t.meta_segs(j))
        self.assertIn("(asked 4)", meta)
        self.assertIn("RAM claim: 1.3G (asked 4.9G)", meta)

    def test_name_column_precedes_id(self):
        j = dict(state="running", cancel=0, cpus=1, prio=0, host="h1", id="abcd1234", t=60, attempt=1, retries=0,
                 name="jobname", cmd="sleep 1", now=time.time())
        head, text = t.JOB_HEAD, "".join(x for _, x in t.job_segs(j))
        self.assertLess(head.index("Name"), head.index("ID"))
        self.assertEqual(text.index("jobname"), head.index("Name"))
        self.assertEqual(text.index("abcd1234"), head.index("ID"))
        self.assertEqual(head.index("Command"), text.index("sleep 1"))

    def test_rate_column(self):
        base = dict(cancel=0, cpus=1, prio=0, host="h1", id="abcd1234", t=60, attempt=1, retries=0, name="n", cmd="c",
                    now=time.time(), cnt=1e6, cnt_unit="tok", rate=12400.0, rate_avg=9000.0)
        head = t.JOB_HEAD
        end = re.search(r"\bRate\b", head).end()
        for state, want in (("running", "12k"), ("done", "9.0k")):
            with self.subTest(state=state):
                text = "".join(x for _, x in t.job_segs(dict(base, state=state)))
                self.assertEqual(text[:end].split("  ")[-1].strip(), want)
                self.assertEqual(text.index("abcd1234"), head.index("ID"))
        text = "".join(x for _, x in t.job_segs(dict(base, state="running", cnt=None, rate=None, rate_avg=None)))
        self.assertEqual(text[:end].split()[-1], "-")
        detail = "".join(x for _, x in t.progress_segs(dict(base, state="running")))
        self.assertIn("Count: 1.00M tok   Rate: 12.4k tok/s   Avg: 9.00k tok/s", detail)

    def test_gpu_pct_column_and_share_math(self):
        self.assertEqual(t.gpu_alloc_pct([[0, 0.25, 0]], {0: [20, 0]}), 80.0)
        self.assertEqual(t.gpu_alloc_pct([[0, 1, 0], [1, 1, 0]], {0: [100, 0], 1: [50, 0]}), 75.0)
        self.assertEqual(t.gpu_alloc_pct([[0, 1, 0], [1, 1, 0]], {0: [90, 0], 1: [None, 0]}), 90.0)  # only known GPUs count
        self.assertIsNone(t.gpu_alloc_pct([[0, 0.5, 0]], {}))
        j = dict(state="running", cancel=0, cpus=2, cores="0,1", gpus=0.5, gpu=json.dumps([[0, 0.5, 4000]]), prio=0, host="h1",
                 id="abcd1234", t=60, attempt=1, retries=0, name="n", cmd="c", cpu_pct=40.0, gpu_pct=63.4, now=time.time())
        head, text = t.JOB_HEAD, "".join(x for _, x in t.job_segs(j))
        cell = lambda name: text[:re.search(re.escape(name), head).end()].split()[-1]
        self.assertEqual((cell("CPU%"), cell("GPU%"), cell("Rate")), ("40%", "63%", "-"))
        self.assertIn("GPU%: 63% of its share", "".join(x for _, x in t.meta_segs(j)))
        text = "".join(x for _, x in t.job_segs(dict(j, gpu_pct=None, gpu=None, gpus=0)))
        self.assertEqual(cell("GPU%"), "-")
        old_host = t.job_times(dict(j, started=time.time() - 5), ({}, {"h1": {"abcd1234": [40.0, 900]}}))  # sends no GPU%
        self.assertEqual((old_host["cpu_pct"], old_host["rss_mb"], old_host["gpu_pct"]), (40.0, 900, None))

    def test_blank_line_between_active_and_history(self):
        J = lambda st: dict(state=st)
        self.assertEqual(t.history_start([J("running"), J("queued"), J("done"), J("error")]), 2)
        self.assertIsNone(t.history_start([J("running"), J("queued")]))  # nothing finished: no line
        self.assertIsNone(t.history_start([J("done"), J("error")]))  # only history (or H hides it): no line
        self.assertIsNone(t.history_start([]))
        self.assertEqual(t.window_rows(5, 0, 10, 2), [0, 1, None, 2, 3, 4])
        self.assertEqual(t.window_rows(5, 0, 3, 2), [0, 1, None])  # the line takes a row of the window
        self.assertEqual(t.window_rows(5, 2, 10, 2), [2, 3, 4])  # not as the window's first row
        self.assertEqual(t.window_rows(5, 0, 10, None), [0, 1, 2, 3, 4])

    def test_queued_rows_are_dimmed(self):
        j = dict(state="queued", cancel=0, cpus=1, prio=0, host="h1", id="abcd1234", t=0, name="n", cmd="c")
        segs = t.job_segs(j)
        self.assertTrue(segs)
        self.assertEqual({style for style, _ in segs}, {t.DIM})


# ───────────────────────────────────────────────────────────────── CPU topology (read off the real hosts)

BIGD_RANK = [216, 216, 211, 206, 201, 196, 191, 186, 181, 166, 176, 171]
# bigd: Ryzen 9 3900X, 12 cores x SMT (cpu N and N+12), four L3 groups (CCX) of 3 cores
BIGD = {c: (c % 12, c % 12 // 3 * 3, BIGD_RANK[c % 12]) for c in range(24)}
LLAMA_RANK = [236, 221, 236, 226, 231, 216, 211, 206, 196, 201, 191, 186, 181, 176, 166, 171]
# mina-llama: Ryzen 9 9955HX in an LXC that has CPUs 2-31 of 32: two L3 groups (CCD) of 8 cores; cores 0 and 1 keep only
# their second threads (16, 17). A core is named by its lowest sibling, present or not, as sysfs lists them.
LLAMA = {c: (c % 16, 0 if c % 16 < 8 else 8, LLAMA_RANK[c % 16]) for c in range(2, 32)}
# mina-llama again, 2026-11-27: the LXC now has CPUs 0-29 (lscpu -e: CPU N and N+16 share a core, CCD0 = 0-7,16-23)
LLAMA2 = {c: (c % 16, 0 if c % 16 < 8 else 8, LLAMA_RANK[c % 16]) for c in range(30)}


class TestPickCores(unittest.TestCase):
    def test_flat_is_the_old_order(self):
        self.assertEqual(t.pick_cores(3, [4, 1, 7, 9], {}), [1, 4, 7])
        self.assertEqual(t.pick_cores(3, [4, 1], {}), [1, 4])  # not enough: what there is

    def test_gpu_job_gets_the_fastest_group(self):
        self.assertEqual(t.pick_cores(2, range(24), BIGD, fast=True, pack=False), [0, 1])
        # a tighter fit elsewhere does not beat speed: CCX1 has exactly 2 whole cores left, CCX0 stays fastest
        free = [c for c in range(24) if c not in (3, 15)]
        self.assertEqual(sorted(t.pick_cores(2, free, BIGD, fast=True, pack=False)), [0, 1])

    def test_cpu_job_packs_from_the_slow_end_on_a_gpu_host(self):
        self.assertEqual(sorted(t.pick_cores(3, range(24), BIGD, fast=False, pack=True)), [9, 10, 11])
        free = [c for c in range(24) if c not in (0, 12)]  # CCX0 has 2 whole cores left: the tightest fit for 2
        self.assertEqual(sorted(t.pick_cores(2, free, BIGD, fast=False, pack=True)), [1, 2])

    def test_one_l3_group_when_it_fits(self):
        for n in (1, 2, 3):
            got = t.pick_cores(n, range(24), BIGD)
            self.assertEqual(len({BIGD[c][1] for c in got}), 1, got)
        got = t.pick_cores(4, range(24), BIGD)  # bigger than a CCX: one whole group, then the rest
        self.assertEqual((sorted(got), len({BIGD[c][1] for c in got})), ([0, 1, 2, 3], 2))
        got = t.pick_cores(8, range(2, 32), LLAMA)
        self.assertEqual((len(got), {LLAMA[c][1] for c in got}, len({LLAMA[c][0] for c in got})), (8, {0}, 8))

    def test_jobs_do_not_share_a_core_while_whole_cores_are_free(self):
        free, jobs = list(range(24)), []
        for _ in range(13):
            jobs.append(t.pick_cores(1, free, BIGD))
            free = [c for c in free if c not in jobs[-1]]
        cores = [BIGD[j[0]][0] for j in jobs]
        self.assertEqual(len(set(cores[:12])), 12)  # twelve jobs, twelve physical cores
        self.assertIn(cores[12], cores[:12])  # only the thirteenth takes a sibling thread

    def test_own_siblings_before_strangers(self):
        free = [c for c in range(24) if c != 9]  # another job holds cpu 9; its sibling 21 is free
        got = t.pick_cores(14, free, BIGD)
        self.assertEqual(len({BIGD[c][0] for c in got}), 11)  # the 11 whole cores, then 3 of their own siblings
        self.assertNotIn(21, got)

    def test_container_with_missing_cpus(self):
        got = t.pick_cores(16, range(2, 32), LLAMA)
        self.assertEqual(len({LLAMA[c][0] for c in got}), 16)  # 16 cores: 14 with both threads, 2 with one
        self.assertEqual(sorted(t.pick_cores(30, range(2, 32), LLAMA)), list(range(2, 32)))
        # what the live run on mina-llama gave a -c 3 job: the three fastest cores, 16 standing in for core 0
        self.assertEqual(sorted(t.pick_cores(3, range(2, 32), LLAMA)), [2, 4, 16])

    def test_cpus_near_the_gpu(self):
        self.assertEqual(sorted(t.pick_cores(2, range(24), BIGD, local={6, 7, 8, 18})), [6, 7])
        self.assertEqual(len(t.pick_cores(6, range(24), BIGD, local={6, 7})), 6)  # too few near it: anywhere

    def test_pair_fills_one_l3_groups_threads_first(self):
        """"smt": "pair": a 16-CPU job on the 9955HX takes CCD0's 16 threads (0-7,16-23), not one thread of all 16 cores."""
        self.assertEqual(t.cpu_list(t.pick_cores(16, range(30), LLAMA2)), "0-15")  # spread, the default
        self.assertEqual(t.cpu_list(t.pick_cores(16, range(30), LLAMA2, pair=True)), "0-7,16-23")
        got = t.pick_cores(8, range(30), LLAMA2, pair=True)  # both threads of 4 cores, in one group
        self.assertEqual((len({LLAMA2[c][0] for c in got}), len({LLAMA2[c][1] for c in got})), (4, 1))
        got = t.pick_cores(5, range(30), LLAMA2, pair=True)  # odd: the fifth CPU is a third core's first thread
        self.assertEqual(len({LLAMA2[c][0] for c in got}), 3)
        free, jobs = list(range(30)), []
        for n in (16, 8, 6):  # CCD0, then CCD1's threads; a job never spreads over a core another job has
            jobs.append(t.pick_cores(n, free, LLAMA2, pair=True))
            free = [c for c in free if c not in jobs[-1]]
        self.assertEqual([t.cpu_list(j) for j in jobs[:1]], ["0-7,16-23"])
        self.assertEqual(len({LLAMA2[c][1] for c in jobs[1] + jobs[2]}), 1)
        self.assertFalse({LLAMA2[c][0] for c in jobs[1]} & {LLAMA2[c][0] for c in jobs[2]})
        self.assertEqual(sorted(t.pick_cores(30, range(30), LLAMA2, pair=True)), list(range(30)))
        self.assertEqual(t.pick_cores(3, [4, 1, 7, 9], {}, pair=True), [1, 4, 7])  # no topology: as before
        # the older container (2-31): core 0 and 1 have one thread each, the pair still stays in CCD0
        self.assertEqual({LLAMA[c][1] for c in t.pick_cores(14, range(2, 32), LLAMA, pair=True)}, {0})

    def test_shrink_pair_keeps_whole_cores(self):
        busy = {0: 90, 16: 80, 1: 50, 17: 10, 6: 5}
        self.assertEqual(t.shrink_cores([0, 16, 1, 17, 6], 2, LLAMA2, busy, pair=True), [0, 16])
        self.assertEqual(t.shrink_cores([0, 16, 1, 17, 6], 2, LLAMA2, busy), [0, 1])

    def test_shrink_keeps_one_thread_per_core_in_the_busiest_group(self):
        busy = {0: 90, 12: 80, 1: 50, 13: 10, 6: 5}
        self.assertEqual(t.shrink_cores([0, 12, 1, 13, 6], 2, BIGD, busy), [0, 1])  # not 0 and its sibling 12
        self.assertEqual(t.shrink_cores([0, 12, 1, 13, 6], 3, BIGD, busy), [0, 1, 6])  # a third core before a sibling thread
        self.assertEqual(t.shrink_cores([0, 12, 1, 13, 6], 4, BIGD, busy), [0, 1, 6, 12])
        self.assertEqual(t.shrink_cores([0, 6, 7], 2, BIGD, {0: 50, 6: 40, 7: 40}), [6, 7])  # one group: CCX2 did more
        self.assertEqual(t.shrink_cores([3, 1], 1, {}, {1: 5, 3: 9}), [3])  # flat: the busiest

    def test_cpu_list(self):
        self.assertEqual(t.cpu_list([0, 1, 2, 12, 13, 14, 7]), "0-2,7,12-14")
        self.assertEqual(t.cpu_list([]), "")


class TestScheduleTopology(Base):
    def test_gpu_job_fast_cores_cpu_job_slow_end(self):
        t.cpu_topology = lambda cfg: BIGD
        with mock.patch.object(t, "gpu_inventory", lambda cfg: {0: 16376}):
            t.rpc(dict(submit=[dict(job("cpu", cpus=3), created=1), dict(job("gpu", cpus=2, gpus=1), created=2)]))
            db = t.hdb()
            t.schedule(db, dict(cores="0-23", mem="31G"), [])
        cores = {r[0]: r[1] for r in db.execute("SELECT id, cores FROM jobs")}
        self.assertEqual(cores, {"cpu": "9,10,11", "gpu": "0,1"})


def clpeak_run(ncpu, cpu_rates, gpus=()):
    """A clpeak 3 run as stdbench stores it: cpu_rates in G/s summed over all CPUs; gpus as (fp32 TFLOPS, GB/s)."""
    test = lambda tid, v: dict(id=tid, metrics=[dict(id="x", value=v * 0.9), dict(id="y", value=v)])
    devs = [dict(type="cpu", name="cpu", tests=[test(k, v * 1e9) for k, v in cpu_rates.items()])]
    devs += [dict(type="gpu", name="gpu%d" % i, tests=[test("single_precision_compute", tf * 1e12), test("global_memory_bandwidth", bw * 1e9)])
             for i, (tf, bw) in enumerate(gpus)]
    return dict(schema="clpeak/run", host=dict(logical_cores=ncpu), devices=devs)


class TestScores(ServerBase):
    def setUp(self):
        super().setUp()
        self.db.execute("DELETE FROM hosts")
        self.bench = os.path.join(self.home, "bench")
        for name, ncpu, run in (("bigd", 24, clpeak_run(24, dict(integer_compute=382, string_scan=1240, crc32c=381, utf8_validate=210),
                                                        [(34.3, 466)])),
                                ("cachy", 16, clpeak_run(16, dict(integer_compute=937, string_scan=1510, crc32c=602, utf8_validate=468),
                                                         [(9.97, 400)])),
                                ("llama", 30, clpeak_run(8, dict(integer_compute=1140, string_scan=2290, crc32c=635, utf8_validate=353)))):
            os.makedirs(os.path.join(self.bench, name))
            for stamp, body in (("2026-10-25_20-00-00", dict(schema="other")), ("2026-10-25_21-01-43", run)):
                with open(os.path.join(self.bench, name, "%s_%s.json" % (name, stamp)), "w") as f:
                    json.dump(body, f)
            with open(os.path.join(self.bench, name, "%s_2026-10-26_00-00-00.partial.json" % name), "w") as f:
                f.write("{")  # a run that died part-way is ignored
            self.status(name, free=ncpu, cores=ncpu, ngpu=1 if name != "llama" else 0)

    def status(self, name, free, cores, ngpu=0, gpu_claimed=0.0):
        gpus = [dict(index=i, claimed=gpu_claimed) for i in range(ngpu)]
        self.db.execute("INSERT INTO hosts(name, dest, seen, status) VALUES(?, 'local', ?, ?) ON CONFLICT(name) DO UPDATE SET "
                        "status=excluded.status, seen=excluded.seen", (name, time.time(), json.dumps(dict(
                            free=free, cores=cores, queued_cpus=0, gpus=gpus, gpu_claimable=list(range(ngpu)), queued_gpus=0))))

    def score(self, *argv):
        a = t.build_parser()[0].parse_args(["score", *argv])
        buf, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(buf), contextlib.redirect_stderr(err):
            t.score_cmd(self.db, a)
        return buf.getvalue(), err.getvalue()

    def test_import_from_stdbench(self):
        found = t.bench_scores(self.bench)
        self.assertEqual((found["bigd"]["cpu"], found["bigd"]["gpu"], found["cachy"]["cpu"], found["cachy"]["gpu"]), (18.4, 12.6, 49.7, 6.3))
        self.assertTrue(found["bigd"]["src"].endswith("bigd_2026-10-25_21-01-43.json"))
        out, err = self.score("--from", self.bench)
        self.assertIn("llama: CPU score skipped: benchmarked with 8 CPUs, the host now has 30", err)  # the container was smaller
        self.assertIn("host-less CPU jobs try: cachy > bigd > llama", out)
        self.assertIn("host-less GPU jobs try: bigd > cachy", out)
        self.score("llama", "--cpu", "41")
        self.assertIn("CPU jobs try: cachy > llama > bigd", self.score()[0])
        self.score("--from", self.bench)  # a re-import does not drop the score set by hand
        self.assertEqual(self.db.execute("SELECT cpu_score FROM hosts WHERE name='llama'").fetchone()[0], 41)

    def test_dispatch_goes_to_the_best_host_with_room(self):
        self.score("--from", self.bench)
        add = lambda name, **kw: t.add_job(self.db, dict(name=name, cmd="true", **kw))
        jobs = [add("c%d" % i, cpus=8) for i in range(3)] + [add("g", gpus=1, cpus=2)]
        t.dispatch(self.db)
        host = {r[0]: r[1] for r in self.db.execute("SELECT id, host FROM jobs")}
        # cachy (16 CPUs) takes two 8-CPU jobs, then it is full: the third goes to the next best, bigd
        self.assertEqual([host[j] for j in jobs], ["cachy", "cachy", "bigd", "bigd"])

    def test_unscored_hosts_come_last(self):
        self.score("--from", self.bench)
        self.score("cachy", "--clear")
        jid = t.add_job(self.db, dict(name="x", cmd="true", cpus=4))
        t.dispatch(self.db)
        self.assertEqual(self.db.execute("SELECT host FROM jobs WHERE id=?", (jid,)).fetchone()[0], "bigd")

    def test_full_gpu_host_falls_to_the_next(self):
        self.score("--from", self.bench)
        self.status("bigd", free=24, cores=24, ngpu=1, gpu_claimed=1.0)
        jid = t.add_job(self.db, dict(name="g", cmd="true", gpus=1))
        t.dispatch(self.db)
        self.assertEqual(self.db.execute("SELECT host FROM jobs WHERE id=?", (jid,)).fetchone()[0], "cachy")


SID = "cf93301b-ae23-4aed-8cf3-f5ee3fa033ed"
NO_AGENT = {k: "" for k in ("CLAUDE_CODE_SESSION_ID", "MAKI_SESSION_ID", "TINYSHED_OWNER", "TINYSHED_JOB")}


@unittest.skipUnless(shutil.which("git"), "needs git")
class TestOwner(Base):
    def setUp(self):
        super().setUp()
        self.repo = os.path.join(self.home, "my-proj")
        git = lambda *a, cwd=self.repo: subprocess.run(["git", *a], cwd=cwd, check=True, capture_output=True)
        os.makedirs(self.repo)
        git("init", "-q", "-b", "main")
        git("-c", "user.email=t@t", "-c", "user.name=t", "commit", "-q", "--allow-empty", "-m", "init")
        self.wt = os.path.join(self.home, "my-proj-feature")
        git("worktree", "add", "-q", "-b", "feature", self.wt)
        os.makedirs(os.path.join(self.repo, "sub"))

    def origin(self, cwd=None, **env):
        with mock.patch.dict(os.environ, dict(NO_AGENT, **env)):
            return t.owner_origin(cwd or self.repo)

    def test_claude_session(self):
        oid, o = self.origin(os.path.join(self.repo, "sub"), CLAUDE_CODE_SESSION_ID=SID)
        self.assertEqual(oid, "clau-my-proj-" + SID)
        self.assertEqual((o["agent"], o["session"], o["root"], o["branch"]), ("clau", SID, "my-proj", "main"))
        self.assertEqual(os.path.realpath(o["repo"]), os.path.realpath(self.repo))
        self.assertNotIn("worktree", o)
        self.assertEqual(len(o["commit"]), 40)

    def test_worktree_shares_the_project_root(self):
        oid, o = self.origin(self.wt, MAKI_SESSION_ID=SID)
        self.assertEqual(oid, "maki-my-proj-" + SID)  # the main repository's folder, not the worktree's
        self.assertEqual(o["branch"], "feature")
        self.assertEqual(os.path.realpath(o["worktree"]), os.path.realpath(self.wt))

    def test_person_outside_git(self):
        plain = os.path.join(self.home, "scratch dir")
        os.makedirs(plain)
        oid, o = self.origin(plain, USER="ana")
        self.assertEqual(oid, "user-scratch_dir")
        self.assertEqual((o["agent"], o["session"], o["user"]), ("user", None, "ana"))
        self.assertNotIn("repo", o)

    def test_inherited_inside_a_job(self):
        oid, o = self.origin(TINYSHED_OWNER="clau-my-proj-" + SID, TINYSHED_JOB="abcd1234")
        self.assertEqual(oid, "clau-my-proj-" + SID)
        self.assertEqual((o["parent"], o["agent"], o["session"]), ("abcd1234", "clau", SID))

    def test_explicit_owner(self):
        with mock.patch.dict(os.environ, dict(NO_AGENT, CLAUDE_CODE_SESSION_ID=SID)):
            oid, o = t.owner_origin(self.repo, explicit="nightly-ci")
        self.assertEqual(oid, "nightly-ci")
        self.assertNotIn("parent", o)
        for bad in ("", "has space", "x" * 129):
            with self.subTest(owner=bad), self.assertRaises(Exception):
                t.owner_id(bad)

    def test_parse_owner(self):
        self.assertEqual(t.parse_owner("clau-my-proj-" + SID), dict(agent="clau", root="my-proj", session=SID))
        self.assertEqual(t.parse_owner("maki-my-proj-2RDrm2Mmo11eosunnUWMWy"),  # maki's base58 session ids
                         dict(agent="maki", root="my-proj", session="2RDrm2Mmo11eosunnUWMWy"))
        for other in ("user-my-proj", "nightly-ci", "clau-x-not0a0uuid", "maki-x-has0zero", None):
            with self.subTest(owner=other):
                self.assertIsNone(t.parse_owner(other))

    def test_session_file(self):
        fake = os.path.join(self.home, "userhome")
        claude = os.path.join(fake, ".claude", "projects", "-Users-x-my-proj")
        os.makedirs(claude)
        open(os.path.join(claude, SID + ".jsonl"), "w").close()
        os.makedirs(os.path.join(fake, ".maki", "sessions"))
        open(os.path.join(fake, ".maki", "sessions", SID + ".jsonl"), "w").close()
        with mock.patch.dict(os.environ, HOME=fake):
            self.assertEqual(t.session_file(dict(agent="clau", session=SID)), os.path.join(claude, SID + ".jsonl"))
            self.assertTrue(t.session_file(dict(agent="maki", session=SID)).endswith(".maki/sessions/%s.jsonl" % SID))
            self.assertIsNone(t.session_file(dict(agent="clau", session="0" * 8 + SID[8:])))
            self.assertIsNone(t.session_file(dict(agent="user")))
            self.assertIsNone(t.session_file(dict(agent="maki", session="../../etc/passwd")))

    def test_owner_travels_to_the_host_and_back(self):
        origin = json.dumps(dict(agent="clau", session=SID, repo=self.repo))
        t.rpc(dict(submit=[job("j1", owner="clau-my-proj-" + SID, origin=origin)]))
        r = t.hdb().execute("SELECT owner, origin FROM jobs WHERE id='j1'").fetchone()
        self.assertEqual((r[0], r[1]), ("clau-my-proj-" + SID, origin))
        self.assertEqual(self.fired[-1]["data"]["owner"], "clau-my-proj-" + SID)  # events carry it to the server mirror

    def test_submit_records_owner_and_lookup_prefers_direct_origin(self):
        db = t.sdb()
        with mock.patch.dict(os.environ, dict(NO_AGENT, CLAUDE_CODE_SESSION_ID=SID)), contextlib.chdir(self.wt):
            jid = t.submit(db, ["-n", "train", "--", "true"])
        with mock.patch.dict(os.environ, dict(NO_AGENT, TINYSHED_OWNER="clau-my-proj-" + SID, TINYSHED_JOB=jid)), \
                contextlib.chdir(self.home):
            t.submit(db, ["-n", "child", "--", "true"])
        b = t.unpack(db.execute("SELECT j FROM jobs WHERE id=?", (jid,)).fetchone()[0])
        self.assertEqual(b["owner"], "clau-my-proj-" + SID)
        (g,) = t.owners(db, "my-proj")
        self.assertEqual((g["jobs"], g["states"]), (2, {"pending": 2}))
        self.assertEqual(g["origin"]["branch"], "feature")  # the session's own submit, not its job's
        self.assertEqual(g["origin"]["session"], SID)
        self.assertEqual(t.owners(db, "nobody"), [])


class TestCli(Base):
    def run_cli(self, *argv):
        saved = sys.argv
        sys.argv = ["tshed"] + list(argv)
        buf = io.StringIO()
        try:
            with contextlib.redirect_stdout(buf), contextlib.redirect_stderr(io.StringIO()):
                t.main()
        finally:
            sys.argv = saved
        return buf.getvalue()

    def test_hosts_shows_last_known_state_without_syncing(self):
        def boom():
            raise AssertionError("hosts must not contact hosts")
        t.sync_all = boom
        db = t.sdb()
        db.execute("INSERT INTO hosts(name, dest, seen, status) VALUES('gpu1', 'gpu1.local', ?, ?)",
                   (time.time() - 30, json.dumps(status())))
        out = self.run_cli("hosts")
        self.assertIn("gpu1", out)
        self.assertIn("30s", out)  # Seen: the age of what is shown
        js = json.loads(self.run_cli("hosts", "--json"))
        self.assertEqual(js["name"], "gpu1")
        self.assertAlmostEqual(js["seen"], time.time() - 30, delta=5)

    def test_hosts_rm(self):
        t.sdb().execute("INSERT INTO hosts(name, dest) VALUES('gpu1', 'x')")
        self.run_cli("hosts", "--rm", "gpu1")
        self.assertEqual(t.sdb().execute("SELECT count(*) FROM hosts").fetchone()[0], 0)
        with self.assertRaises(t.Fail):
            self.run_cli("hosts", "--rm", "gpu1")

    def test_ls_owner_filters_and_owner_command(self):
        t.sync_all = lambda: None
        db = t.sdb()
        for name, owner in (("a", "clau-proj-" + SID), ("b", "maki-other-" + SID), ("c", None)):
            t.add_job(db, dict(name=name, cmd="true", owner=owner))
        names = lambda *argv: sorted(json.loads(l)["name"] for l in self.run_cli("ls", "--json", *argv).splitlines())
        self.assertEqual(names(), ["a", "b", "c"])
        self.assertEqual(names("--owner", "proj"), ["a"])
        self.assertEqual(names("--owner", SID[:8]), ["a", "b"])
        with mock.patch.dict(os.environ, dict(NO_AGENT, TINYSHED_OWNER="maki-other-" + SID)):
            self.assertEqual(names("--mine"), ["b"])
            self.assertEqual(self.run_cli("owner").splitlines()[0], "maki-other-" + SID)
        out = self.run_cli("owner", "proj")
        self.assertIn("clau-proj-" + SID, out)
        self.assertIn("1 pending", out)
        with self.assertRaises(t.Fail):
            self.run_cli("owner", "nobody")

    def test_completion_covers_public_commands(self):
        p, sub, public = t.build_parser()
        self.assertIn("hosts", public)
        for shell in ("bash", "zsh", "fish"):
            with self.subTest(shell=shell):
                script = t.completion(shell, sub, public)
                for name in public:
                    self.assertIn(name, script)
        self.assertNotIn("_run", public)  # internal commands have no help= and stay hidden


# ───────────────────────────────────────────────────────────────── review fixes: ownership and lifecycle

class LoopbackHost(ServerBase):
    """Server and host share one temp home: remote() runs the host's rpc in-process, so a sync is real end to end.
    lose_reply: the request is processed, then the answer is lost (an ssh drop after the command ran)."""

    def setUp(self):
        super().setUp()
        self.db.execute("INSERT INTO hosts(name, dest) VALUES('h2', 'local:/elsewhere')")
        self.mode, self.sent = "ok", []
        p = mock.patch.object(t, "remote", self.remote)
        p.start()
        self.addCleanup(p.stop)

    def remote(self, dest, args, input=None, **kw):
        req = json.loads(input)
        self.sent.append((dest, req))
        if self.mode == "unreached":
            raise t.Unreached("ssh: connect to host h1 port 22: Connection refused")
        if self.mode == "down":
            raise t.Fail("timed out")
        out = json.dumps(t.rpc(req))
        if self.mode == "lose_reply":
            raise t.Fail("Connection reset by peer")
        return out

    def row(self, jid):
        return self.db.execute("SELECT host, state, sent, tried, gen, cancel FROM jobs WHERE id=?", (jid,)).fetchone()

    def host_state(self, jid):
        return t.state_of(t.hdb(), jid)


class TestDelivery(LoopbackHost):
    def test_move_after_lost_reply_withdraws_first(self):
        jid = t.add_job(self.db, dict(name="x", cmd="true"), host="h1")
        self.mode = "lose_reply"
        self.assertIsNone(t.sync_host("h1"))
        self.assertEqual(self.host_state(jid), "queued")  # it got there...
        self.assertEqual(self.row(jid)[:4], ("h1", "pending", 0, 1))  # ...but the server only knows it may have
        self.mode = "ok"
        t.move_job(self.db, jid, "h2")
        self.assertEqual(self.host_state(jid), "moved")  # withdrawn from h1 before it was re-pinned
        self.assertEqual(self.row(jid)[:5], ("h2", "pending", 0, 0, 1))
        late = dict(self.sent[0][1]["submit"][0])  # the first copy, delivered late (a slow ssh session)
        t.rpc(dict(submit=[late]))
        self.assertEqual(self.host_state(jid), "moved")  # never revived

    def test_move_with_unknown_outcome_and_host_down_refuses(self):
        jid = t.add_job(self.db, dict(name="x", cmd="true"), host="h1")
        self.mode = "lose_reply"
        t.sync_host("h1")
        self.mode = "down"
        with self.assertRaisesRegex(t.Fail, "may have reached h1"):
            t.move_job(self.db, jid, "h2")
        self.assertEqual(self.row(jid)[0], "h1")

    def test_never_reached_host_moves_freely(self):
        jid = t.add_job(self.db, dict(name="x", cmd="true"), host="h1")
        self.mode = "unreached"
        t.sync_host("h1")
        self.assertEqual(self.row(jid)[3], 0)  # ssh never connected: provably not delivered
        n = len(self.sent)
        t.move_job(self.db, jid, "h2")  # h1 is still down, and need not be asked
        self.assertEqual((self.row(jid)[0], len(self.sent)), ("h2", n))

    def test_withdraw_of_absent_job_blocks_its_late_submit(self):
        t.rpc(dict(withdraw=["j1"], withdraw_gen={"j1": 0}))
        t.rpc(dict(submit=[job("j1", gen=0)]))
        self.assertIsNone(self.host_state("j1"))
        t.rpc(dict(submit=[job("j1", gen=1)]))  # moved back: a newer assignment
        self.assertEqual(self.host_state("j1"), "queued")

    def test_generation_gates_moving_back(self):
        t.rpc(dict(submit=[job("j1", gen=0)]))
        t.rpc(dict(withdraw=["j1"], withdraw_gen={"j1": 0}))
        t.rpc(dict(submit=[job("j1", gen=0)]))
        self.assertEqual(self.host_state("j1"), "moved")
        t.rpc(dict(submit=[job("j1", gen=1)]))
        self.assertEqual(self.host_state("j1"), "queued")

    def test_move_racing_a_sync_is_never_sent(self):
        """A sync read the row; a move re-pinned it before the sync marked it tried: the stale copy stays home."""
        jid = t.add_job(self.db, dict(name="x", cmd="true"), host="h1")
        self.db.execute("UPDATE jobs SET stage=? WHERE id=?", (json.dumps(dict(push=[["f", "f", False]])), jid))

        def stage_then_moved(db, jid_, host, st):  # runs between the sync's read and its offer
            t.move_job(self.db, jid_, "h2")
            return True
        with mock.patch.object(t, "stage_once", stage_then_moved), mock.patch.object(t, "STAGE_MODE", "sync"):
            t.sync_host("h1")
        self.assertEqual([r["submit"] for d, r in self.sent if d == "local:/nowhere"], [[]])
        self.assertIsNone(self.host_state(jid))
        self.assertEqual(self.row(jid)[:5], ("h2", "pending", 0, 0, 1))

    def test_cancel_after_lost_reply_reaches_the_host(self):
        jid = t.add_job(self.db, dict(name="x", cmd="true"), host="h1")
        self.mode = "lose_reply"
        t.sync_host("h1")
        self.mode = "ok"
        t.cancel(self.db, jid)
        self.assertEqual(self.row(jid)[1], "pending")  # not cancelled on the server alone: the host may hold it
        t.sync_host("h1")
        self.assertEqual(self.host_state(jid), "cancelled")
        self.assertEqual(self.row(jid)[1], "cancelled")

    def test_cancel_of_never_arrived_job_is_final_on_the_host(self):
        jid = t.add_job(self.db, dict(name="x", cmd="true"), host="h1")
        self.mode = "unreached"
        t.sync_host("h1")
        self.db.execute("UPDATE jobs SET tried=1 WHERE id=?", (jid,))  # say the outcome was unknown
        late = dict(t.unpack(self.db.execute("SELECT j FROM jobs WHERE id=?", (jid,)).fetchone()[0]), gen=0)
        self.mode = "ok"
        t.cancel(self.db, jid)
        t.sync_host("h1")
        self.assertEqual(self.row(jid)[1], "cancelled")
        self.assertIn("cancelled", self.kinds())
        t.rpc(dict(submit=[late]))  # the lost copy turns up after all
        self.assertIsNone(self.host_state(jid))

    def test_force_cancel_while_host_is_down_reaches_it_when_back(self):
        jid = t.add_job(self.db, dict(name="x", cmd="true"), host="h1")
        t.sync_host("h1")
        t.hdb().execute("UPDATE jobs SET state='running' WHERE id=?", (jid,))  # it started there
        self.mode = "down"
        t.cancel(self.db, jid, force=True)
        self.assertEqual(self.row(jid)[1], "cancelled")  # declared on the server; the host was not asked
        self.assertIn("cancelled", self.kinds())
        self.mode = "ok"
        t.sync_host("h1")
        self.assertEqual(t.hdb().execute("SELECT cancel, state FROM jobs WHERE id=?", (jid,)).fetchone()[:],
                        (1, "running"))  # flagged: its watchdog kills it
        self.assertEqual(self.row(jid)[1], "cancelled")
        self.assertEqual(self.row(jid)[5], 0)  # the host heard the flag: it is not re-sent
        t.sync_host("h1")
        self.assertFalse(self.sent[-1][1].get("cancel"))


class TestFinalPull(LoopbackHost):
    def setUp(self):
        super().setUp()
        self.out = os.path.join(self.home, "results")
        self.jid = t.add_job(self.db, dict(name="x", cmd="true"), host="h1")
        self.db.execute("UPDATE jobs SET sent=1, state='running', stage=? WHERE id=?",
                        (json.dumps(dict(git="abc", staged="h1", pull=[["out", self.out]], pull_on=["done"])), self.jid))
        for name, fn in (("remote", lambda dest, args, input=None, **kw: json.dumps(dict(paths={"out": ["/w/out", True, True]}))),
                         ("over_ssh", lambda dest, argv_for, **kw: "")):
            p = mock.patch.object(t, name, fn)
            p.start()
            self.addCleanup(p.stop)

    def test_fetch_while_running_does_not_count_as_collected(self):
        done, errs = t.pull_job(self.db, self.jid)
        self.assertEqual((len(done), errs), (1, []))
        self.db.execute("UPDATE jobs SET state='done' WHERE id=?", (self.jid,))
        self.assertEqual(t.pulls_due(self.db), [self.jid])  # the final results are still owed
        self.assertEqual(t.clean_due(self.db), [])  # so the work dir must stay
        t.pull_job(self.db, self.jid)
        self.assertEqual(t.pulls_due(self.db), [])
        self.assertEqual(t.clean_due(self.db), [self.jid])


class TestForceHostless(ServerBase):
    def test_force_picks_the_host_with_most_spare_cores(self):
        for name, free, ngpu in (("h1", 2, 0), ("h2", 6, 0), ("g", 4, 1)):
            self.db.execute("INSERT OR REPLACE INTO hosts(name, dest, seen, status) VALUES(?,?,?,?)", (name, "local", time.time(), json.dumps(
                dict(free=free, cores=8, queued_cpus=0, gpus=[dict(index=i, claimed=0) for i in range(ngpu)], gpu_claimable=list(range(ngpu))))))
        cpu = t.add_job(self.db, dict(name="c", cmd="true"))
        gpu = t.add_job(self.db, dict(name="g", cmd="true", gpus=1))
        with mock.patch.object(t, "sync_host", lambda host, extra=None: dict(forced={k: "running" for k in extra["force"]})):
            self.assertEqual(t.force_job(self.db, cpu), ("h2", "running"))
            self.assertEqual(t.force_job(self.db, gpu), ("g", "running"))  # the only host it can run on
        self.db.execute("DELETE FROM hosts")
        with self.assertRaisesRegex(t.Fail, "no live host"):
            t.force_job(self.db, t.add_job(self.db, dict(name="d", cmd="true")))


class TestGpuPlacement(ServerBase):
    def status(self, name, gpus, score=None, queued_gpu=()):
        self.db.execute("INSERT OR REPLACE INTO hosts(name, dest, seen, status, gpu_score) VALUES(?,?,?,?,?)", (name, "local", time.time(), json.dumps(dict(
            free=8, cores=8, queued_cpus=0, gpu_claimable=list(range(len(gpus))), queued_gpus=sum(q[0] for q in queued_gpu),
            queued_gpu=[list(q) for q in queued_gpu],
            gpus=[dict(index=i, mem_total=24000, claimed=c, vram_claimed=v) for i, (c, v) in enumerate(gpus)])), score))

    def host(self, jid):
        return self.db.execute("SELECT host FROM jobs WHERE id=?", (jid,)).fetchone()[0]

    def test_whole_gpu_needs_one_whole_device(self):
        self.db.execute("DELETE FROM hosts")
        self.status("fast", [(0.5, 0), (0.5, 0)], score=50)  # one GPU's worth of share in total, but on two devices
        self.status("slow", [(0.0, 0)], score=10)
        jid = t.add_job(self.db, dict(name="g", cmd="true", gpus=1))
        t.dispatch(self.db)
        self.assertEqual(self.host(jid), "slow")

    def test_vram_must_fit_on_the_device(self):
        self.db.execute("DELETE FROM hosts")
        self.status("fast", [(0.25, 22000)], score=50)  # share left, VRAM not
        self.status("slow", [(0.0, 0)], score=10)
        jid = t.add_job(self.db, dict(name="g", cmd="true", gpus=0.5, vram_mb=8000))
        t.dispatch(self.db)
        self.assertEqual(self.host(jid), "slow")

    def test_queued_gpu_jobs_are_placed_first(self):
        self.db.execute("DELETE FROM hosts")
        self.status("fast", [(0.0, 0), (0.0, 0)], score=50, queued_gpu=[(1, 0)])  # its queue takes GPU 0
        a = t.add_job(self.db, dict(name="a", cmd="true", gpus=1))
        b = t.add_job(self.db, dict(name="b", cmd="true", gpus=1))
        t.dispatch(self.db)
        self.assertEqual((self.host(a), self.host(b)), ("fast", None))  # GPU 1 for a, nothing left for b

    def test_host_reports_queued_gpu_requests_in_order(self):
        t.rpc(dict(submit=[job("lo", gpus=0.5, vram_mb=100), job("hi", gpus=1, prio=9), job("cpu")]))
        self.assertEqual(t.status(t.hdb(), dict(cores="0-1"))["queued_gpu"], [[1.0, 0], [0.5, 100]])


class TestTeardown(Base):
    def args(self, **kw):
        return __import__("argparse").Namespace(**dict(dict(purge=True, force=False), **kw))

    def setUp(self):
        super().setUp()
        for name in ("stop_agent", "boot_persist"):  # never the machine's real crontab or agent
            p = mock.patch.object(t, name, lambda *a: None)
            p.start()
            self.addCleanup(p.stop)

    def test_paused_job_blocks_purge(self):
        t.rpc(dict(submit=[job("j1")]))
        t.hdb().execute("UPDATE jobs SET state='paused' WHERE id='j1'")
        with self.assertRaisesRegex(t.Fail, "running or paused"):
            t.teardown(self.args())
        with self.assertRaisesRegex(t.Fail, "running or paused"):
            t.teardown(self.args(force=True))
        self.assertTrue(os.path.exists(os.path.join(self.home, "host.db")))

    def test_job_started_before_the_agent_stopped_blocks_purge(self):
        t.rpc(dict(submit=[job("j1")]))
        started = lambda: t.hdb().execute("UPDATE jobs SET state='running' WHERE id='j1'")
        with mock.patch.object(t, "stop_agent", started):
            with self.assertRaisesRegex(t.Fail, "still running"):
                t.teardown(self.args(force=True))
        self.assertEqual(self.launched, [["agent"]])  # the agent it stopped is started again
        self.assertTrue(os.path.exists(os.path.join(self.home, "host.db")))


@unittest.skipUnless(hasattr(os, "getsid"), "needs sessions")
class TestKillSession(unittest.TestCase):
    def test_kill_reaches_other_process_groups(self):
        """set -m puts the background sleep in its own process group, inside the job's session."""
        p = subprocess.Popen(["bash", "-c", "set -m; sleep 60 & echo $!; wait"], stdout=subprocess.PIPE, text=True,
                             start_new_session=True)
        child = int(p.stdout.readline())
        self.assertNotEqual(os.getpgid(child), p.pid)
        self.assertIn(child, t.session_pids(p.pid))
        t.kill_group(p, grace=2)
        p.stdout.close()
        deadline = time.time() + 5
        while time.time() < deadline and child in t.session_pids(p.pid):
            time.sleep(0.05)
        self.assertEqual(t.session_pids(p.pid), [])


class TestDependencies(LoopbackHost):
    def add(self, name, after=(), host="h1", **spec):
        return t.add_job(self.db, dict(name=name, cmd="true", **spec), host=host, parents=t.parent_ids(self.db, list(after)))

    def state(self, jid):
        return self.db.execute("SELECT state FROM jobs WHERE id=?", (jid,)).fetchone()[0]

    def end(self, jid, state, eid, final=True):
        """The host reports jid ended (state queued + final False: a failure that will be retried)."""
        epoch = self.db.execute("SELECT epoch FROM hosts WHERE name='h1'").fetchone()[0] or "E"  # a real sync's, if one ran
        t.ingest(self.db, "h1", epoch, [self.ev(eid, jid=jid, kind=state if final else "error", state=state, final=final)])

    def test_child_waits_for_all_parents(self):
        a, b = self.add("a"), self.add("b")
        c = self.add("c", after=["a,b"])  # names, comma list
        self.assertEqual(self.state(c), "held")
        self.end(a, "done", 1)
        self.assertEqual(self.state(c), "held")  # AND: b is not done yet
        self.end(b, "done", 2)
        self.assertEqual(self.state(c), "pending")
        self.assertEqual([e["data"]["parents"] for e in self.fired if e["kind"] == "released"], [[a, b]])

    def test_held_job_reaches_no_host(self):
        a = self.add("a")
        c = self.add("c", after=[a])
        t.sync_host("h1")
        self.assertEqual([j["id"] for d, r in self.sent for j in r["submit"]], [a])
        self.assertEqual((self.host_state(a), self.host_state(c)), ("queued", None))
        self.end(a, "done", 99)
        t.sync_host("h1")
        self.assertEqual(self.host_state(c), "queued")  # released: delivered at the next sync

    def test_failed_parent_cancels_the_tree(self):
        a = self.add("a")
        b = self.add("b", after=[a])
        c = self.add("c", after=[b])
        self.end(a, "oom", 1)
        self.assertEqual((self.state(b), self.state(c)), ("cancelled", "cancelled"))
        why = {r[0]: t.unpack(r[1]).get("why") for r in self.db.execute("SELECT id, j FROM jobs")}
        self.assertEqual((why[b], why[c]), ("parent %s ended oom" % a, "parent %s ended cancelled" % b))

    def test_retrying_parent_keeps_child_waiting(self):
        a = self.add("a", retries=2)
        c = self.add("c", after=[a])
        self.end(a, "queued", 1, final=False)  # attempt 1 failed, a retry is coming
        self.assertEqual(self.state(c), "held")
        self.end(a, "done", 2)
        self.assertEqual(self.state(c), "pending")

    def test_cancelled_parent_on_the_server(self):
        a = self.add("a", host=None)
        c = self.add("c", after=[a], host=None)
        t.cancel(self.db, a)
        self.assertEqual(self.state(c), "cancelled")

    def test_release_missed_by_an_older_process(self):
        """An old dashboard ingested the parent's end without releasing; the next sync_all catches up."""
        a = self.add("a", host=None)
        c = self.add("c", after=[a], host=None)
        d = self.add("d", after=[a], host=None)
        self.db.execute("UPDATE jobs SET state='done' WHERE id=?", (a,))
        self.db.execute("UPDATE jobs SET cancel=1 WHERE id=?", (d,))  # old cancel(): flag only
        with mock.patch.object(t, "sync_host", lambda *a, **k: None):
            t.sync_all()
        self.assertEqual((self.state(c), self.state(d)), ("pending", "cancelled"))

    def test_submit_checks_parents(self):
        a = self.add("a")
        self.end(a, "done", 1)
        self.assertEqual(self.state(self.add("c", after=[a])), "pending")  # nothing left to wait for
        f = self.add("f")
        self.end(f, "error", 2)
        with self.assertRaisesRegex(t.Fail, "already ended error"):
            self.add("d", after=[f])
        with self.assertRaisesRegex(t.Fail, "no such job"):
            self.add("d", after=["nothing"])

    def test_held_jobs_are_not_dispatched_forced_or_released_by_a_move(self):
        self.db.execute("UPDATE hosts SET seen=?, status=? WHERE name='h1'",
                        (time.time(), json.dumps(dict(free=8, cores=8, queued_cpus=0))))
        a = self.add("a", host=None)
        c = self.add("c", after=[a], host=None)
        t.dispatch(self.db)
        hosts = {r[0]: r[1] for r in self.db.execute("SELECT id, host FROM jobs")}
        self.assertEqual((hosts[a], hosts[c]), ("h1", None))
        with self.assertRaisesRegex(t.Fail, "waits for its parents"):
            t.force_job(self.db, c)
        t.move_job(self.db, c, "h2")
        self.assertEqual(self.db.execute("SELECT host, state FROM jobs WHERE id=?", (c,)).fetchone()[:], ("h2", "held"))

    def test_cli_after_flag_and_show(self):
        a = self.add("a")
        with mock.patch.dict(os.environ, NO_AGENT):
            c = t.submit(self.db, ["-n", "c", "-H", "h1", "--after", a, "--", "true"])
        j = t.job_row(self.db.execute("SELECT * FROM jobs WHERE id=?", (c,)).fetchone(), {"cmd": "true"})
        self.assertEqual(j["parents"], [a])
        self.assertIn("After: " + a, "".join(x for _, x in t.deps_segs(j)))


class TestTree(unittest.TestCase):
    J = staticmethod(lambda i, st="queued", par=(): dict(id=i, state=st, parents=list(par), name=i))

    def test_children_sit_under_their_parent(self):
        J = self.J
        rows = [J("a", "running"), J("x"), J("b", par=["a"]), J("c", par=["a"]), J("d", par=["b"])]
        got = [(j["tree"], j["id"]) for j in t.tree_order(rows)]
        self.assertEqual(got, [("", "a"), ("├─ ", "b"), ("│  └─ ", "d"), ("└─ ", "c"), ("", "x")])

    def test_sections_and_missing_parents(self):
        J = self.J
        rows = [J("y", "held", ["z"]), J("w", "held", ["gone"]), J("z", "done")]
        self.assertEqual([(j["tree"], j["id"]) for j in t.tree_order(rows)], [("", "y"), ("", "w"), ("", "z")])

    def test_several_parents_one_row(self):
        J = self.J
        out = t.tree_order([J("a"), J("b"), J("c", par=["b", "a"])])
        self.assertEqual([j["id"] for j in out], ["a", "b", "c"])  # under its first parent, once
        self.assertEqual(out[2]["tree"], "└─ ")

    def test_deep_chain_keeps_the_name_column_width(self):
        rows = [self.J("j0", "running")] + [self.J("j%d" % i, par=["j%d" % (i - 1)]) for i in range(1, 1500)]
        out = t.tree_order(rows)  # no recursion limit
        self.assertEqual(len(out), 1500)
        widths = {len("".join(x for _, x in t.name_segs(j))) for j in out}
        self.assertEqual(widths, {t.NAME_W})  # every row the same width, the prefix included
        self.assertTrue(all(t.name_segs(j)[1][1].startswith(j["name"]) for j in out))  # names never cut

    def test_header_widens_with_the_tree(self):
        J = lambda i, name, par=(): dict(self.J(i, par=par), name=name)  # 8-character ids, as real ones
        out = t.tree_order([J("aaaa0001", "dt-fetch"), J("aaaa0002", "dt-prep-a", ["aaaa0001"]), J("aaaa0003", "dt-train-a1", ["aaaa0002"])])
        head = t.job_head(out[0]["tree_w"])
        row = "".join(x for _, x in t.job_segs(dict(out[2], cmd="sleep 1", prio=0, host="m3", cancel=0, t=0, now=0)))
        self.assertIn("   └─ dt-train-a1", row)
        self.assertEqual(head.index("Command"), row.index("sleep 1"))  # Command still lines up


class TestJobListTree(ServerBase):
    def test_dashboard_rows_are_the_tree(self):
        a = t.add_job(self.db, dict(name="a", cmd="true"))
        b = t.add_job(self.db, dict(name="b", cmd="true"))
        c = t.add_job(self.db, dict(name="kiddo", cmd="true"), parents=[a])
        cache = t.JobList()
        cache.refresh(self.db, ({}, {}))
        rows = cache.shown("", True)
        self.assertEqual([j["id"] for j in rows], [a, c, b])
        self.assertIs(cache.shown("", True), rows)  # cached between frames
        self.assertEqual([cache.position(rows, x) for x in (a, b, c)], [0, 2, 1])
        self.assertEqual([j["id"] for j in cache.shown("kiddo", True)], [c])  # search hits the child alone: a root


class TestBugFixes(LoopbackHost):
    def test_resolve_prefers_exact_name_over_prefix_and_escapes_like(self):
        a = t.add_job(self.db, dict(name="a", cmd="true"), jid="b1234567")
        b = t.add_job(self.db, dict(name="b", cmd="true"), jid="456789ab")
        c = t.add_job(self.db, dict(name="a_1", cmd="true"), jid="99990000")
        self.assertEqual(t.resolve(self.db, "b"), b)  # exact name beats 1-char id prefix of a
        self.assertEqual(t.resolve(self.db, "b1234567"), a)  # exact id always wins
        self.assertEqual(t.resolve(self.db, "a_1"), c)  # '_' is not a SQL LIKE wildcard
        with self.assertRaises(t.Fail):
            t.resolve(self.db, "%")
        with self.assertRaises(t.Fail):
            t.resolve(self.db, "")

    def test_move_job_cannot_resurrect_cancelled_job(self):
        jid = t.add_job(self.db, dict(name="x", cmd="true"), host="h1")
        self.db.execute("UPDATE jobs SET tried=1, cancel=1 WHERE id=?", (jid,))
        with self.assertRaisesRegex(t.Fail, "being cancelled"):
            t.move_job(self.db, jid, "h2")

    def test_sync_all_delivers_pinned_released_child_immediately(self):
        a = t.add_job(self.db, dict(name="parent", cmd="true"), host="h1")
        c = t.add_job(self.db, dict(name="child", cmd="true"), host="h1", parents=[a])
        t.sync_host("h1")
        self.assertEqual(self.host_state(c), None)
        # parent ends done on host h1; next sync_all ingests it, releases c, and delivers c in the same pass
        hdb = t.hdb()
        t.finish(hdb, a, "done", rc=0)
        hdb.close()
        with mock.patch.object(t, "par", lambda fn, items: [fn(i) for i in items]):
            t.sync_all()
        self.assertEqual(self.host_state(c), "queued")

    def test_fit_gpus_does_not_clamp_non_forced(self):
        free = {0: [1.0, 24000, 24000]}
        self.assertIsNone(t.fit_gpus(2, 0, free, force=False))
        self.assertEqual(t.fit_gpus(2, 0, free, force=True), [[0, 1.0, 24000]])

    def test_parse_gpu_and_battery_edge_cases(self):
        self.assertIsNone(t.parse_gpu("NVIDIA-SMI has failed because it couldn't communicate with the NVIDIA driver."))
        out = '  "BatteryInstalled" = Yes\n  "MaxCapacity" = 100\n  "CurrentCapacity" = 95\n  "ExternalConnected" = Yes\n  "Amperage" = -150\n  "Voltage" = 12000\n'
        b = t.parse_battery(out)
        self.assertEqual(b, dict(pct=95, on_battery=False, eta_min=None, watts=None))

    def test_parse_cores_validation(self):
        self.assertEqual(t.parse_cores("0,0,1-2"), [0, 1, 2])
        for bad in ("", "3-1", "0-", "-1", 3):
            with self.assertRaises(ValueError):
                t.parse_cores(bad)

    def test_clean_job_staged_none_and_pulls_due_skips_unsent(self):
        jid = t.add_job(self.db, dict(name="x", cmd="true"), host="h1")
        self.db.execute("UPDATE jobs SET state='cancelled', sent=0, stage=? WHERE id=?",
                        (json.dumps(dict(git="abc", staged=None, stale=["h1"], pull=[["o", "/tmp/o"]], pull_on=["cancelled"])), jid))
        self.assertEqual(t.pulls_due(self.db), [])
        self.assertEqual(t.clean_due(self.db), [jid])
        self.assertEqual(t.clean_job(self.db, jid), [])

    def test_save_contrast_creates_home_and_completions_fixed(self):
        fresh = os.path.join(self.home, "fresh_dir")
        with mock.patch.object(t, "HOME", fresh):
            t.save_contrast(5)
        self.assertTrue(os.path.exists(os.path.join(fresh, "contrast")))
        _, sub, public = t.build_parser()
        fish = t.completion("fish", sub, public)
        self.assertNotIn("__fish_seen_subcommand_from stats' -a '(tshed _complete hosts)'", fish)
        self.assertNotIn("__fish_seen_subcommand_from owner' -a '(tshed _complete jobs)'", fish)
        self.assertIn("__fish_seen_subcommand_from score' -a '(tshed _complete hosts)'", fish)
        self.assertIn("__fish_seen_subcommand_from pause' -a '(tshed _complete active)'", fish)

    def test_move_job_checks_destination_gpus(self):
        self.db.execute("INSERT INTO hosts(name,dest,seen,status) VALUES('cpuonly','local:/tmp/x',?,?)",
                        (time.time(), json.dumps(dict(cores=4, free=4, queued_cpus=0, gpu_claimable=[], gpus=[]))))
        self.db.execute("UPDATE hosts SET seen=?, status=? WHERE name='h1'",
                        (time.time(), json.dumps(dict(cores=4, free=4, queued_cpus=0, gpu_claimable=[0],
                                                      gpus=[dict(index=0, mem_total=12000, claimed=0, vram_claimed=0)]))))
        jid = t.add_job(self.db, dict(name="gjob", cmd="true", gpus=1), host="h1")
        with self.assertRaisesRegex(t.Fail, "GPU"):
            t.move_job(self.db, jid, "cpuonly")

    def test_submit_validates_numeric_bounds_and_host_caps_clamps_cpus(self):
        with mock.patch.dict(os.environ, NO_AGENT):
            for bad in (["-n", "x", "-c", "0", "--", "true"], ["-n", "x", "-c", "-2", "--", "true"],
                        ["-n", "x", "-r", "-1", "--", "true"]):
                with self.assertRaises(t.Fail):
                    t.submit(self.db, bad)
        self.db.execute("UPDATE hosts SET seen=?, status=? WHERE name='h1'",
                        (time.time(), json.dumps(dict(cores=4, free=4, queued_cpus=0))))
        t.add_job(self.db, dict(name="big", cmd="true", cpus=32), host="h1")
        self.assertEqual(t.host_caps(self.db)["h1"]["cpu"], 0)  # clamped to 4, not 4 - 32 = -28

    def test_check_cfg_server_reallocate_keys(self):
        self.assertEqual(t.check_cfg({"auto_reallocate": True, "down_after": 30, "reallocate_queued": False})["down_after"], 30)
        for bad in ({"auto_reallocate": "yes"}, {"reallocate_queued": 1}, {"down_after": -5}, {"down_after": "nope"}):
            with self.subTest(cfg=bad), self.assertRaises(t.Fail):
                t.check_cfg(bad)


class TestRebalance(ServerBase):
    def add_host(self, name, cores=4, free=None, mem_cap=None, gpus=(), cpu_score=None, gpu_score=None, err=None):
        st = dict(now=time.time(), skew=0, cores=cores, free=cores if free is None else free, queued_cpus=0,
                  mem_cap_mb=mem_cap, mem_claimed_mb=0, queued_mem_mb=0,
                  gpu_claimable=[g["index"] for g in gpus], gpus=list(gpus), queued_gpu=[])
        self.db.execute("INSERT OR REPLACE INTO hosts(name,dest,seen,err,status,cpu_score,gpu_score) VALUES(?,?,?,?,?,?,?)",
                        (name, "local:/tmp/" + name, time.time(), err, json.dumps(st), cpu_score, gpu_score))

    def add_queued(self, host, name, cpus=4, expect=100, prio=0, gpus=0, vram_mb=0, mem_mb=0, state="queued", sent=1, **kw):
        jid = t.add_job(self.db, dict(name=name, cmd="true", cpus=cpus, expect=expect, prio=prio, gpus=gpus,
                                      vram_mb=vram_mb, mem_mb=mem_mb, **kw), host=host)
        self.db.execute("UPDATE jobs SET state=?, sent=? WHERE id=?", (state, sent, jid))
        return jid

    def test_rebalance_single_candidate_reduces_makespan(self):
        self.add_host("a", cores=4)
        self.add_host("b", cores=4)
        for i in range(3):
            self.add_queued("a", "j%d" % i, cpus=4, expect=100, prio=3 - i)
        plan = t.plan_rebalance(self.db, "a", ["b"])
        self.assertEqual(plan["before"], {"a": 300.0, "b": 0.0})
        self.assertEqual(plan["after"], {"a": 200.0, "b": 100.0})
        self.assertEqual(len(plan["moves"]), 1)
        self.assertEqual(plan["moves"][0]["name"], "j2")  # lowest priority moved first
        self.assertEqual(plan["moves"][0]["to_host"], "b")

    def test_rebalance_k_candidates(self):
        self.add_host("a", cores=4)
        self.add_host("b", cores=4)
        self.add_host("c", cores=4)
        for i in range(4):
            self.add_queued("a", "j%d" % i, cpus=4, expect=100)
        plan = t.plan_rebalance(self.db, "a", ["b", "c"])
        self.assertEqual(plan["before"], {"a": 400.0, "b": 0.0, "c": 0.0})
        self.assertEqual(plan["after"], {"a": 200.0, "b": 100.0, "c": 100.0})
        self.assertEqual(len(plan["moves"]), 2)
        self.assertEqual({m["to_host"] for m in plan["moves"]}, {"b", "c"})

    def test_rebalance_noop_when_no_improvement(self):
        self.add_host("a", cores=8)
        self.add_host("b", cores=4)
        # 2x 4-core jobs run in parallel on 8-core host a -> 100s; moving 1 to b still leaves max=100s
        self.add_queued("a", "j0", cpus=4, expect=100)
        self.add_queued("a", "j1", cpus=4, expect=100)
        plan = t.plan_rebalance(self.db, "a", ["b"])
        self.assertEqual(plan["moves"], [])
        self.assertEqual(plan["before"], {"a": 100.0, "b": 0.0})

    def test_rebalance_multi_job_wave_reduction(self):
        self.add_host("a", cores=8)
        self.add_host("b", cores=8)
        # 4x 4-core jobs on 8-core host a = 2 waves (200s); moving 2 to b drops both to 1 wave (100s)
        for i in range(4):
            self.add_queued("a", "j%d" % i, cpus=4, expect=100)
        plan = t.plan_rebalance(self.db, "a", ["b"])
        self.assertEqual(plan["before"], {"a": 200.0, "b": 0.0})
        self.assertEqual(plan["after"], {"a": 100.0, "b": 100.0})
        self.assertEqual(len(plan["moves"]), 2)

    def test_rebalance_respects_running_job_remaining_and_gpu_eligibility(self):
        gpu0 = dict(index=0, mem_total=12000, claimed=0, vram_claimed=0)
        self.add_host("a", cores=4, gpus=[gpu0])
        self.add_host("cpu_b", cores=4)
        self.add_host("gpu_c", cores=4, gpus=[gpu0])
        # running job on a with 100s left, plus 2 queued GPU jobs of 100s each -> a takes 300s
        now = time.time()
        r_id = t.add_job(self.db, dict(name="run", cmd="true", cpus=4, gpus=1, expect=200), host="a")
        rj = dict(t.unpack(self.db.execute("SELECT j FROM jobs WHERE id=?", (r_id,)).fetchone()["j"]),
                  started=now - 100, cores="0,1,2,3", gpu=json.dumps([[0, 1.0, 12000]]))
        self.db.execute("UPDATE jobs SET state='running', sent=1, j=? WHERE id=?", (t.pack(rj), r_id))
        self.add_queued("a", "g1", cpus=2, gpus=1, expect=100)
        self.add_queued("a", "g2", cpus=2, gpus=1, expect=100)
        plan = t.plan_rebalance(self.db, "a", ["cpu_b", "gpu_c"])
        self.assertEqual(len(plan["moves"]), 1)
        self.assertEqual(plan["moves"][0]["to_host"], "gpu_c")  # never cpu_b
        self.assertEqual(plan["after"]["a"], 200.0)
        self.assertEqual(plan["after"]["gpu_c"], 100.0)

    def test_rebalance_score_aware_speedup(self):
        self.add_host("slow", cores=4, cpu_score=10.0)
        self.add_host("fast", cores=4, cpu_score=20.0)
        self.add_queued("slow", "j0", cpus=4, expect=200)
        plan = t.plan_rebalance(self.db, "slow", ["fast"])
        self.assertEqual(plan["before"], {"slow": 200.0, "fast": 0.0})
        self.assertEqual(plan["after"], {"slow": 0.0, "fast": 100.0})
        self.assertEqual(len(plan["moves"]), 1)

    def test_rebalance_executes_moves_and_dry_run(self):
        self.add_host("a", cores=4)
        self.add_host("b", cores=4)
        j0 = self.add_queued("a", "j0", cpus=4, expect=100, state="pending", sent=0)
        j1 = self.add_queued("a", "j1", cpus=4, expect=100, state="pending", sent=0)
        dry = t.rebalance(self.db, "a", ["b"], dry_run=True)
        self.assertEqual(len(dry["moves"]), 1)
        self.assertEqual(dry["moved"], [])
        self.assertEqual(self.db.execute("SELECT host FROM jobs WHERE id=?", (j1,)).fetchone()[0], "a")
        synced = []
        with mock.patch.object(t, "sync_host", lambda h, extra=None: synced.append(h) or {}):
            res = t.rebalance(self.db, "a", ["b"], dry_run=False)
        self.assertEqual(len(res["moved"]), 1)
        self.assertEqual(self.db.execute("SELECT host FROM jobs WHERE id=?", (j1,)).fetchone()[0], "b")
        self.assertEqual(self.db.execute("SELECT host FROM jobs WHERE id=?", (j0,)).fetchone()[0], "a")
        self.assertIn("b", synced)


class TestReallocateDown(LoopbackHost):
    def add_live_host(self, name, cores=4):
        st = dict(now=time.time(), skew=0, cores=cores, free=cores, queued_cpus=0,
                  mem_cap_mb=16384, mem_claimed_mb=0, queued_mem_mb=0, gpu_claimable=[], gpus=[], queued_gpu=[])
        self.db.execute("INSERT OR REPLACE INTO hosts(name,dest,seen,err,down_since,status) VALUES(?,?,?,NULL,NULL,?)",
                        (name, "local:/tmp/" + name, time.time(), json.dumps(st)))

    def test_down_since_set_on_failure_and_cleared_on_recovery(self):
        with mock.patch.object(t, "remote", side_effect=t.Unreached("Connection refused")):
            self.assertIsNone(t.sync_host("h1"))
        row = self.db.execute("SELECT err, down_since FROM hosts WHERE name='h1'").fetchone()
        self.assertIsNotNone(row["err"])
        self.assertIsNotNone(row["down_since"])
        self.assertIn("host_down", self.kinds())
        t.sync_host("h1")
        row = self.db.execute("SELECT err, down_since FROM hosts WHERE name='h1'").fetchone()
        self.assertIsNone(row["err"])
        self.assertIsNone(row["down_since"])
        self.assertIn("host_up", self.kinds())

    def test_reallocate_down_unpins_pending_and_respects_down_after(self):
        self.add_live_host("h2", cores=4)
        self.db.execute("UPDATE hosts SET err='down', down_since=? WHERE name='h1'", (time.time() - 10,))
        jid = t.add_job(self.db, dict(name="p1", cmd="true", cpus=2), host="h1")
        # within grace period -> nothing happens
        acts, touched = t.reallocate_down(self.db, down_after=60)
        self.assertEqual(acts, [])
        self.assertEqual(self.db.execute("SELECT host FROM jobs WHERE id=?", (jid,)).fetchone()[0], "h1")
        # past grace period -> unpinned and dispatched to h2
        acts, touched = t.reallocate_down(self.db, down_after=5)
        self.assertEqual(len(acts), 1)
        self.assertEqual(acts[0]["id"], jid)
        self.assertEqual(acts[0]["to_host"], "h2")
        self.assertEqual(touched, {"h2"})
        self.assertEqual(self.db.execute("SELECT host FROM jobs WHERE id=?", (jid,)).fetchone()[0], "h2")
        self.assertIn("reallocated", self.kinds())

    def test_reallocate_down_queued_replaces_and_repoints_held_children(self):
        self.add_live_host("h2", cores=4)
        jid = t.add_job(self.db, dict(name="q1", cmd="true", cpus=2), host="h1")
        child = t.add_job(self.db, dict(name="child", cmd="true", cpus=1), host="h2", parents=[jid])
        t.sync_host("h1")  # delivers jid to h1 (sent=1, state=queued)
        self.db.execute("UPDATE hosts SET err='down', down_since=? WHERE name='h1'", (time.time() - 120,))
        # default include_queued=False leaves sent=1 queued job untouched
        acts, _ = t.reallocate_down(self.db, down_after=60, include_queued=False)
        self.assertEqual(acts, [])
        # include_queued=True replaces it on h2, marks old id cancel=1, and repoints child's parent
        acts, touched = t.reallocate_down(self.db, down_after=60, include_queued=True)
        self.assertEqual(len(acts), 1)
        new_id = acts[0]["new_id"]
        self.assertNotEqual(new_id, jid)
        self.assertEqual(acts[0]["to_host"], "h2")
        self.assertEqual(self.db.execute("SELECT cancel FROM jobs WHERE id=?", (jid,)).fetchone()[0], 1)
        self.assertEqual(self.db.execute("SELECT host, state FROM jobs WHERE id=?", (new_id,)).fetchone()[:], ("h2", "pending"))
        self.assertEqual(json.loads(self.db.execute("SELECT parents FROM jobs WHERE id=?", (child,)).fetchone()[0]), [new_id])
        self.assertEqual(self.db.execute("SELECT state FROM jobs WHERE id=?", (child,)).fetchone()[0], "held")

    def test_sync_all_auto_reallocate_from_config(self):
        self.add_live_host("h2", cores=4)
        self.cfg({"name": "server", "auto_reallocate": True, "down_after": 0})
        jid = t.add_job(self.db, dict(name="auto1", cmd="true", cpus=2), host="h1")
        h1_dest = self.db.execute("SELECT dest FROM hosts WHERE name='h1'").fetchone()[0]

        def fake_remote(dest, args, input=None, timeout=45, pre=""):
            if dest == h1_dest:
                raise t.Unreached("Connection refused")
            return json.dumps(dict(ok=True, host="h2", epoch="e2", events=[],
                                   status=dict(now=time.time(), cores=4, free=4, queued_cpus=0, mem_cap_mb=16384,
                                               mem_claimed_mb=0, queued_mem_mb=0, gpu_claimable=[], gpus=[], queued_gpu=[])))

        with mock.patch.object(t, "remote", fake_remote), \
             mock.patch.object(t, "par", lambda fn, items: [fn(i) for i in items]):
            t.sync_all()
        self.assertEqual(self.db.execute("SELECT host, sent FROM jobs WHERE id=?", (jid,)).fetchone()[:], ("h2", 1))
        self.assertIn("reallocated", self.kinds())

    def test_auto_reallocate_defaults_enabled_after_600s_with_queued(self):
        self.add_live_host("h2", cores=4)
        self.cfg({"name": "server"})  # no auto_reallocate keys -> defaults: True, down_after=600, reallocate_queued=True
        jid = t.add_job(self.db, dict(name="qdef", cmd="true", cpus=2), host="h1")
        t.sync_host("h1")  # delivered to h1 (state=queued, sent=1)
        h1_dest = self.db.execute("SELECT dest FROM hosts WHERE name='h1'").fetchone()[0]
        # down for 601s -> default auto-reallocate replaces queued job onto h2
        self.db.execute("UPDATE hosts SET err='down', down_since=? WHERE name='h1'", (time.time() - 601,))

        def fake_remote(dest, args, input=None, timeout=45, pre=""):
            if dest == h1_dest:
                raise t.Unreached("Connection refused")
            return json.dumps(dict(ok=True, host="h2", epoch="e2", events=[],
                                   status=dict(now=time.time(), cores=4, free=4, queued_cpus=0, mem_cap_mb=16384,
                                               mem_claimed_mb=0, queued_mem_mb=0, gpu_claimable=[], gpus=[], queued_gpu=[])))

        with mock.patch.object(t, "remote", fake_remote), \
             mock.patch.object(t, "par", lambda fn, items: [fn(i) for i in items]):
            t.sync_all()
        self.assertEqual(self.db.execute("SELECT cancel FROM jobs WHERE id=?", (jid,)).fetchone()[0], 1)
        rep = self.db.execute("SELECT id, host, sent FROM jobs WHERE id!=?", (jid,)).fetchone()
        self.assertIsNotNone(rep)
        self.assertEqual((rep["host"], rep["sent"]), ("h2", 1))
        self.assertIn("reallocated", self.kinds())


if __name__ == "__main__":
    unittest.main()

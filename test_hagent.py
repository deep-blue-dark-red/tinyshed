"""Unit tests for hagent.py. Stdlib unittest; fake backends, no network."""

from __future__ import annotations

import io
import json
import os
import stat
import sys
import tempfile
import unittest
from pathlib import Path

import hagent

FAKE_BACKEND = r'''#!/usr/bin/env python3
import json, os, sys
from pathlib import Path
argv = sys.argv[1:]
log = os.environ.get("FAKE_ARGV_LOG")
if log:
    with open(log, "w") as f:
        json.dump(argv, f)
def emit(obj):
    print(json.dumps(obj), flush=True)
emit({"type": "system", "subtype": "init", "session_id": "backend-1",
      "model": "fake/model", "tools": ["Read"], "capabilities": ["interrupt_receipt_v1"]})
emit({"type": "assistant", "message": {"content": [
    {"type": "text", "text": "working"},
    {"type": "tool_use", "id": "tu1", "name": "Read", "input": {"file": "a.py"}},
]}, "parent_tool_use_id": None})
emit({"type": "user", "message": {"content": [
    {"type": "tool_result", "tool_use_id": "tu1", "content": "ok"},
]}})
if os.environ.get("FAKE_TASK") == "1":
    emit({"type": "system", "subtype": "task_started", "task_id": "task1",
          "description": "Find auth", "session_id": "backend-1"})
if os.environ.get("FAKE_BACKGROUND_USAGE") == "1":
    emit({"type": "system", "subtype": "background_usage",
          "total_cost_usd": 0.12,
          "usage": {"input_tokens": 10, "output_tokens": 3},
          "session_id": "backend-1"})
counter = os.environ.get("FAKE_COUNTER")
text = "final answer"
if counter:
    n = 0
    if os.path.exists(counter):
        n = int(Path(counter).read_text())
    Path(counter).write_text(str(n + 1))
    if n == 0 and os.environ.get("FAKE_INVALID") == "1":
        text = "not json at all"
    else:
        text = json.dumps({"name": "ok", "count": 2})
extra = {}
if os.environ.get("FAKE_NATIVE_STRUCTURED") == "1":
    text = "human text, not json"
    extra["structured_output"] = {"name": "native", "count": 7}
emit({"type": "result", "subtype": "success", "result": text, "is_error": False,
      "stop_reason": "end_turn", "session_id": "backend-1",
      "total_cost_usd": 0.5, "duration_ms": 1234, "num_turns": 2,
      "usage": {"input_tokens": 100, "output_tokens": 20}, **extra})
'''


FAKE_SDK = r'''#!/usr/bin/env python3
import json, os, sys
from pathlib import Path
argv = sys.argv[1:]
log = os.environ.get("FAKE_ARGV_LOG")
if log:
    Path(log).write_text(json.dumps(argv))
def emit(obj):
    print(json.dumps(obj), flush=True)
emit({"type": "system", "subtype": "init", "session_id": "sdk-1",
      "model": "fake/model", "tools": []})
for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    try:
        msg = json.loads(line)
    except json.JSONDecodeError:
        continue
    if msg.get("type") == "control_request":
        emit({"type": "control_response", "response": {
            "request_id": msg.get("request_id"), "response": {"approved": True}}})
        continue
    content = (msg.get("message") or {}).get("content") or [{}]
    text = content[0].get("text", "") if isinstance(content[0], dict) else ""
    emit({"type": "assistant", "message": {"content": [{"type": "text", "text": "echo:" + text}]},
          "parent_tool_use_id": None})
    if os.environ.get("FAKE_SDK_NORESULT") == "1":
        continue
    emit({"type": "result", "subtype": "success", "result": "echo:" + text,
          "is_error": False, "stop_reason": "end_turn", "session_id": "sdk-1",
          "total_cost_usd": 0.01, "usage": {"input_tokens": 1}})
    if os.environ.get("FAKE_SDK_BG_USAGE") == "1":
        emit({"type": "system", "subtype": "background_usage",
              "total_cost_usd": 0.01, "usage": {"input_tokens": 2},
              "session_id": "sdk-1"})
'''


class Base(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.home = self.root / "home"
        self.home.mkdir()
        self.bin = self.root / "fake"
        self.bin.write_text(FAKE_BACKEND)
        self.bin.chmod(self.bin.stat().st_mode | stat.S_IEXEC)
        self.argv_log = self.root / "argv.json"
        self.env = os.environ.copy()
        self.env["HAGENT_HOME"] = str(self.home)
        self.env["HAGENT_CLAUDE_BIN"] = str(self.bin)
        self.env["HAGENT_MAKI_BIN"] = str(self.bin)
        self.env["FAKE_ARGV_LOG"] = str(self.argv_log)
        self.patches = []

    def patch_env(self, key, value):
        old = os.environ.get(key)
        self.env[key] = value
        os.environ[key] = value
        self.patches.append((key, old))
        self.addCleanup(self.restore_patch, key, old)

    def restore_patch(self, key, old):
        if old is None:
            os.environ.pop(key, None)
        else:
            os.environ[key] = old

    def req(self, **kwargs):
        values = dict(
            prompt="do the thing",
            backend="maki",
            home=self.home,
            output="json",
        )
        values.update(kwargs)
        return hagent.Request(**values)

    def fresh_env(self):
        for key in list(self.env):
            if key.startswith("FAKE_") and key != "FAKE_ARGV_LOG":
                del self.env[key]

    def with_env(self):
        saved = {key: os.environ.get(key) for key in self.env}
        os.environ.update(self.env)
        self.addCleanup(self.restore_env, saved)

    def restore_env(self, saved):
        for key, value in saved.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value


class TestArgv(Base):
    def test_claude_strict(self):
        with_env = self.with_env()
        req = self.req(backend="claude", permission="strict", allowed_tools=["Read", "Bash"],
                       isolated=True, background=5, max_turns=3, model="claude-x")
        argv, env = hagent.build_argv(req, "claude", "hi", None)
        self.assertIn("-p", argv)
        self.assertIn("--output-format", argv)
        self.assertEqual(argv[argv.index("--output-format") + 1], "stream-json")
        self.assertIn("--permission-prompts", argv)
        self.assertIn("--bare", argv)
        self.assertEqual(argv[argv.index("--allowedTools") + 1], "Read,Bash")
        self.assertNotIn("--dangerously-skip-permissions", argv)
        self.assertEqual(env["CLAUDE_CODE_PRINT_BG_WAIT_CEILING_MS"], "5000")

    def test_claude_off_and_no_background(self):
        self.with_env()
        req = self.req(backend="claude", permission="off", background=0)
        argv, env = hagent.build_argv(req, "claude", "hi", "sess-9")
        self.assertIn("--dangerously-skip-permissions", argv)
        self.assertNotIn("--permission-prompts", argv)
        self.assertEqual(env["CLAUDE_CODE_DISABLE_BACKGROUND_TASKS"], "1")
        self.assertEqual(argv[argv.index("--resume") + 1], "sess-9")

    def test_maki_strict_drops_user_config(self):
        self.with_env()
        req = self.req(backend="maki", permission="strict", background=7, session="abc")
        argv, env = hagent.build_argv(req, "maki", "hi", None)
        self.assertIn("--no-plugins", argv)
        self.assertIn("--background-timeout", argv)
        self.assertEqual(argv[argv.index("--background-timeout") + 1], "7")
        self.assertEqual(argv[argv.index("--session-id") + 1], hagent.maki_session_id("abc"))

    def test_maki_off_and_resume(self):
        self.with_env()
        req = self.req(backend="maki", permission="off", keep_config=True)
        argv, _ = hagent.build_argv(req, "maki", "hi", "backend-1")
        self.assertIn("--yolo", argv)
        self.assertNotIn("--no-plugins", argv)
        self.assertEqual(argv[-2:], ["-r", "backend-1"])

    def test_maki_session_id_is_base58_16bytes(self):
        sid = hagent.maki_session_id("smoke-maki")
        self.assertEqual(len(hagent.b58decode(sid)), 16)
        self.assertEqual(sid, hagent.maki_session_id("smoke-maki"))
        self.assertEqual(hagent.maki_session_id(sid), sid)

    def test_schema_flags_differ(self):
        self.with_env()
        schema = {"type": "object", "required": ["x"]}
        req = self.req(schema=schema)
        claude, _ = hagent.build_argv(req, "claude", "hi", None)
        maki, _ = hagent.build_argv(req, "maki", "hi", None)
        self.assertIn("--json-schema", claude)
        self.assertIn("--append-system-prompt", maki)
        self.assertNotIn("--json-schema", maki)


class TestNormalize(unittest.TestCase):
    def ev(self, line, backend="maki"):
        return hagent.events_for(json.dumps(line), backend, "run1", "s1")

    def test_start_text_tool_and_result(self):
        events = self.ev({"type": "system", "subtype": "init", "session_id": "b1", "model": "m"})
        self.assertEqual(events[0]["event"], "start")
        self.assertEqual(events[0]["session_id"], "b1")
        events = self.ev({"type": "assistant", "message": {"content": [
            {"type": "text", "text": "hello"},
            {"type": "tool_use", "id": "t1", "name": "Read", "input": {}},
        ]}, "parent_tool_use_id": "p1"})
        self.assertEqual([e["event"] for e in events], ["text", "tool"])
        self.assertEqual(events[0]["text"], "hello")
        self.assertEqual(events[1]["parent_tool_use_id"], "p1")
        events = self.ev({"type": "user", "message": {"content": [
            {"type": "tool_result", "tool_use_id": "t1", "content": "x", "is_error": True},
        ]}})
        self.assertEqual(events[0]["event"], "tool_result")
        self.assertTrue(events[0]["is_error"])

    def test_subagent_notice_and_usage(self):
        out = self.ev({"type": "system", "subtype": "task_started", "task_id": "t", "description": "d"})
        self.assertEqual(out[0]["event"], "subagent")
        out = self.ev({"type": "system", "subtype": "notice", "text": "hi"})
        self.assertEqual(out[0]["event"], "notice")
        out = self.ev({"type": "system", "subtype": "background_usage", "total_cost_usd": 0.12, "usage": {"input_tokens": 5}})
        self.assertEqual(out[0]["event"], "usage_extra")
        self.assertEqual(out[0]["cost_usd"], 0.12)

    def test_rate_limit(self):
        out = self.ev({"type": "rate_limit_event", "rate_limit_info": {"status": "allowed"}}, "claude")
        self.assertEqual(out[0]["event"], "rate_limit")
        self.assertEqual(out[0]["info"]["status"], "allowed")

    def test_result_and_raw(self):
        out = self.ev({"type": "result", "result": "ok", "total_cost_usd": 0.5, "usage": {"input_tokens": 1}})
        self.assertEqual(out[0]["event"], "result")
        self.assertEqual(out[0]["cost_usd"], 0.5)
        out = hagent.events_for("not json", "maki", "r", "s")
        self.assertEqual(out[0]["event"], "raw")


class TestSchema(unittest.TestCase):
    def test_validate(self):
        schema = {
            "type": "object",
            "required": ["name", "n"],
            "additionalProperties": False,
            "properties": {
                "name": {"type": "string", "minLength": 2},
                "n": {"type": "integer", "minimum": 1},
                "mode": {"enum": ["a", "b"]},
            },
        }
        self.assertEqual(hagent.validate_json({"name": "ab", "n": 2}, schema), [])
        errors = hagent.validate_json({"name": "x", "n": 0, "extra": 1, "mode": "z"}, schema)
        self.assertTrue(any("required" in e for e in errors) or any("minimum" in e for e in errors))
        self.assertTrue(any("additional" in e for e in errors))
        self.assertTrue(any("enum" in e for e in errors))
        self.assertTrue(any("shorter" in e for e in errors))

    def test_unresolved_ref_is_an_error(self):
        schema = {"type": "object", "properties": {"x": {"$ref": "#/$defs/Missing"}}}
        self.assertTrue(hagent.validate_json({"x": 1}, schema))

    def test_ref_and_items(self):
        schema = {
            "type": "array",
            "items": {"$ref": "#/$defs/Item"},
            "$defs": {"Item": {"type": "object", "required": ["id"], "properties": {"id": {"type": "integer"}}}},
        }
        self.assertEqual(hagent.validate_json([{"id": 1}], schema), [])
        self.assertTrue(hagent.validate_json([{"id": "x"}], schema))

    def test_parse_fenced(self):
        value, errors = hagent.parse_structured('```json\n{"name":"ok","n":2}\n```', {"type": "object", "required": ["name"]})
        self.assertEqual(value, {"name": "ok", "n": 2})
        self.assertEqual(errors, [])
        _, errors = hagent.parse_structured("not json", {"type": "object"})
        self.assertTrue(errors)


class TestEndToEnd(Base):
    def test_fake_backend_events_and_cost_merge(self):
        self.with_env()
        self.patch_env("FAKE_BACKGROUND_USAGE", "1")
        self.patch_env("FAKE_TASK", "1")
        summary = hagent.run(self.req(session="s-e2e", background=3))
        self.assertEqual(summary["backend"], "maki")
        self.assertEqual(summary["result"], "final answer")
        self.assertEqual(summary["cost_usd"], 0.62)
        self.assertEqual(summary["usage"]["input_tokens"], 110)
        kinds = [e["event"] for e in summary["events"]]
        self.assertIn("start", kinds)
        self.assertIn("tool", kinds)
        self.assertIn("tool_result", kinds)
        self.assertIn("subagent", kinds)
        self.assertIn("usage_extra", kinds)
        self.assertEqual(kinds[-1], "result")
        records = hagent.SessionStore(self.home).all()
        self.assertEqual(records[-1]["session"], "s-e2e")
        self.assertEqual(records[-1]["cost_usd"], 0.62)
        args = json.loads(self.argv_log.read_text())
        self.assertIn("--background-timeout", args)

    def test_schema_retry_on_maki(self):
        self.with_env()
        counter = self.root / "counter.txt"
        self.patch_env("FAKE_INVALID", "1")
        self.patch_env("FAKE_COUNTER", str(counter))
        schema = {"type": "object", "required": ["name", "count"]}
        summary = hagent.run(self.req(session="s-schema", schema=schema, schema_retries=1))
        self.assertEqual(counter.read_text(), "2")
        self.assertFalse(summary["is_error"])
        self.assertEqual(summary["structured_output"], {"name": "ok", "count": 2})
        retries = [e for e in summary["events"] if e["event"] == "schema_retry"]
        self.assertEqual(len(retries), 1)
        args = json.loads(self.argv_log.read_text())
        self.assertIn("-r", args)
        self.assertIn("--append-system-prompt", args)

    def test_schema_result_emitted_after_validation(self):
        self.with_env()
        self.patch_env("FAKE_INVALID", "1")
        self.patch_env("FAKE_COUNTER", str(self.root / "counter-evt.txt"))
        schema = {"type": "object", "required": ["name", "count"]}
        buf = io.StringIO()
        old_stdout = sys.stdout
        sys.stdout = buf
        try:
            hagent.run(self.req(session="s-evt", schema=schema, schema_retries=1, output="events"))
        finally:
            sys.stdout = old_stdout
        events = [json.loads(line) for line in buf.getvalue().splitlines() if line.strip()]
        results = [e for e in events if e["event"] == "result"]
        self.assertEqual(len(results), 1)
        self.assertEqual(results[0]["structured_output"], {"name": "ok", "count": 2})
        self.assertEqual(results[0]["schema_errors"], [])

    def test_resume_backend(self):
        auto = self.req(backend="auto")
        self.assertEqual(hagent.resume_backend(auto, "claude", {"backend": "maki"}), "maki")
        explicit = self.req(backend="claude")
        with self.assertRaises(hagent.HagentError):
            hagent.resume_backend(explicit, "claude", {"backend": "maki"})

    def test_native_structured_output_used(self):
        self.with_env()
        self.patch_env("FAKE_NATIVE_STRUCTURED", "1")
        schema = {"type": "object", "required": ["name", "count"]}
        summary = hagent.run(self.req(session="s-native", schema=schema))
        self.assertEqual(summary["structured_output"], {"name": "native", "count": 7})
        self.assertFalse(summary["is_error"])
        self.assertEqual(summary["schema_errors"], [])

    def test_schema_failure_sets_error(self):
        self.with_env()
        counter = self.root / "counter2.txt"
        self.patch_env("FAKE_INVALID", "1")
        self.patch_env("FAKE_COUNTER", str(counter))
        summary = hagent.run(self.req(session="s-fail", schema={"type": "object", "required": ["name"]}, schema_retries=0))
        self.assertTrue(summary["is_error"])
        self.assertTrue(summary["schema_errors"])

    def test_lock_rejects_second_holder(self):
        home = self.home / "locks2"
        first = hagent.SessionLock(home, "same")
        first.__enter__()
        self.addCleanup(first.__exit__, None, None, None)
        second = hagent.SessionLock(home, "same")
        self.addCleanup(second.handle.close)
        with self.assertRaises(hagent.HagentError):
            second.__enter__()

    def test_dry_run_prints_argv_without_spawning(self):
        self.with_env()
        summary = hagent.run(self.req(session="s-dry", dry_run=True))
        self.assertTrue(summary["dry_run"])
        self.assertFalse(self.argv_log.exists())
        self.assertEqual(hagent.SessionStore(self.home).all(), [])


class TestSDK(Base):
    def test_translate_inbound(self):
        native = '{"type":"user","message":{"content":"hi"}}'
        out = json.loads(hagent.translate_inbound(native))
        self.assertEqual(out["message"]["role"], "user")
        self.assertEqual(out["message"]["content"], [{"type": "text", "text": "hi"}])
        self.assertIsNone(hagent.translate_inbound("   \n"))
        out = json.loads(hagent.translate_inbound("plain text"))
        self.assertEqual(out["type"], "user")
        self.assertEqual(out["message"]["content"][0]["text"], "plain text")
        out = json.loads(hagent.translate_inbound('{"type":"prompt","text":"x"}'))
        self.assertEqual(out["message"]["content"][0]["text"], "x")
        ctrl = '{"type":"control_request","request_id":"1"}'
        self.assertEqual(hagent.translate_inbound(ctrl).strip(), ctrl)
        self.assertEqual(hagent.translate_inbound('  ' + ctrl + '  \n'), ctrl + '\n')

    def test_sdk_argv(self):
        self.with_env()
        req = self.req(backend="maki", sdk=True, permission_mode="acceptEdits")
        argv, env = hagent.build_argv(req, "maki", "", None)
        self.assertIn("--input-format", argv)
        self.assertEqual(argv[argv.index("--input-format") + 1], "stream-json")
        self.assertNotIn("do the thing", argv)
        self.assertEqual(argv[argv.index("--permission-mode") + 1], "acceptEdits")
        claude, _ = hagent.build_argv(req, "claude", "", None)
        self.assertIn("--permission-mode", claude)
        self.assertNotIn("--permission-prompts", claude)

    def test_sdk_roundtrip(self):
        self.with_env()
        self.bin.write_text(FAKE_SDK)
        old_stdin = sys.stdin
        sys.stdin = io.StringIO('{"type":"prompt","text":"two"}\nthree\n')
        self.addCleanup(setattr, sys, "stdin", old_stdin)
        summary = hagent.run_sdk(self.req(backend="maki", sdk=True, session="sdkSess", prompt="one"))
        texts = [e["text"] for e in summary["events"] if e["event"] == "text"]
        self.assertEqual(texts, ["echo:one", "echo:two", "echo:three"])
        results = [e for e in summary["events"] if e["event"] == "result"]
        self.assertEqual(len(results), 3)
        self.assertEqual(summary["cost_usd"], 0.03)
        self.assertEqual(summary["backend_session"], "sdk-1")
        kinds = [e["event"] for e in summary["events"]]
        self.assertEqual(kinds[-1], "usage")
        args = json.loads(self.argv_log.read_text())
        self.assertIn("--input-format", args)
        self.assertIn("--permission-mode", args)

    def test_sdk_control_message_normalized(self):
        self.with_env()
        self.bin.write_text(FAKE_SDK)
        old_stdin = sys.stdin
        sys.stdin = io.StringIO('{"type":"control_request","request_id":"r1"}\n')
        self.addCleanup(setattr, sys, "stdin", old_stdin)
        summary = hagent.run_sdk(self.req(backend="claude", sdk=True, session="sdkCtl"))
        controls = [e for e in summary["events"] if e["event"] == "control_response"]
        self.assertEqual(len(controls), 1)
        self.assertEqual(controls[0]["message"]["response"]["request_id"], "r1")

    def test_sdk_sums_cost_across_turns(self):
        self.with_env()
        self.bin.write_text(FAKE_SDK)
        old_stdin = sys.stdin
        sys.stdin = io.StringIO('second\n')
        self.addCleanup(setattr, sys, "stdin", old_stdin)
        summary = hagent.run_sdk(self.req(backend="maki", sdk=True, session="sdkMulti", prompt="first"))
        results = [e for e in summary["events"] if e["event"] == "result"]
        self.assertEqual(len(results), 2)
        self.assertEqual(summary["cost_usd"], 0.02)
        self.assertEqual(summary["usage"]["input_tokens"], 2)

    def test_sdk_background_usage_corrects_result(self):
        self.with_env()
        self.bin.write_text(FAKE_SDK)
        self.patch_env("FAKE_SDK_BG_USAGE", "1")
        old_stdin = sys.stdin
        sys.stdin = io.StringIO('hello\n')
        self.addCleanup(setattr, sys, "stdin", old_stdin)
        summary = hagent.run_sdk(self.req(backend="maki", sdk=True, session="sdkBg", prompt=""))
        corrected = [e for e in summary["events"] if e.get("corrected")]
        self.assertEqual(len(corrected), 1)
        self.assertEqual(corrected[0]["cost_usd"], 0.02)
        self.assertEqual(summary["cost_usd"], 0.02)

    def test_sdk_missing_result_is_error(self):
        self.with_env()
        self.bin.write_text(FAKE_SDK)
        self.patch_env("FAKE_SDK_NORESULT", "1")
        old_stdin = sys.stdin
        sys.stdin = io.StringIO('hello\n')
        self.addCleanup(setattr, sys, "stdin", old_stdin)
        summary = hagent.run_sdk(self.req(backend="maki", sdk=True, session="sdkFail"))
        self.assertTrue(summary["is_error"])
        self.assertIn("exit_code", summary)

    def test_sdk_dry_run(self):
        self.with_env()
        summary = hagent.run_sdk(self.req(backend="maki", sdk=True, session="sdkDry", dry_run=True))
        self.assertTrue(summary["dry_run"])
        self.assertFalse(self.argv_log.exists())


class TestBugFixes(Base):
    def test_schema_events_no_duplicate_usage_and_accumulates_cost(self):
        self.with_env()
        self.patch_env("FAKE_INVALID", "1")
        self.patch_env("FAKE_COUNTER", str(self.root / "counter-cost.txt"))
        schema = {"type": "object", "required": ["name", "count"]}
        buf = io.StringIO()
        old_stdout = sys.stdout
        sys.stdout = buf
        try:
            summary = hagent.run(self.req(session="s-cost", schema=schema, schema_retries=1, output="events"))
        finally:
            sys.stdout = old_stdout
        events = [json.loads(line) for line in buf.getvalue().splitlines() if line.strip()]
        usages = [e for e in events if e["event"] == "usage"]
        self.assertEqual(len(usages), 1)
        self.assertEqual(usages[0]["cost_usd"], 1.0)
        self.assertEqual(summary["cost_usd"], 1.0)
        self.assertEqual(summary["usage"]["input_tokens"], 200)

    def test_schema_zero_retries_emits_no_retry_event(self):
        self.with_env()
        self.patch_env("FAKE_INVALID", "1")
        self.patch_env("FAKE_COUNTER", str(self.root / "counter-zero.txt"))
        summary = hagent.run(self.req(session="s-zero", schema={"type": "object", "required": ["name"]}, schema_retries=0))
        self.assertEqual([e for e in summary["events"] if e["event"] == "schema_retry"], [])

    def test_validate_json_edge_cases(self):
        self.assertTrue(hagent.validate_json(True, {"enum": [1]}))
        self.assertTrue(hagent.validate_json(0, {"const": False}))
        defs_schema = {"definitions": {"N": {"type": "integer"}}, "$ref": "#/definitions/N"}
        self.assertEqual(hagent.validate_json(5, defs_schema), [])
        self.assertTrue(hagent.validate_json("x", defs_schema))
        ap_schema = {"type": "object", "properties": {"a": {"type": "string"}}, "additionalProperties": {"type": "integer"}}
        self.assertEqual(hagent.validate_json({"a": "ok", "b": 2}, ap_schema), [])
        self.assertTrue(hagent.validate_json({"a": "ok", "b": "bad"}, ap_schema))
        cyc = {"$defs": {"A": {"$ref": "#/$defs/A"}}, "$ref": "#/$defs/A"}
        self.assertTrue(any("cyclic" in e for e in hagent.validate_json({}, cyc)))

    def test_dash_prompt_uses_separator_and_sdk_strict_no_plugins(self):
        self.with_env()
        argv, _ = hagent.build_argv(self.req(backend="claude"), "claude", "- bullet", None)
        self.assertEqual(argv[-2:], ["--", "- bullet"])
        argv, _ = hagent.build_argv(self.req(backend="maki", sdk=True, permission="strict"), "maki", "", None, session="s1")
        self.assertIn("--no-plugins", argv)
        self.assertEqual(argv[argv.index("--session-id") + 1], hagent.maki_session_id("s1"))

    def test_sdk_multiturn_background_usage_not_double_counted(self):
        self.with_env()
        self.bin.write_text(FAKE_SDK)
        self.patch_env("FAKE_SDK_BG_USAGE", "1")
        old_stdin = sys.stdin
        sys.stdin = io.StringIO('{"message":{"content":"two"},"type":"user"}\n')
        self.addCleanup(setattr, sys, "stdin", old_stdin)
        summary = hagent.run_sdk(self.req(backend="maki", sdk=True, session="sdkBg2", prompt="one"))
        corrected = [e for e in summary["events"] if e.get("corrected")]
        self.assertEqual([c["cost_usd"] for c in corrected], [0.02, 0.02])
        self.assertEqual(summary["cost_usd"], 0.04)

    def test_lock_closes_handle_on_contention(self):
        home = self.home / "locks_clean"
        first = hagent.SessionLock(home, "my-sess")
        first.__enter__()
        self.addCleanup(first.__exit__, None, None, None)
        second = hagent.SessionLock(home, "my-sess")
        with self.assertRaises(hagent.SessionLockedError) as ctx:
            second.__enter__()
        self.assertTrue(second.handle.closed)
        self.assertIn("my-sess", str(ctx.exception))


if __name__ == "__main__":
    unittest.main()

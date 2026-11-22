#!/usr/bin/env python3
"""hagent - one headless interface over claude -p and maki -p.

Both backends are driven through their Claude-Code-compatible stream-json
output. The adapter normalizes their events, adds schema-constrained output to
maki, advisory session locking to claude, one permission/background policy for
both, and merges maki's trailing background spend into the final cost.

Stdlib only, Python 3.12+. Set HAGENT_HOME to move the session registry/locks.
"""

from __future__ import annotations

import argparse
import fcntl
import json
import os
import re
import shutil
import subprocess
import sys
import threading
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

VERSION = "0.2.0"
SDK_IDLE_GRACE = 3.0  # seconds of quiet after stdin EOF before stopping maki
TASK_SUBTYPES = {"task_started", "task_progress", "task_notification"}

SCHEMA_PROMPT = """Respond with ONLY a single JSON object that conforms to the
JSON Schema below. No prose, no markdown, no code fences. This is a hard
requirement of the calling program.

JSON Schema:
{schema}
"""

CORRECT_PROMPT = """Your previous response was not valid for the required schema.
Fix it and respond with ONLY a corrected JSON object.

Validation errors:
{errors}

Previous response (truncated to 4000 characters):
{previous}

JSON Schema:
{schema}
"""

BASE58 = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"


def b58encode(data: bytes) -> str:
    number = int.from_bytes(data, "big")
    encoded = ""
    while number:
        number, digit = divmod(number, 58)
        encoded = BASE58[digit] + encoded
    zeros = len(data) - len(data.lstrip(b"\x00"))
    return "1" * zeros + (encoded or "")


def b58decode(text: str) -> bytes:
    number = 0
    for char in text:
        number = number * 58 + BASE58.index(char)
    zeros = len(text) - len(text.lstrip("1"))
    return b"\x00" * zeros + number.to_bytes((number.bit_length() + 7) // 8, "big")


def maki_session_id(session: str) -> str:
    """maki session ids are base58 encodings of exactly 16 bytes."""
    try:
        if len(b58decode(session)) == 16:
            return session
    except (ValueError, IndexError):
        pass
    import hashlib

    return b58encode(hashlib.sha256(session.encode()).digest()[:16])


TYPE_MAP: dict[str, type | tuple[type, ...]] = {
    "object": dict,
    "array": list,
    "string": str,
    "number": (int, float),
    "integer": int,
    "boolean": bool,
    "null": type(None),
}


class HagentError(Exception):
    """Configuration or usage error (exit 4)."""


class SessionLockedError(HagentError):
    """Session is already open in another hagent run (exit 3)."""


class BackendError(HagentError):
    """Backend failed or exited without a result (exit 1)."""


@dataclass
class Request:
    prompt: str
    backend: str = "auto"
    model: str | None = None
    session: str | None = None
    resume: str | None = None
    continue_last: bool = False
    permission: str = "strict"
    allowed_tools: list[str] = field(default_factory=list)
    isolated: bool = False
    keep_config: bool = False
    background: int = 0
    max_turns: int | None = None
    images: list[str] = field(default_factory=list)
    schema: dict[str, Any] | None = None
    schema_retries: int = 0
    include_partial: bool = False
    sdk: bool = False
    permission_mode: str | None = None
    cwd: str | None = None
    output: str = "events"
    dry_run: bool = False
    home: Path = field(default_factory=lambda: Path(os.environ.get("HAGENT_HOME", "~/.hagent")).expanduser())


def home_of(req: Request) -> Path:
    req.home.mkdir(parents=True, exist_ok=True)
    return req.home


def which_backend(name: str) -> str:
    env_key = f"HAGENT_{name.upper()}_BIN"
    binary = os.environ.get(env_key) or shutil.which(name)
    if not binary:
        raise HagentError(
            f"{name} not found; install it or set {env_key} to its path"
        )
    return binary


def resolve_backend(name: str) -> str:
    if name in ("claude", "maki"):
        which_backend(name)
        return name
    if name != "auto":
        raise HagentError(f"unknown backend {name!r} (use claude, maki or auto)")
    found = [b for b in ("claude", "maki") if os.environ.get(f"HAGENT_{b.upper()}_BIN") or shutil.which(b)]
    if not found:
        raise HagentError("neither claude nor maki found on PATH")
    return "claude" if "claude" in found else "maki"


def resume_backend(req: Request, backend: str, record: dict[str, Any]) -> str:
    """A session belongs to one backend; switching it silently loses turns."""
    recorded = record.get("backend")
    if recorded and recorded != backend:
        if req.backend == "auto":
            return recorded
        raise HagentError(
            f"session belongs to {recorded}, not {backend}; use --backend auto or {recorded}"
        )
    return backend


def build_argv(
    req: Request,
    backend: str,
    prompt: str,
    resume_id: str | None,
    session: str | None = None,
) -> tuple[list[str], dict[str, str]]:
    """Translate one unified request into backend argv + environment delta.

    Pure apart from executable resolution, so it can be unit-tested and shown
    verbatim by --dry-run.
    """
    env: dict[str, str] = {}
    dash_prompt = not req.sdk and prompt.startswith("-")
    if backend == "claude":
        argv = [which_backend("claude"), "-p"]
        if not req.sdk and not dash_prompt:
            argv.append(prompt)
        argv += ["--output-format", "stream-json", "--verbose"]
        if req.sdk:
            argv += ["--input-format", "stream-json"]
        if req.include_partial:
            argv.append("--include-partial-messages")
        if req.model:
            argv += ["--model", req.model]
        if req.allowed_tools:
            argv += ["--allowedTools", ",".join(req.allowed_tools)]
        if req.sdk:
            mode = req.permission_mode or ("bypassPermissions" if req.permission == "off" else "default")
            argv += ["--permission-mode", mode]
        elif req.permission == "off":
            argv.append("--dangerously-skip-permissions")
        else:
            # Requires Claude Code v2.1.259+. Unattended runs must not park.
            argv += ["--permission-prompts", "none"]
        if req.isolated:
            argv.append("--bare")
            if not os.environ.get("ANTHROPIC_API_KEY"):
                print(
                    "hagent: claude --bare ignores subscription/keychain auth; "
                    "set ANTHROPIC_API_KEY or drop --isolated",
                    file=sys.stderr,
                )
        if req.max_turns is not None:
            argv += ["--max-turns", str(req.max_turns)]
        if req.schema is not None:
            argv += [
                "--json-schema",
                json.dumps(req.schema, separators=(",", ":")),
            ]
        if resume_id:
            argv += ["--resume", resume_id]
        if req.background == 0:
            env["CLAUDE_CODE_DISABLE_BACKGROUND_TASKS"] = "1"
        else:
            env["CLAUDE_CODE_PRINT_BG_WAIT_CEILING_MS"] = str(req.background * 1000)
        if req.images:
            print(
                "hagent: --image is not mapped to claude; use a multimodal model prompt",
                file=sys.stderr,
            )
        if dash_prompt:
            argv += ["--", prompt]
    else:
        argv = [which_backend("maki"), "-p"]
        if not req.sdk and not dash_prompt:
            argv.append(prompt)
        argv += ["--output-format", "stream-json", "--verbose"]
        if req.sdk:
            argv += ["--input-format", "stream-json"]
        if req.model:
            argv += ["--model", req.model]
        if req.allowed_tools:
            argv += ["--allowed-tools", ",".join(req.allowed_tools)]
        if req.sdk:
            mode = req.permission_mode or ("bypassPermissions" if req.permission == "off" else "default")
            argv += ["--permission-mode", mode]
            if req.isolated or (mode != "bypassPermissions" and not req.keep_config):
                argv.append("--no-plugins")
        elif req.permission == "off":
            argv.append("--yolo")
            if req.isolated:
                argv.append("--no-plugins")
        elif req.isolated or not req.keep_config:
            # Plain print is already unattended; drop user init.lua so a local
            # always_yolo cannot silently defeat the strict policy.
            argv.append("--no-plugins")
        if req.isolated:
            argv.append("--no-commands")
        if req.max_turns is not None:
            argv += ["--max-turns", str(req.max_turns)]
        if req.background > 0:
            argv += ["--background-timeout", str(req.background)]
        if req.schema is not None:
            argv += [
                "--append-system-prompt",
                SCHEMA_PROMPT.format(schema=json.dumps(req.schema, separators=(",", ":"))),
            ]
        if resume_id:
            argv += ["-r", resume_id]
        else:
            argv += ["--session-id", maki_session_id(session or req.session or uuid.uuid4().hex)]
        for image in req.images:
            argv += ["--image", image]
        if dash_prompt:
            argv += ["--", prompt]
    return argv, env


def events_for(line: str, backend: str, run_id: str, session: str) -> list[dict[str, Any]]:
    """Normalize one backend NDJSON line into zero or more unified events."""
    base = {"v": 1, "run_id": run_id, "session": session, "backend": backend}
    try:
        msg = json.loads(line)
    except json.JSONDecodeError:
        return [{**base, "event": "raw", "raw": line.rstrip("\n")}]
    if not isinstance(msg, dict):
        return [{**base, "event": "raw", "raw": msg}]

    kind, subtype = msg.get("type"), msg.get("subtype")
    out: list[dict[str, Any]] = []

    if kind == "system" and subtype == "init":
        out.append(
            {
                **base,
                "event": "start",
                "session_id": msg.get("session_id"),
                "model": msg.get("model"),
                "tools": msg.get("tools", []),
                "capabilities": msg.get("capabilities", []),
            }
        )
    elif kind == "system" and subtype in TASK_SUBTYPES:
        out.append(
            {
                **base,
                "event": "subagent",
                "subtype": subtype,
                "task_id": msg.get("task_id"),
                "description": msg.get("description"),
                "status": msg.get("status"),
                "summary": msg.get("summary"),
                "usage": msg.get("usage", {}),
            }
        )
    elif kind == "system" and subtype == "background_usage":
        out.append(
            {
                **base,
                "event": "usage_extra",
                "cost_usd": float(msg.get("total_cost_usd") or 0),
                "usage": msg.get("usage") or {},
            }
        )
    elif kind in ("control_request", "control_response", "control_cancel_request"):
        out.append({**base, "event": kind, "message": msg})
    elif kind == "stream_event":
        out.append({**base, "event": "stream_event", "event_data": msg.get("event") or {}})
    elif kind == "rate_limit_event":
        out.append({**base, "event": "rate_limit", "info": msg.get("rate_limit_info") or {}})
    elif kind == "system":
        out.append(
            {
                **base,
                "event": "notice",
                "subtype": subtype,
                "text": msg.get("text") or msg.get("message"),
            }
        )
    elif kind in ("assistant", "user"):
        msg_obj = msg.get("message")
        content = msg_obj.get("content") if isinstance(msg_obj, dict) else []
        if isinstance(content, str):
            content = [{"type": "text", "text": content}]
        elif not isinstance(content, list):
            content = []
        parent = msg.get("parent_tool_use_id")
        for block in content:
            if not isinstance(block, dict):
                continue
            btype = block.get("type")
            if btype == "text":
                out.append({**base, "event": "text", "text": block.get("text", ""), "parent_tool_use_id": parent})
            elif btype == "thinking":
                out.append({**base, "event": "thinking", "text": block.get("thinking", ""), "parent_tool_use_id": parent})
            elif btype == "tool_use":
                out.append({**base, "event": "tool", "id": block.get("id"), "name": block.get("name"), "input": block.get("input"), "parent_tool_use_id": parent})
            elif btype == "tool_result":
                out.append({**base, "event": "tool_result", "id": block.get("tool_use_id"), "content": block.get("content"), "is_error": bool(block.get("is_error")), "parent_tool_use_id": parent})
            elif btype == "image":
                out.append({**base, "event": "image"})
    elif kind == "result":
        out.append(
            {
                **base,
                "event": "result",
                "text": msg.get("result", ""),
                "is_error": bool(msg.get("is_error")),
                "stop_reason": msg.get("stop_reason"),
                "subtype": subtype,
                "session_id": msg.get("session_id"),
                "cost_usd": float(msg.get("total_cost_usd") or 0),
                "duration_ms": msg.get("duration_ms"),
                "num_turns": msg.get("num_turns"),
                "usage": msg.get("usage") or {},
                "structured_output": msg.get("structured_output"),
            }
        )
    else:
        out.append({**base, "event": "raw", "raw": msg})
    return out


def _type_ok(value: Any, expected: str) -> bool:
    typ = TYPE_MAP.get(expected)
    if typ is None:
        return True
    if expected in ("number", "integer") and isinstance(value, bool):
        return False
    return isinstance(value, typ)


def _json_eq(a: Any, b: Any) -> bool:
    """JSON equality where booleans never equal integers (unlike Python's True == 1)."""
    if isinstance(a, bool) or isinstance(b, bool):
        return type(a) is type(b) and a == b
    if isinstance(a, list) and isinstance(b, list):
        return len(a) == len(b) and all(_json_eq(x, y) for x, y in zip(a, b))
    if isinstance(a, dict) and isinstance(b, dict):
        return a.keys() == b.keys() and all(_json_eq(a[k], b[k]) for k in a)
    return a == b


def validate_json(
    value: Any,
    schema: dict[str, Any],
    path: str = "$",
    root: dict[str, Any] | None = None,
    _seen: frozenset[str] = frozenset(),
) -> list[str]:
    """Validate the common JSON Schema subset used for structured output.

    Supports type, enum, const, properties, required, additionalProperties,
    items, min/max items, min/max length, pattern, numeric bounds and local
    $ref into $defs/definitions. Unknown keywords are ignored, like most validators.
    """
    errors: list[str] = []
    if not isinstance(schema, dict):
        return errors
    root = root or schema
    ref = schema.get("$ref")
    if isinstance(ref, str):
        if ref in _seen:
            return [f"{path}: cyclic $ref {ref}"]
        if ref.startswith("#/$defs/") or ref.startswith("#/definitions/"):
            defs = root.get("$defs") if ref.startswith("#/$defs/") else root.get("definitions")
            if not isinstance(defs, dict):
                defs = root.get("$defs") or root.get("definitions") or {}
            target = defs.get(ref.rsplit("/", 1)[-1]) if isinstance(defs, dict) else None
            if isinstance(target, dict):
                return validate_json(value, target, path, root, _seen | {ref})
        return [f"{path}: unresolved $ref {ref}"]

    expected = schema.get("type")
    if isinstance(expected, str) and not _type_ok(value, expected):
        return [f"{path}: expected {expected}, got {type(value).__name__}"]
    if isinstance(expected, list) and not any(_type_ok(value, t) for t in expected):
        return [f"{path}: expected one of {expected}, got {type(value).__name__}"]
    if "enum" in schema and not any(_json_eq(value, item) for item in schema["enum"]):
        errors.append(f"{path}: not in enum")
    if "const" in schema and not _json_eq(value, schema["const"]):
        errors.append(f"{path}: not the required constant")

    if isinstance(value, dict):
        props = schema.get("properties") or {}
        for key in schema.get("required") or []:
            if key not in value:
                errors.append(f"{path}.{key}: required")
        ap = schema.get("additionalProperties")
        if ap is False:
            for key in value:
                if key not in props:
                    errors.append(f"{path}.{key}: additional property not allowed")
        elif isinstance(ap, dict):
            for key in value:
                if key not in props:
                    errors += validate_json(value[key], ap, f"{path}.{key}", root)
        for key, subschema in props.items():
            if key in value and isinstance(subschema, dict):
                errors += validate_json(value[key], subschema, f"{path}.{key}", root)
    if isinstance(value, list):
        item = schema.get("items")
        if isinstance(item, dict):
            for i, element in enumerate(value):
                errors += validate_json(element, item, f"{path}[{i}]", root)
        if "minItems" in schema and len(value) < schema["minItems"]:
            errors.append(f"{path}: fewer than {schema['minItems']} items")
        if "maxItems" in schema and len(value) > schema["maxItems"]:
            errors.append(f"{path}: more than {schema['maxItems']} items")
    if isinstance(value, str):
        if "minLength" in schema and len(value) < schema["minLength"]:
            errors.append(f"{path}: shorter than {schema['minLength']}")
        if "maxLength" in schema and len(value) > schema["maxLength"]:
            errors.append(f"{path}: longer than {schema['maxLength']}")
        if "pattern" in schema:
            try:
                if not re.search(schema["pattern"], value):
                    errors.append(f"{path}: does not match pattern")
            except re.error as exc:
                errors.append(f"{path}: invalid pattern ({exc})")
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        if "minimum" in schema and value < schema["minimum"]:
            errors.append(f"{path}: below minimum")
        if "maximum" in schema and value > schema["maximum"]:
            errors.append(f"{path}: above maximum")
    for alt_key in ("anyOf", "oneOf"):
        branches = schema.get(alt_key)
        if isinstance(branches, list):
            passes = [not validate_json(value, b, path, root, _seen) for b in branches if isinstance(b, dict)]
            ok = any(passes) if alt_key == "anyOf" else sum(passes) == 1
            if not ok:
                errors.append(f"{path}: no valid {alt_key} branch")
    return errors


def parse_structured(text: str, schema: dict[str, Any]) -> tuple[Any | None, list[str]]:
    """Parse a model response as JSON, tolerating a surrounding code fence."""
    cleaned = text.strip()
    fenced = re.match(r"^```(?:json)?\s*(.*?)\s*```$", cleaned, re.S)
    if fenced:
        cleaned = fenced.group(1).strip()
    try:
        value = json.loads(cleaned)
    except json.JSONDecodeError as exc:
        return None, [f"response is not valid JSON: {exc.msg} at column {exc.colno}"]
    return value, validate_json(value, schema)


class SessionStore:
    """Append-only registry mapping adapter sessions to backend sessions."""

    def __init__(self, home: Path):
        self.home = home
        self.path = home / "sessions.jsonl"

    def _locked(self):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        handle = self.path.open("a+")
        fcntl.flock(handle, fcntl.LOCK_EX)
        return handle

    def append(self, record: dict[str, Any]) -> None:
        with self._locked() as handle:
            handle.write(json.dumps(record, separators=(",", ":")) + "\n")
            handle.flush()

    def all(self) -> list[dict[str, Any]]:
        if not self.path.exists():
            return []
        out: list[dict[str, Any]] = []
        with self._locked() as handle:
            handle.seek(0)
            for line in handle:
                if not line.strip():
                    continue
                try:
                    rec = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if isinstance(rec, dict):
                    out.append(rec)
        return out

    def find(self, session: str) -> dict[str, Any] | None:
        for record in reversed(self.all()):
            if record.get("session") == session or record.get("backend_session") == session:
                return record
        return None

    def last(self, cwd: str) -> dict[str, Any] | None:
        target = os.path.realpath(cwd)
        for record in reversed(self.all()):
            if os.path.realpath(record.get("cwd") or ".") == target:
                return record
        return None


class SessionLock:
    """Advisory lock so two adapter runs cannot write the same session."""

    def __init__(self, home: Path, session: str):
        import hashlib

        self.session = session
        digest = hashlib.sha256(session.encode()).hexdigest()[:24]
        self.path = home / "locks" / f"{digest}.lock"
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.handle = self.path.open("a+")

    def __enter__(self) -> "SessionLock":
        try:
            fcntl.flock(self.handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            self.handle.close()
            raise SessionLockedError(f"session {self.session} is open in another hagent run")
        return self

    def __exit__(self, *_: Any) -> None:
        fcntl.flock(self.handle, fcntl.LOCK_UN)
        self.handle.close()


def emit(event: dict[str, Any], req: Request) -> None:
    if req.output == "events":
        sys.stdout.write(json.dumps(event, separators=(",", ":")) + "\n")
        sys.stdout.flush()


def run_once(
    req: Request,
    backend: str,
    session: str,
    resume_id: str | None,
    prompt: str,
    run_id: str,
) -> tuple[dict[str, Any] | None, int, list[dict[str, Any]]]:
    argv, env_delta = build_argv(req, backend, prompt, resume_id, session=session)
    if req.dry_run:
        print(json.dumps({"argv": argv, "env": env_delta, "cwd": req.cwd or os.getcwd()}, indent=2))
        return None, 0, []

    env = os.environ.copy()
    env.update(env_delta)
    try:
        proc = subprocess.Popen(
            argv,
            cwd=req.cwd,
            env=env,
            stdout=subprocess.PIPE,
            text=True,
            bufsize=1,
        )
    except OSError as exc:
        raise HagentError(f"cannot start {backend}: {exc}") from exc
    events: list[dict[str, Any]] = []
    result: dict[str, Any] | None = None
    extra_cost = 0.0
    extra_usage: dict[str, float] = {}
    assert proc.stdout is not None
    try:
        for line in proc.stdout:
            for event in events_for(line, backend, run_id, session):
                if event["event"] == "usage_extra":
                    extra_cost += event["cost_usd"]
                    for key, value in (event["usage"] or {}).items():
                        if isinstance(value, (int, float)):
                            extra_usage[key] = extra_usage.get(key, 0) + value
                    events.append(event)
                elif event["event"] == "result":
                    result = event
                    if req.schema is None:
                        # Stream the result as soon as the backend produces it;
                        # trailing spend is reported by a later usage event.
                        emit(event, req)
                else:
                    events.append(event)
                    emit(event, req)
    except BaseException:
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=3)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
        raise
    finally:
        proc.stdout.close()
    rc = proc.wait()
    if result is not None:
        result["cost_usd"] = round(result["cost_usd"] + extra_cost, 6)
        usage = dict(result.get("usage") or {})
        for key, value in extra_usage.items():
            usage[key] = usage.get(key, 0) + value
        result["usage"] = usage
        events.append({"v": 1, "run_id": run_id, "session": session, "backend": backend, "event": "usage", "cost_usd": result["cost_usd"], "usage": usage})
        events.append(result)
        if req.schema is None:
            emit(events[-2], req)
            if extra_cost or extra_usage:
                corrected = dict(result)
                corrected["cost_usd"] = result["cost_usd"]
                corrected["corrected"] = True
                emit(corrected, req)
    return result, rc, events


def run(req: Request) -> dict[str, Any]:
    backend = resolve_backend(req.backend)
    home = home_of(req)
    store = SessionStore(home)
    session = req.session or uuid.uuid4().hex
    run_id = uuid.uuid4().hex

    resume_id: str | None = None
    if req.resume:
        record = store.find(req.resume)
        if not record:
            raise HagentError(f"unknown session {req.resume}")
        backend = resume_backend(req, backend, record)
        session = record["session"]
        resume_id = record.get("backend_session")
    elif req.continue_last:
        cwd = req.cwd or os.getcwd()
        record = store.last(cwd)
        if not record:
            raise HagentError(f"no previous session in {cwd}")
        backend = resume_backend(req, backend, record)
        session = record["session"]
        resume_id = record.get("backend_session")

    if req.dry_run:
        prompt = req.prompt or ""
        run_once(req, backend, session, resume_id, prompt, run_id)
        return {
            "run_id": run_id,
            "session": session,
            "backend": backend,
            "dry_run": True,
            "result": "",
            "is_error": False,
            "cost_usd": 0.0,
            "usage": {},
            "schema_errors": [],
            "events": [],
        }

    with SessionLock(home, session):
        prompt = req.prompt
        if not prompt:
            prompt = sys.stdin.read()
        if not prompt.strip():
            raise HagentError("no prompt given (argument or piped stdin)")

        all_events: list[dict[str, Any]] = []
        result: dict[str, Any] | None = None
        rc = 0
        structured: Any = None
        errors: list[str] = []
        previous = ""
        final_start = 0
        total_cost = 0.0
        total_usage: dict[str, float] = {}

        for attempt in range(req.schema_retries + 1 if req.schema is not None else 1):
            attempt_start = len(all_events)
            effective = prompt
            if attempt:
                effective = CORRECT_PROMPT.format(
                    errors="\n".join(f"- {e}" for e in errors),
                    previous=previous[:4000],
                    schema=json.dumps(req.schema, separators=(",", ":")),
                ) + "\n\n" + prompt
            result, rc, events = run_once(req, backend, session, resume_id, effective, run_id)
            all_events += events
            if result is None:
                break
            final_start = attempt_start
            total_cost = round(total_cost + float(result.get("cost_usd") or 0.0), 6)
            for key, value in (result.get("usage") or {}).items():
                if isinstance(value, (int, float)):
                    total_usage[key] = total_usage.get(key, 0) + value
            backend_session = result.get("session_id") or resume_id or session
            resume_id = backend_session
            if req.schema is None:
                break
            if result.get("is_error"):
                break
            native = result.get("structured_output")
            if native is not None:
                # Claude's --json-schema delivers the value on the wire; do
                # not try to recover it from the human-readable text.
                structured = native
                errors = validate_json(native, req.schema)
                previous = json.dumps(native, separators=(",", ":"))
            else:
                previous = result.get("text") or ""
                structured, errors = parse_structured(previous, req.schema)
            if not errors:
                break
            if "Not logged in" in (result.get("text") or "") or attempt >= req.schema_retries:
                break
            retry_event = {"v": 1, "run_id": run_id, "session": session, "backend": backend, "event": "schema_retry", "attempt": attempt + 1, "errors": errors}
            all_events.append(retry_event)
            emit(retry_event, req)

    if result is None:
        raise BackendError(f"backend {backend} produced no result (exit {rc})")
    if rc != 0:
        result["is_error"] = True
    result["cost_usd"] = total_cost
    result["usage"] = total_usage
    if final_start:
        # Keep the retry history but drop terminal events from failed attempts,
        # so --output json has one result and one usage total.
        all_events = [
            e for e in all_events[:final_start]
            if e["event"] not in ("result", "usage", "usage_extra")
        ] + all_events[final_start:]
    for e in reversed(all_events):
        if e["event"] == "usage":
            e["cost_usd"] = total_cost
            e["usage"] = dict(total_usage)
            break

    if req.schema is not None:
        result["structured_output"] = structured
        result["schema_errors"] = errors
        if errors:
            result["is_error"] = True
        emit(
            {
                "v": 1,
                "run_id": run_id,
                "session": session,
                "backend": backend,
                "event": "usage",
                "cost_usd": total_cost,
                "usage": total_usage,
            },
            req,
        )
        emit(result, req)

    summary = {
        "run_id": run_id,
        "session": session,
        "backend_session": result.get("session_id") or resume_id or session,
        "backend": backend,
        "model": next((e.get("model") for e in all_events if e["event"] == "start"), None),
        "result": result.get("text"),
        "structured_output": result.get("structured_output"),
        "is_error": bool(result.get("is_error")),
        "stop_reason": result.get("stop_reason"),
        "cost_usd": total_cost,
        "usage": total_usage,
        "duration_ms": result.get("duration_ms"),
        "schema_errors": result.get("schema_errors", []),
        "events": all_events,
    }
    store.append(
        {
            "ts": time.time(),
            "run_id": run_id,
            "session": session,
            "backend": backend,
            "backend_session": summary["backend_session"],
            "cwd": os.path.realpath(req.cwd or os.getcwd()),
            "cost_usd": summary["cost_usd"],
        }
    )
    if req.output == "json":
        print(json.dumps(summary, indent=2))
    elif req.output == "text":
        if req.schema is not None and summary["structured_output"] is not None and not summary["result"]:
            print(json.dumps(summary["structured_output"]))
        else:
            print(summary["result"] or "")
        if summary["schema_errors"]:
            for error in summary["schema_errors"]:
                print(f"hagent: schema: {error}", file=sys.stderr)
    return summary


INBOUND_TYPES = {"user", "control_request", "control_response", "control_cancel_request"}


def translate_inbound(line: str) -> str | None:
    """Turn one client line into a Claude-SDK wire message for the backend.

    Native SDK messages pass through unchanged. `prompt`/`text` shorthand and
    bare non-JSON lines become user turns, so a shell can drive the same port.
    """
    stripped = line.strip()
    if not stripped:
        return None
    try:
        msg: Any = json.loads(stripped)
    except json.JSONDecodeError:
        msg = {"type": "text", "text": stripped}
    if isinstance(msg, str):
        msg = {"type": "text", "text": msg}
    if not isinstance(msg, dict):
        msg = {"type": "text", "text": str(msg)}
    if msg.get("type") == "user" and isinstance(msg.get("message"), dict):
        inner = dict(msg["message"])
        inner.setdefault("role", "user")
        if isinstance(inner.get("content"), str):
            inner["content"] = [{"type": "text", "text": inner["content"]}]
        msg = {**msg, "message": inner}
        return json.dumps(msg, separators=(",", ":")) + "\n"
    if msg.get("type") in INBOUND_TYPES:
        return json.dumps(msg, separators=(",", ":")) + "\n"
    kind = msg.get("type")
    if kind in ("prompt", "text"):
        text = msg.get("text") or msg.get("prompt") or ""
        msg = {
            "type": "user",
            "message": {"role": "user", "content": [{"type": "text", "text": text}]},
        }
    elif kind == "image":
        msg = {
            "type": "user",
            "message": {
                "role": "user",
                "content": [{"type": "image", "source": msg.get("source") or {}}],
            },
        }
    return json.dumps(msg, separators=(",", ":")) + "\n"


def run_sdk(req: Request) -> dict[str, Any]:
    """Bidirectional SDK mode: NDJSON in on stdin, unified NDJSON out."""
    backend = resolve_backend(req.backend)
    home = home_of(req)
    store = SessionStore(home)
    session = req.session or uuid.uuid4().hex
    run_id = uuid.uuid4().hex
    rc: int | None = None
    resume_id: str | None = None
    if req.resume:
        record = store.find(req.resume)
        if not record:
            raise HagentError(f"unknown session {req.resume}")
        backend = resume_backend(req, backend, record)
        session = record["session"]
        resume_id = record.get("backend_session")
    elif req.continue_last:
        cwd = req.cwd or os.getcwd()
        record = store.last(cwd)
        if not record:
            raise HagentError(f"no previous session in {cwd}")
        backend = resume_backend(req, backend, record)
        session = record["session"]
        resume_id = record.get("backend_session")

    if req.dry_run:
        argv, env_delta = build_argv(req, backend, "", resume_id, session=session)
        print(json.dumps({"argv": argv, "env": env_delta, "cwd": req.cwd or os.getcwd()}, indent=2))
        return {
            "run_id": run_id,
            "session": session,
            "backend": backend,
            "dry_run": True,
            "result": "",
            "is_error": False,
            "cost_usd": 0.0,
            "usage": {},
            "schema_errors": [],
            "events": [],
        }

    with SessionLock(home, session):
        argv, env_delta = build_argv(req, backend, "", resume_id, session=session)
        env = os.environ.copy()
        env.update(env_delta)
        try:
            proc = subprocess.Popen(
                argv,
                cwd=req.cwd,
                env=env,
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                text=True,
                bufsize=1,
            )
        except OSError as exc:
            raise HagentError(f"cannot start {backend}: {exc}") from exc
        stop = threading.Event()
        stdin_closed = threading.Event()
        last_output = [time.monotonic()]
        pending = [0]  # user turns sent but not yet answered
        output_lock = threading.Lock()

        def is_user_turn(wire: str) -> bool:
            try:
                parsed = json.loads(wire)
            except json.JSONDecodeError:
                return False
            return isinstance(parsed, dict) and parsed.get("type") == "user"

        def pump_stdin() -> None:
            assert proc.stdin is not None

            def send(forward: str) -> None:
                user_turn = is_user_turn(forward)
                if user_turn:
                    # Increment pending BEFORE writing so a fast result cannot
                    # decrement pending below 0 before this thread records it.
                    with output_lock:
                        pending[0] += 1
                        last_output[0] = time.monotonic()
                try:
                    proc.stdin.write(forward)
                    proc.stdin.flush()
                except BaseException:
                    if user_turn:
                        with output_lock:
                            pending[0] = max(0, pending[0] - 1)
                    raise

            try:
                if req.prompt:
                    initial = translate_inbound(req.prompt)
                    if initial is not None:
                        send(initial)
                for line in sys.stdin:
                    if stop.is_set():
                        break
                    forward = translate_inbound(line)
                    if forward is None:
                        continue
                    send(forward)
            except (BrokenPipeError, ValueError, OSError):
                pass
            finally:
                try:
                    proc.stdin.close()
                except (OSError, ValueError):
                    pass
                stdin_closed.set()

        def idle_watchdog() -> None:
            # maki's SDK loop can stay open after stdin EOF even though the
            # result has been emitted. Stop it once the stream goes quiet.
            stdin_closed.wait()
            while not stop.is_set() and proc.poll() is None:
                with output_lock:
                    quiet = time.monotonic() - last_output[0]
                    done = pending[0] == 0
                if done and quiet > SDK_IDLE_GRACE:
                    try:
                        proc.terminate()
                    except OSError:
                        return
                    try:
                        proc.wait(timeout=2)
                    except subprocess.TimeoutExpired:
                        try:
                            proc.kill()
                        except OSError:
                            pass
                    return
                stop.wait(0.2)

        feeder = threading.Thread(target=pump_stdin, name="hagent-stdin", daemon=True)
        feeder.start()
        watcher = None
        if backend == "maki":
            watcher = threading.Thread(target=idle_watchdog, name="hagent-idle", daemon=True)
            watcher.start()

        events: list[dict[str, Any]] = []
        result: dict[str, Any] | None = None
        extra_cost = 0.0
        extra_usage: dict[str, float] = {}
        turn_extra_cost = 0.0
        turn_extra_usage: dict[str, float] = {}
        total_cost = 0.0
        total_usage: dict[str, float] = {}
        try:
            assert proc.stdout is not None
            for line in proc.stdout:
                with output_lock:
                    last_output[0] = time.monotonic()
                for event in events_for(line, backend, run_id, session):
                    if event["event"] == "usage_extra":
                        extra_cost += event["cost_usd"]
                        turn_extra_cost += event["cost_usd"]
                        for key, value in (event["usage"] or {}).items():
                            if isinstance(value, (int, float)):
                                extra_usage[key] = extra_usage.get(key, 0) + value
                                turn_extra_usage[key] = turn_extra_usage.get(key, 0) + value
                        events.append(event)
                        emit(event, req)
                        if result is not None:
                            corrected = dict(result)
                            corrected["cost_usd"] = round(result["cost_usd"] + turn_extra_cost, 6)
                            merged = dict(result.get("usage") or {})
                            for key, value in turn_extra_usage.items():
                                merged[key] = merged.get(key, 0) + value
                            corrected["usage"] = merged
                            corrected["corrected"] = True
                            events.append(corrected)
                            emit(corrected, req)
                        continue
                    elif event["event"] == "result":
                        with output_lock:
                            pending[0] = max(0, pending[0] - 1)
                        total_cost += event["cost_usd"]
                        for key, value in (event.get("usage") or {}).items():
                            if isinstance(value, (int, float)):
                                total_usage[key] = total_usage.get(key, 0) + value
                        result = event
                        turn_extra_cost = 0.0
                        turn_extra_usage = {}
                    events.append(event)
                    emit(event, req)
            proc.stdout.close()
            rc = proc.wait()
        except KeyboardInterrupt:
            proc.terminate()
            proc.wait()
            raise
        finally:
            stop.set()
            feeder.join(timeout=1)
            if watcher is not None:
                watcher.join(timeout=1)

    summary_cost = round(total_cost + extra_cost, 6)
    summary_usage = dict(total_usage)
    for key, value in extra_usage.items():
        summary_usage[key] = summary_usage.get(key, 0) + value
    if result is not None:
        total = {
            "v": 1,
            "run_id": run_id,
            "session": session,
            "backend": backend,
            "event": "usage",
            "cost_usd": summary_cost,
            "usage": summary_usage,
        }
        events.append(total)
        emit(total, req)

    start_sid = next((e.get("session_id") for e in events if e["event"] == "start" and e.get("session_id")), None)
    summary = {
        "run_id": run_id,
        "session": session,
        "backend_session": (result or {}).get("session_id") or start_sid or resume_id or session,
        "backend": backend,
        "model": next((e.get("model") for e in events if e["event"] == "start"), None),
        "result": (result or {}).get("text"),
        "structured_output": (result or {}).get("structured_output"),
        "is_error": result is None or bool(result.get("is_error")),
        "exit_code": rc,
        "stop_reason": (result or {}).get("stop_reason"),
        "cost_usd": summary_cost,
        "usage": summary_usage,
        "events": events,
        "schema_errors": [],
    }
    if result is not None or start_sid is not None:
        store.append(
            {
                "ts": time.time(),
                "run_id": run_id,
                "session": session,
                "backend": backend,
                "backend_session": summary["backend_session"],
                "cwd": os.path.realpath(req.cwd or os.getcwd()),
                "cost_usd": summary["cost_usd"],
            }
        )
    if req.output == "json":
        print(json.dumps(summary, indent=2))
    elif req.output == "text":
        print(summary["result"] or "")
    return summary


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="hagent",
        description="One rich headless interface over claude -p and maki -p.",
    )
    p.add_argument("prompt", nargs="?", help="prompt (reads stdin when omitted)")
    p.add_argument("--backend", choices=("auto", "claude", "maki"), default="auto")
    p.add_argument("--model", help="model spec, passed through to the backend")
    p.add_argument("--output", choices=("events", "json", "text"), default="events")
    p.add_argument("--session", help="adapter session id; locks writes and enables resume")
    p.add_argument("--continue", dest="continue_last", action="store_true", help="continue last session in this cwd")
    p.add_argument("--resume", help="resume an adapter session id or backend session id")
    p.add_argument("--sdk", action="store_true", help="bidirectional NDJSON mode (--input-format stream-json)")
    p.add_argument("--permission", choices=("strict", "off"), default="strict", help="unattended deny-by-default, or bypass")
    p.add_argument("--permission-mode", choices=("default", "acceptEdits", "plan", "bypassPermissions"), help="raw SDK permission mode (--sdk only)")
    p.add_argument("--allowed-tools", help="comma-separated tool allowlist")
    p.add_argument("--isolated", action="store_true", help="skip project/user config (claude --bare, maki no commands)")
    p.add_argument("--keep-config", action="store_true", help="maki: keep user init.lua even in strict mode")
    p.add_argument("--background", type=int, default=0, metavar="SECS", help="background wait; 0 disables (default)")
    p.add_argument("--max-turns", type=int)
    p.add_argument("--image", action="append", default=[], help="image path (maki only, repeatable)")
    p.add_argument("--schema", help="path to a JSON Schema file; enables structured output on both backends")
    p.add_argument("--schema-retries", type=int, default=0, help="retries after a schema-invalid result")
    p.add_argument("--include-partial", action="store_true", help="include partial token events")
    p.add_argument("--cwd", help="working directory for both the adapter and backend")
    p.add_argument("--dry-run", action="store_true", help="print backend argv/env and exit")
    p.add_argument("--version", action="version", version=f"hagent {VERSION}")
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.sdk and args.schema:
        print("hagent: --schema is one-shot only; validate in the client", file=sys.stderr)
        return 4
    if args.permission_mode and not args.sdk:
        print("hagent: --permission-mode requires --sdk", file=sys.stderr)
        return 4
    schema: dict[str, Any] | None = None
    if args.schema:
        try:
            loaded = json.loads(Path(args.schema).read_text())
        except (OSError, json.JSONDecodeError) as exc:
            print(f"hagent: cannot read schema: {exc}", file=sys.stderr)
            return 4
        if not isinstance(loaded, dict):
            print("hagent: schema must be a JSON object", file=sys.stderr)
            return 4
        schema = loaded
    req = Request(
        prompt="" if args.prompt in (None, "-") else args.prompt,
        backend=args.backend,
        model=args.model,
        session=args.session,
        resume=args.resume,
        continue_last=args.continue_last,
        permission=args.permission,
        allowed_tools=[t for t in (args.allowed_tools or "").split(",") if t],
        isolated=args.isolated,
        keep_config=args.keep_config,
        background=max(0, args.background),
        max_turns=args.max_turns,
        images=args.image,
        schema=schema,
        schema_retries=max(0, args.schema_retries),
        include_partial=args.include_partial,
        sdk=args.sdk,
        permission_mode=args.permission_mode,
        cwd=args.cwd,
        output=args.output,
        dry_run=args.dry_run,
    )
    try:
        summary = run_sdk(req) if args.sdk else run(req)
    except SessionLockedError as exc:
        print(f"hagent: {exc}", file=sys.stderr)
        return 3
    except BackendError as exc:
        print(f"hagent: {exc}", file=sys.stderr)
        return 1
    except HagentError as exc:
        print(f"hagent: {exc}", file=sys.stderr)
        return 4
    except KeyboardInterrupt:
        return 130
    if summary["is_error"]:
        return 2 if summary.get("schema_errors") else 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

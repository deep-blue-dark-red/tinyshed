# hagent — one headless interface for Claude Code and maki

`hagent.py` drives `claude -p` and `maki -p` through a single interface. Both
backends run in Claude-Code-compatible `--output-format stream-json` mode; the
adapter normalizes their events and fills the gaps each has:

- **Two run modes** — one-shot `--print`, plus `--sdk` for long-lived
  bidirectional NDJSON sessions on either backend.
- **Schema-constrained output on both** — native `--json-schema` for claude;
  validate-and-retry for maki, which has no such flag.
- **Session locking on both** — maki locks natively, claude does not. The
  adapter takes its own flock before either run.
- **One permission policy** — `strict` (unattended, deny-by-default) or `off`
  (bypass), with a common tool allowlist.
- **One background policy** — `--background SECS`, `0` disables.
- **Merged cost accounting** — maki's trailing `background_usage` is added to
  the final result, so one number is the full bill.
- **One event stream** — text, thinking, tools, tool results, subagents, rate
  limits, usage, result, plus an append-only session registry.

Stdlib only, Python 3.12+. No dependencies, no daemon, no state except
`~/.hagent/`.

## Use

```sh
./hagent.py "find and fix the bug"                    # auto backend, NDJSON events
./hagent.py --backend maki --output text "say OK"
echo "explain this repo" | ./hagent.py - --output json
./hagent.py --dry-run --backend claude --permission off --model sonnet "hi"
./hagent.py --sdk --backend maki --permission off          # NDJSON in/out
```

The positional prompt is optional; piped stdin is used when it is absent.
A lone `-` is also accepted as "read stdin" for shell readability.

### Output modes

| `--output` | stdout |
| --- | --- |
| `events` (default) | NDJSON unified events, one per line |
| `json` | one summary object: result, `structured_output`, cost, usage, all events |
| `text` | final answer only; diagnostics on stderr |

### Common flags

| flag | meaning |
| --- | --- |
| `--backend auto\|claude\|maki` | pick backend; `auto` prefers claude if both are on PATH |
| `--sdk` | bidirectional NDJSON mode (`--input-format stream-json`) |
| `--permission-mode MODE` | raw SDK mode: `default`, `acceptEdits`, `plan`, `bypassPermissions` (`--sdk` only) |
| `--model SPEC` | backend model spec |
| `--permission strict\|off` | unattended deny-by-default (default) or bypass |
| `--allowed-tools Read,Bash` | common allowlist (PascalCase or snake_case) |
| `--isolated` | skip project/user config: claude `--bare`, maki no commands/config |
| `--keep-config` | maki: keep `init.lua` even in strict mode |
| `--background SECS` | background wait; `0` (default) disables |
| `--session ID`, `--continue`, `--resume ID` | named sessions and resume |
| `--max-turns N`, `--image PATH`, `--include-partial` | passed through |
| `--cwd DIR` | working directory for both adapter and backend |
| `--schema FILE`, `--schema-retries N` | structured output |
| `--dry-run` | print backend argv/env, run nothing |

Exit codes: `0` ok, `1` backend failure, `2` schema-invalid result,
`3` session locked, `4` usage/config error.

## Normalized events

Every event has `v`, `run_id`, `session`, `backend`, `event`.

| `event` | payload |
| --- | --- |
| `start` | `session_id`, `model`, `tools`, `capabilities` |
| `text`, `thinking` | `text`, `parent_tool_use_id` |
| `tool` | `id`, `name`, `input`, `parent_tool_use_id` |
| `tool_result` | `id`, `content`, `is_error` |
| `subagent` | `subtype` (`task_started/progress/notification`), `task_id`, `status`, `summary`, `usage` |
| `rate_limit` | `info` (claude rate-limit window state) |
| `control_request`, `control_response`, `control_cancel_request` | `message` (SDK control channel, forwarded verbatim) |
| `stream_event` | `event_data` (partial token stream) |
| `notice` | `subtype`, `text` |
| `usage_extra` | maki's post-result spend, before merge |
| `schema_retry` | `attempt`, `errors` |
| `usage` | merged `cost_usd` and token totals |
| `result` | `text`, `is_error`, `stop_reason`, `cost_usd`, `usage`, `structured_output`, `schema_errors` |
| `raw` | anything unrecognized, preserved verbatim |

`result` events carry `corrected: true` when late background spend revises an
earlier result. `--output json` keeps the retry history but only one terminal
result. Streaming consumers can ignore `raw` and still see every meaningful
message.

## Flag mapping

| unified | claude | maki |
| --- | --- | --- |
| `-p` + stream output | `-p --output-format stream-json --verbose` | same |
| `strict` | `--permission-prompts none` | plain unattended print, `--no-plugins` unless `--keep-config` |
| `off` | `--dangerously-skip-permissions` | `--yolo` |
| `isolated` | `--bare` | `--no-commands` |
| `background 0` | `CLAUDE_CODE_DISABLE_BACKGROUND_TASKS=1` | no flag (maki default) |
| `background N` | `CLAUDE_CODE_PRINT_BG_WAIT_CEILING_MS=N*1000` | `--background-timeout N` |
| `schema` | `--json-schema` | `--append-system-prompt` + validate/retry |
| resume | `--resume <backend id>` | `-r <backend id>` |

Requires claude v2.1.259+ for `--permission-prompts none`. maki session ids
are 16-byte base58 values; arbitrary `--session` strings are hashed into one
and recorded in the registry.

## Structured output

```sh
./hagent.py --backend maki --schema schema.json --schema-retries 2 \
  --output json 'extract the function names from auth.py'
```

On claude the schema is passed natively and `structured_output` comes from the
backend. On maki the schema is appended to the system prompt, the final answer
is parsed (a surrounding ```json fence is tolerated) and validated against a
practical JSON Schema subset: `type`, `enum`, `const`, `required`,
`properties`, `additionalProperties`, `items`, item/string length, `pattern`,
numeric bounds, `anyOf`/`oneOf` and local `$ref` into `$defs`. On failure with
`--schema-retries > 0`, the same session is resumed with the validation errors
and the previous answer, so the model can correct itself. An invalid final
answer sets `is_error` and exits `2`.

## SDK mode

`--sdk` enters a bidirectional NDJSON loop. It maps to
`--print --output-format stream-json --input-format stream-json` on both
backends. Inbound lines can be:

- native SDK messages (`user`, `control_request`, `control_response`,
  `control_cancel_request`); user messages get `message.role` and block content
  added where missing, so one client works with both backends
- `{"type":"prompt","text":"..."}` / `{"type":"text","text":"..."}` shorthand
- bare text, treated as a user turn

Every backend line is normalized onto stdout, including the control channel,
so an orchestrator can approve permissions by writing a `control_response`
back. A positional prompt is sent as the first turn; closing stdin ends the
session once queued turns finish. The final summary and registry record sum
cost and usage across all turns, not just the last one.

`--permission-mode` is available here because maki restricts that flag to SDK
mode; `strict`/`off` map to `default`/`bypassPermissions`. `--schema` is
one-shot only — validate structured output in the client.

maki 0.5.7 keeps its SDK loop open after stdin EOF even when the result has
been emitted. The adapter stops it after 3 seconds of quiet output
(`SDK_IDLE_GRACE`); claude exits on its own.

## Sessions and state

`~/.hagent/sessions.jsonl` is an append-only registry of `{session, backend,
backend_session, cwd, cost_usd}`. `--continue` resumes the last record in the
current directory; `--resume ID` accepts either an adapter session or a
backend session id. `HAGENT_HOME` moves the registry and locks. Locks are
released on exit or crash.

`HAGENT_CLAUDE_BIN` / `HAGENT_MAKI_BIN` override executable discovery, which is
useful for pinned CI binaries and for tests.

## Examples

```sh
# CI: isolated, schema-checked, cost reported
SUMMARY=$(./hagent.py --backend claude --isolated --schema schema.json \
  --output text 'summarise the diff') || exit $?

# Watch tool calls live
./hagent.py 'refactor the parser' \
  | jq -r 'select(.event=="tool") | "\(.name) \(.input|tostring)"'

# Full bill from either backend
./hagent.py --output json 'review README.md' | jq '.cost_usd'
```

## Tests

```sh
python3 -m unittest test_hagent -v
```

30 tests cover argv mapping, event normalization, schema validation, session
locking, dry-run, cost merging, retry behavior, SDK stdin translation and
both backends through fake executables. No network, no real agents.

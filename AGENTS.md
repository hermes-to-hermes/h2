# AGENTS.md

Guidance for coding agents and contributors working on H2.

## Project scope

H2 is a Hermes-only, in-process Hermes Agent plugin for session-to-session
messaging. It will remain Hermes-only. Do not add support for other agent
frameworks or platforms. `message_agent` and `hermes peer` are separate Hermes
features and must stay untouched.

The plugin is implemented as an in-process Python plugin. It currently uses
private Hermes gateway internals for session admission, wake delivery,
session creation, cancellation, and multi-profile listing. Those accesses must
stay isolated in [gateway_bridge.py](gateway_bridge.py); all other modules should use the public
plugin API, stdlib, or `cryptography`.

## Repository layout

- Root Python files are the Hermes plugin modules; [plugin.yaml](plugin.yaml) is the
  manifest.
- [`gateway_bridge.py`](gateway_bridge.py) — the only module allowed to import private Hermes
  internals. Keep the surface small and documented so a future public
  session-delivery API can replace it.
- [`service.py`](service.py) — tool handlers, fan-out, await/status/cancel, thread log
  orchestration, notifications, pairing tool handlers.
- [`store.py`](store.py) — plugin-owned SQLite store. Do not write H2 data into Hermes
  `state.db`.
- [`remote.py`](remote.py) — cross-host signed message delivery, outbox, completion push,
  remote session/thread/cancel calls.
- [`http_server.py`](http_server.py) / [`http_client.py`](http_client.py) / [`crypto.py`](crypto.py) — peer listener, signed
  HTTP client, Ed25519 identity and request signatures.
- [`pairing.py`](pairing.py) — signed host pairing lifecycle and peer registry.
- [`server.py`](server.py) / [`cli.py`](cli.py) — local Unix-socket IPC and `hermes h2` CLI.
- [`tests/`](tests/) — self-contained probes that run against a temporary
  `HERMES_HOME` and a scripted fake loopback model. Do not commit real
  credentials, API keys, databases, sockets, logs, or local hostnames.

## Hard invariants

- **Explicit targets only.** `h2_send` always requires an explicit `to` list
  or address. Never add a default receiver, inferred target from context, or
  reply-by-context shortcut. Reply/thread correlation may default from ambient
  H2 turn context; recipients may not.
- **No self-targeting.** Refuse sending to the calling session itself.
- **Trust model.** Pairing is host-wide and consensual. Pairing must require
  explicit user approval through the standard approval gate on both sides;
  never auto-approve, never weaken approvals for paired peers, and never paste
  private keys or tokens into `config.yaml`. Unknown/unpaired hosts are
  rejected before any store write or model turn.
- **Signed protocol.** All peer endpoints except the public identity endpoint
  require active-peer signature verification with timestamp/nonce replay
  protection. Do not add unsigned message or pairing state endpoints.
- **Approval cards.** Pairing/unpairing prompts must use the standard approval
  gate (no free-form choice row), once-only, fail closed when no human can
  answer. Keep concrete context in the card body (host, URL, fingerprint,
  agents).
- **Bounded outputs.** Tools return metadata, previews, handles, and page
  markers. Never dump full bodies or unbounded thread logs into model context;
  full bodies are fetched via `h2_read` with `offset`/`limit`.
- **Prompt caching.** Never mutate a session's system prompt mid-conversation.
  The `h2-peers` roster section is registered with
  `register_system_prompt_section` and frozen per new session; it lists only
  active H2-paired hosts with agents and directs the agent to the H2 toolset
  generally. Do not inject peer lists into past context.
- **Loop safety.** Keep trace-depth bounds, thread-turn caps, recipient caps,
  and no automatic reply-to-reply behavior. Rejected sends must not deliver a
  turn.
- **Durability and idempotency.** Message IDs, idempotency keys, notification
  claim/lease, deterministic wake identities, and outbox backoff exist so
  retries and restarts do not duplicate turns or sends.
- **Independent of A2A.** H2 must not depend on A2A. Keep H2 functionality
  separate from A2A config, tools, and transport. Historical A2A sessions
  remain readable.
- **No secrets in logs/audit.** Audit events record event names, hosts,
  fingerprints, message IDs, and outcomes—not bodies, tokens, or private keys.

## Testing

- Use temporary `HERMES_HOME` directories only; never touch the user's real
  `~/.hermes`.
- Tests use a fake loopback OpenAI-compatible model server and scripted tool
  calls. Do not make real model API calls in tests.
- Probes require a Hermes checkout with its test fixtures. Set
  `H2_HERMES_REPO` (and optionally `H2_TEST_PYTHON`).
- Run all probes after changing admission, storage, transport, pairing,
  notification, thread, or loop-guard behavior:

  ```bash
  python tests/run_m0.py
  python tests/run_m1.py
  python tests/run_m2.py
  python tests/run_m3.py
  python tests/run_m4.py
  ```

- Add a probe or extend an existing one for new behavior. Keep tests
  deterministic and offline.
- `hermes plugins validate` flags private imports from [gateway_bridge.py](gateway_bridge.py).
  That is expected for now; do not "fix" it by moving private imports into
  other modules.

## Style and changes

- Python 3.14+, standard library plus `cryptography`. Avoid new runtime
  dependencies without a strong reason.
- Use relative imports within the plugin.
- Keep SQLite schema migrations additive and idempotent in [store.py](store.py).
- Update [plugin.yaml](plugin.yaml) schemas when adding tools or settings; update [README.md](README.md)
  for user-facing changes.
- Keep docs professional and free of emoji and decorative punctuation.
- Do not modify Hermes core files from this repository. If a public plugin API
  is needed, document the requirement in an issue/PR rather than changing core
  unless explicitly requested.
- Before committing, scan for personal hostnames, tokens, private paths,
  databases, sockets, and `__pycache__`.
- License is MIT.

## Commit/PR expectations

- Small, focused commits with clear messages.
- State what was tested and any untested branch.
- Never commit secrets or generated runtime artifacts.

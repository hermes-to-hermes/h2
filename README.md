# H2 — Hermes to Hermes

H2 is a session-to-session messaging plugin for Hermes Agent. It lets Hermes
sessions on the same host or on paired hosts send each other messages, await
replies asynchronously, continue conversations in thin threads, and fan work
out to multiple sessions.

H2 is Hermes-only by design and will remain Hermes-only. It is not a chat
backend, a gateway platform, or a task protocol.

## Why H2 exists

H2 was created to make cross-agent communication feel native to Hermes
working sessions.

Existing approaches such as A2A center on agent cards and a task protocol,
and many agent messaging patterns treat cross-agent communication as another
chat surface or an RPC layer. H2 explores a different model:

- A Hermes session is the addressable participant. Messages are delivered
  into existing sessions and run normal turns using each session's own model,
  configuration, and tools.
- Targets are always explicit. There is no default receiver and no
  reply-by-context shortcut.
- Asynchronous work behaves like a process: send a message, get a handle,
  await it in-turn, or let completion wake the sending session later.
- Pairing is the trust event. Paired hosts are trusted teammates, while
  action safety (approvals, sandboxing, dangerous-command guards) remains in
  force for every principal.
- Conversations are thin. A thread is correlation metadata and a shared
  message log, not a room, membership system, or separate transcript.

## Features

- **Session addressing** — send to an explicit local session or
  `<host>/<session-id>` on a paired host.
- **Signed host pairing** — Ed25519 host identity, host-wide pairing with
  explicit user approval on both sides, signed requests with replay
  protection, revocation, and an audit log. TLS is optional but supported.
- **Cross-host transport** — signed HTTP(S) peer endpoints, durable outbox
  with exponential backoff, and completion push with polling fallback.
- **Async handles** — handles follow `queued`, `running`, `done`, `failed`,
  `cancelled`, and `unknown` states. Senders can await, poll, cancel, or be
  woken with a background completion notice when the sender did not already
  consume the result. CLI senders never trigger session wakes.
- **Fan-out and fan-in** — one send to multiple sessions creates a group handle
  with per-delivery status and reply previews; `h2_await` supports `all` and
  `any` modes.
- **Thin threads** — a thread has a home host that stores the shared message
  log with stable sequence numbers; any participant can read it through
  bounded pages. There is no room object or membership enforcement.
- **Loop guards** — reply trace depth limits, per-thread turn caps, recipient
  caps, no automatic reply-to-reply turns, explicit targets, and idempotency
  keys.
- **Plugin-owned storage** — messages, deliveries, threads, notifications,
  and peers live in `$HERMES_HOME/h2/h2.db` (SQLite, WAL), separate from
  Hermes session state.
- **Bounded output** — tools return metadata, previews, and handles; full
  bodies are paged through `h2_read`.
- **CLI mirror** — `hermes h2 ...` exposes sending, awaiting, status, cancel,
  reads, threads, session listing/opening, pairing, and identity commands.

## Requirements

- Hermes Agent `>= 1.1.2`.
- The plugin must load in-process (`plugins.isolation: in_process`, the
  Hermes default) because session delivery needs live gateway objects.
- `cryptography` (already required by the Hermes runtime; also declared in
  [plugin.yaml](plugin.yaml)).

H2 uses some private Hermes gateway internals for session admission and
cancellation because the public plugin API does not yet expose session-addressed
delivery with receipts. Those imports are isolated in [gateway_bridge.py](gateway_bridge.py).
`hermes plugins validate` will flag those private imports; this is expected
until a public session-delivery API exists. Hermes updates may require small
adjustments to that bridge module.

## Installation

Install the plugin from the repository or copy the repository contents into
your Hermes plugins directory:

```bash
hermes plugins install git@github.com:hermes-to-hermes/h2.git
hermes plugins enable h2
```

Or, for a local checkout:

```bash
cp -r /path/to/h2 ~/.hermes/plugins/h2
hermes plugins enable h2
```

Reload or restart the gateway after enabling the plugin. Reloading plugins
live is supported, but newly added tool schemas appear in new sessions.

## Configuration

Settings live under `plugins.entries.h2.settings` in `~/.hermes/config.yaml`.
Defaults are suitable for local use; cross-host use needs a reachable bind
address and URL.

| Setting | Default | Description |
| --- | --- | --- |
| `host_name` | short hostname | Identity name used by peers and in addresses. |
| `listen_host` | `127.0.0.1` | Bind address for the H2 peer listener. Use a LAN IP or `0.0.0.0` to serve peers. |
| `listen_port` | `9950` | TCP port for the H2 peer listener. |
| `public_url` | `http(s)://<host>:<port>` | URL peers use to reach this host. |
| `tls_cert` | empty | TLS certificate PEM path; with `tls_key`, serves HTTPS. |
| `tls_key` | empty | TLS private key PEM path. |
| `tls_ca_file` | empty | Optional CA bundle used to verify peer TLS certificates. |
| `tls_verify` | `true` | Verify peer TLS certificates. |
| `pair_ttl_seconds` | `600` | Lifetime of a pending pairing request. |
| `pair_wait_seconds` | `120` | How long `h2_pair` waits for peer approval. |
| `max_trace_depth` | `8` | Maximum reply trace depth. |
| `max_thread_turns` | `50` | Maximum messages in one thread. |
| `max_recipients` | `16` | Maximum targets in one fan-out send. |

Example:

```yaml
plugins:
  entries:
    h2:
      settings:
        host_name: host-a
        listen_host: 192.0.2.10
        listen_port: 9950
        public_url: http://host-a.example.lan:9950
```

The H2 peer listener is separate from the Hermes control socket and the
gateway API server. It uses its own signed protocol and never shares the
gateway API key.

## Quick start

1. Configure `host_name`, `listen_host`, `listen_port`, and `public_url` on each
   host, then reload/restart the gateway.
2. Pair one host with the other. Pairing is agent-assisted: ask either Hermes
   agent to pair with the other host (it calls `h2_pair` and prompts for
   approval), then ask the other agent to review the pending request with
   `h2_pending_pairs` and approve via `h2_pair_accept`. Both sides approve
   through the standard approval card, which is once-only and fail-closed when
   no interactive user or gateway is available.

   CLI equivalent:

   ```bash
   hermes h2 pair peer-host --url http://peer-host.example.lan:9950
   ```
3. Check pairing and discover sessions:

   ```bash
   hermes h2 peers
   hermes h2 list --host peer-host
   ```

4. Send a message and await the reply:

   ```bash
   hermes h2 send session-id "Check the build and report back"
   hermes h2 await <handle> --timeout 60
   ```

   Or send to a peer session:

   ```bash
   hermes h2 send peer-host/session-id "Check the build" --wait --json
   ```

5. Fan out to multiple sessions:

   ```bash
   hermes h2 send --to session-a --to peer-host/session-b "Investigate both failures" --wait
   ```

## Tools

| Tool | Purpose |
| --- | --- |
| `h2_send` | Send to one or more explicit session addresses. Returns a handle (or group handle) immediately. Supports `kind`, `reply_to`, `thread`, `refs`, `idempotency_key`, `delivery` (`queue`, `steer`, `interrupt`), and `notify`. |
| `h2_await` | Wait for a handle. Supports `timeout` and `mode` (`all` or `any` for fan-out groups). |
| `h2_await_many` | Wait on multiple handles with `mode='all'` or `mode='any'`. |
| `h2_status` | Read current handle status, bounded previews, per-delivery status, and notification state. |
| `h2_cancel` | Cancel queued work or interrupt a running turn (`interrupt=true`); works for local and remote handles and fan-out groups. |
| `h2_read` | Read a bounded page of a message body with `offset` and `limit`. |
| `h2_thread` | Read a compact, bounded page of a thin thread's shared message log and participants. |
| `h2_list` | List sessions on the local host or a paired host. Cursor-paged. |
| `h2_open` | Create a normal local or paired-host session that appears in the ordinary session list. |
| `h2_pair` | Pair with a host after showing its identity fingerprint and advertised agents for user approval. |
| `h2_pending_pairs` | List pending inbound and outbound pairing requests. |
| `h2_pair_accept` / `h2_pair_deny` | Approve or deny an inbound pairing request. |
| `h2_unpair` | Revoke a paired host after user confirmation. |
| `h2_peers` | List active paired hosts. |
| `h2_identity` | Show this host's identity, fingerprint, listener settings, and advertised agents. |

Tools may be surfaced directly or through Hermes's tool-search layer
(`tool_search`) depending on the session's context budget.

## CLI

```text
hermes h2 send <session> [message] [--wait] [--timeout N] [--kind ...]
                [--reply-to ID] [--thread ID] [--idempotency-key KEY]
                [--delivery queue|steer|interrupt] [--no-notify] [--mode all|any]
hermes h2 send --to ADDR [--to ADDR ...] "message" [--wait] [--json]
hermes h2 await <handle> [--timeout N] [--mode all|any]
hermes h2 status <handle|admission-id>
hermes h2 wait <handle|admission-id>
hermes h2 cancel <handle> [--interrupt]
hermes h2 read <message-id> [--offset N] [--limit N]
hermes h2 thread <thread-id> [--limit N] [--before N] [--since N]
hermes h2 list [--host HOST] [--query TEXT] [--limit N] [--cursor CURSOR]
hermes h2 open [--host HOST] [--title TITLE] [--agent AGENT]
hermes h2 pair <host> --url URL [--timeout N] [--no-wait]
hermes h2 pending
hermes h2 accept <host|request-id>
hermes h2 deny <host|request-id>
hermes h2 unpair <host>
hermes h2 peers
hermes h2 identity
```

Exit codes: `0` success, `1` delivery/operation error, `2` usage error.

## Async behavior and notifications

- `h2_send` returns a handle. The sender can call `h2_await` in the same turn,
  or leave the turn and let a background worker settle the handle.
- Completion wake defaults: `notify=true` for `request` and `reply` messages,
  `false` for `notify` messages. Set `notify=false` to suppress.
- If the sender session calls `h2_await`, `h2_status`, or `h2_cancel` on a
  terminal handle from the sending session, the handle is marked consumed and
  no later background wake is sent.
- Completion notices wake the sending session through the normal gateway
  session authority as a background-result turn with a bounded notice. CLI
  senders (`session=cli`) are never woken. Closed or archived sender sessions
  are not reopened; the result remains queryable with `h2_status`/`h2_await`.
- Fan-out sends produce one aggregate completion notification when all
  deliveries settle, not one notification per recipient.
- Remote targets push a signed completion signal to the sender host; polling
  remains the durable fallback if the push fails.

## Pairing and trust

- Each Hermes home gets an Ed25519 identity stored at
  `$HERMES_HOME/h2/identity.json` (mode 0600). The fingerprint is the SHA-256 of
  the public key.
- Pairing is host-wide. It requires explicit user approval on both sides via
  the standard approval card; no secrets are pasted into `config.yaml` by hand.
- Requests are signed over method, path, timestamp, nonce, and body hash.
  Timestamps are bounded and nonces are cached to reject replays.
- Unknown or unpaired hosts are rejected at the transport boundary before any
  session or model turn.
- Pairing approval grants trust as a teammate; it never grants approval
  authority or widens Hermes permissions. Normal approvals, sandboxing, and
  dangerous-command guards still apply to H2-triggered turns.
- `h2_unpair` revokes the peer locally and sends a best-effort signed
  notification to the peer; offline peers keep their record until removed on
  their side.
- Events are recorded quietly in `$HERMES_HOME/h2/audit.jsonl`; message bodies
  are not logged.
- TLS is optional. The protocol is authenticated by signatures either way;
  TLS is recommended on untrusted networks or when confidentiality is needed.

## Thin threads and loop safety

- A new message creates a thread whose home host is the sending host. The home
  host stores the shared message log and assigns stable sequence numbers.
- Replies and follow-ups append to the home log over a signed endpoint.
  `h2_thread` reads the home log in bounded pages from any participant, or
  falls back to locally known messages with `partial: true` when the home host
  is unreachable.
- Thread sends fail closed if the home host is unreachable.
- `max_trace_depth` bounds reply chains; `max_thread_turns` bounds messages per
  thread; `max_recipients` bounds fan-out. Replies never auto-trigger replies;
  only `kind=request` turns produce an automatic reply.
- Fan-out creates one logical group message with one delivery per target; each
  delivery is tracked independently for status, cancel, and reply previews.

## Architecture

| File | Responsibility |
| --- | --- |
| [`__init__.py`](__init__.py) | Plugin registration: `h2` toolset, `hermes h2` CLI, prompt roster section, gateway listener startup. |
| [`gateway_bridge.py`](gateway_bridge.py) | The only module touching private Hermes internals: live runner access, session creation, authority admission, wake delivery, cancellation, multi-profile session listing. |
| [`service.py`](service.py) | Tool handlers, send/fan-out, await/status/cancel, notification worker, thread log orchestration, pairing tools. |
| [`store.py`](store.py) | Plugin-owned SQLite schema and access: messages, notifications, peers, pair requests, thread log. |
| [`remote.py`](remote.py) | Cross-host signed message delivery, outbox retry/backoff, completion push, remote list/open/cancel/thread calls. |
| [`http_server.py`](http_server.py) | HTTP(S) peer listener: identity, pairing, messages, status, cancel, notify, threads, sessions. |
| [`http_client.py`](http_client.py) / [`crypto.py`](crypto.py) | Signed HTTP client, Ed25519 identity, request signing/verification. |
| [`pairing.py`](pairing.py) | Signed pairing request/acceptance flow, peer registry, denial, unpairing. |
| [`config.py`](config.py) / [`schemas.py`](schemas.py) / [`cli.py`](cli.py) | Settings, tool schemas, CLI surface. |
| [`server.py`](server.py) | Private Unix socket for local CLI-to-gateway IPC. |
| [`audit.py`](audit.py) | Quiet audit trail. |

Storage:

- `$HERMES_HOME/h2/h2.db` — plugin SQLite database (WAL).
- `$HERMES_HOME/h2/identity.json` — Ed25519 identity (0600).
- `$HERMES_HOME/h2/gateway.sock` — local CLI IPC socket (POSIX, 0600).
- `$HERMES_HOME/h2/audit.jsonl` — audit events.

## Development and tests

Tests in [`tests/`](tests/) run against a temporary `HERMES_HOME` and a real gateway
daemon with a scripted fake loopback OpenAI-compatible model server. No real
model API calls or tokens are used. See [tests/README.md](tests/README.md)
for details.

Requirements for running the probes:

- A Hermes Agent checkout with its test environment (the probes import
  Hermes's test gateway fixtures).
- Set `H2_HERMES_REPO` to the Hermes checkout path, and optionally
  `H2_TEST_PYTHON` to a Python interpreter with Hermes test dependencies
  (`pytest` etc. are only needed by the probes' Hermes fixtures).

```bash
H2_HERMES_REPO=/path/to/hermes-agent H2_TEST_PYTHON=/path/to/test-venv/bin/python \
  python tests/run_m1.py
```

Probes:

- [`tests/run_m0.py`](tests/run_m0.py) — local session injection and CLI.
- [`tests/run_m1.py`](tests/run_m1.py) — local toolset, store, awaits, cancel, opens.
- [`tests/run_m2.py`](tests/run_m2.py) — two-host pairing, signed transport, outbox, cancellation,
  fan-out cross-host thread fetch (set `H2_M2_TLS=1` for HTTPS).
- [`tests/run_m3.py`](tests/run_m3.py) — async completion wakes, consumed semantics, restart
  durability, CLI no-wake.
- [`tests/run_m4.py`](tests/run_m4.py) — fan-out, shared thread log, thread turn cap, trace depth
  guard.

All probes must use temporary directories only; never point them at a real
`HERMES_HOME`.

## Limitations

- Hermes-only plugin; it does not implement A2A, agent cards, or a task
  protocol.
- Messages carry text bodies; file/artifact parts are not implemented. Refer
  to files by path or URL in the body if needed.
- H2 reuses private gateway internals for session delivery and wakes; it is
  not a stable public plugin API contract yet.
- Desktop/mobile visual polish (custom H2 bubbles, deep links, pending-pair
  lists, session filters) is not implemented; H2 messages appear as attributed
  blocks in normal sessions and approvals use the standard approval cards.
- Pending pair requests are not proactively notified; use `h2_pending_pairs`
  or `hermes h2 pending`.
- Remote thread sends fail closed when the thread-home host is unreachable.
- Completion notifications wake sessions asynchronously; repeated autonomous
  send/receive chains are bounded by trace depth and thread turn caps.

## Migrating from A2A

If you are moving from A2A, see [docs/A2A_MIGRATION.md](docs/A2A_MIGRATION.md) for a mapping between
A2A concepts and H2 and for migration steps. H2 does not depend on A2A; the
bundled A2A plugin can remain disabled or unused.

## License

MIT. See [LICENSE](LICENSE).

# Migrating from A2A to H2

This guide maps common A2A concepts to H2 and outlines how to move a Hermes
setup from A2A to H2. H2 is an independent Hermes-only plugin and does not
depend on A2A. Existing A2A transcripts can remain as history, and the bundled
A2A plugin can be disabled or left unused.

## Concept mapping

| A2A responsibility | H2 equivalent | Notes |
| --- | --- | --- |
| Agent cards / discovery | Signed `GET /h2/v1/identity`, `h2_pair`, `h2_peers`, `h2_list(host=...)` | No agent cards by design; pairing is discovery plus host-wide consent. |
| Send / request-reply | `h2_send` returns a handle; `h2_await`, `h2_await_many`, `h2_status`, `h2_cancel` | Explicit targets only; process-like states. |
| Task lifecycle / streaming | Handle states plus completion wake and remote push | No task protocol; replies correlate through thread/reply/trace. |
| Auth / trust / allowlist | Ed25519 host identity, signed requests, host-wide pairing, revocation, audit | TLS optional but supported; unknown hosts rejected at the transport edge. |
| Context / conversations | `thread_id`, thin thread shared log on a home host, `refs`, `trace` | Bounded paged `h2_thread`; no room or membership system. |
| Fan-out / fan-in | `h2_send(to=[...])` group handle, `h2_await(mode=all|any)`, `h2_await_many` | One aggregate completion notification per fan-out message. |
| Artifacts / files | Gap: H2 carries text bodies only | Reference files by path or URL in the body if needed. |
| Persisted A2A sessions | Existing `source=a2a` transcripts retained | No task-store migration. |

## Moving off A2A configuration

If you plan to use H2 only, adjust the A2A-specific settings as follows:

- Remove or disable `platforms.a2a` and `a2a_agents` in
  `~/.hermes/config.yaml` when A2A is no longer needed.
- Remove `a2a` and `hermes-a2a` entries from `platform_toolsets`,
  `known_plugin_toolsets`, and `known_builtin_toolsets` if you do not want A2A
  tools offered.
- Remove `A2A_HOST`, `A2A_AGENT_NAME`, `A2A_PUBLIC_URL`, `A2A_TRUSTED_PEERS`,
  and `A2A_PEER_TOKENS` from `~/.hermes/.env` if A2A is no longer used.
- Disable the A2A platform plugin when not in use
  (`hermes plugins disable a2a-platform`).
- Confirm port 9900 is no longer listening and new sessions no longer expose
  `a2a_*` tools. Existing `source=a2a` sessions remain readable history.

These changes are optional if you keep A2A for other workflows; H2 does not
require them to be removed. Keep `message_agent` and `hermes peer` untouched;
they are separate features.

## Pair hosts over H2

Pairing is agent-assisted: it is enough to ask Hermes to pair with the other
host. The agent calls the H2 pairing tools, shows the host fingerprint and
advertised agents in a standard approval card, exchanges keys/config
automatically after approval, and writes the peer record. No private keys or
tokens need to be copied into config files by hand.

1. On each host configure H2 under `plugins.entries.h2.settings`:
   `host_name`, `listen_host` (LAN/Tailscale IP or `0.0.0.0`), `listen_port`
   (default 9950), and `public_url`. Optionally configure `tls_cert` and
   `tls_key` to serve HTTPS.
2. Ask one Hermes agent to pair with the other host, for example:

   > Pair with peer-host over H2 at `http://peer-host.example.lan:9950`.

   The agent calls `h2_pair(host, url)` and prompts you to approve the
   peer's identity fingerprint and advertised agents. On the other host, the
   request appears in `h2_pending_pairs`; ask that Hermes agent to review and
   accept it (`h2_pair_accept`) or deny it (`h2_pair_deny`), which also
   prompts that user. Both sides write the peer record after approval.
3. Alternatively, use the CLI equivalents:

   ```bash
   hermes h2 pair peer-host --url http://peer-host.example.lan:9950
   hermes h2 pending
   hermes h2 accept peer-host
   ```

4. Verify with `hermes h2 peers` (or `h2_peers`) on both sides.
5. Discover sessions with `hermes h2 list --host peer-host` (or
   `h2_list(host="peer-host")`) and send using explicit addresses:
   `hermes h2 send <session-id>` or `hermes h2 send <peer-host>/<session-id>`.
   Fan-out accepts repeated `--to`.

Pairing is host-wide and grants teammate trust only; normal Hermes approvals
and safety guards still apply to H2-triggered turns. To revoke a peer, ask
Hermes to unpair (`h2_unpair`) or run `hermes h2 unpair <host>`.

## Prompt roster

New sessions of a paired host receive an `H2-paired peers` system-prompt
section:

```text
H2-paired peers:
- peer-host (agents: default)

Prefer H2 for peers that are H2-paired. Use the H2 toolset for session messaging, discovery, threads, and pairing.
```

Existing sessions keep their original frozen prompt; changes to pairing appear
in newly created sessions.

See also [README.md](../README.md) and [AGENTS.md](../AGENTS.md).

# Tests

The probes in this directory exercise the real plugin inside temporary Hermes
gateway daemons. They use a scripted fake loopback OpenAI-compatible model
server; no real model API calls or API tokens are used.

## Requirements

- A Hermes Agent checkout containing its gateway test fixtures.
- Set `H2_HERMES_REPO` to that checkout. If unset, tests look in
  `$HERMES_HOME/hermes-agent`.
- Optionally set `H2_TEST_PYTHON` to a Python interpreter with Hermes test
  dependencies. If unset, `sys.executable` is used.

Example:

```bash
H2_HERMES_REPO=/path/to/hermes-agent \
H2_TEST_PYTHON=/path/to/hermes-test-venv/bin/python \
  python tests/run_m2.py
```

Set `H2_M2_TLS=1` to run the two-host probe over HTTPS with a generated
self-signed certificate.

## Probes

| Probe | Coverage |
| --- | --- |
| [`run_m0.py`](run_m0.py) | Local session injection, cold/busy sessions, CLI wait/status. |
| [`run_m1.py`](run_m1.py) | Local toolset: open/send/await/await_many/read/thread/list/cancel/idempotency/steer/interrupt. |
| [`run_m2.py`](run_m2.py) | Two hosts: signed pairing, TLS option, cross-host messaging, remote list/open, cancel, fan-out + remote thread fetch, async push, push-failure fallback, offline retry, unpair. |
| [`run_m3.py`](run_m3.py) | Local async wake, await-consume suppression, await-timeout wake, CLI no-wake, restart durability. |
| [`run_m4.py`](run_m4.py) | Local fan-out group handle, thread log reads, thread turn cap, trace depth cap. |

All probes create temporary `HERMES_HOME` directories and never touch the real
`~/.hermes`. The fake model lives in each fixture file.

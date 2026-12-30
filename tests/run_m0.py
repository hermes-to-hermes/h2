"""Run the H2 M0 plugin probe (temp HERMES_HOME; no real sessions touched)."""
import os
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent


def main() -> int:
    import tempfile

    # Use the Hermes test interpreter (pytest + websockets) when pointed at one.
    python = os.environ.get("H2_TEST_PYTHON") or sys.executable
    with tempfile.TemporaryDirectory(prefix="h2-m0-") as tmp:
        result = subprocess.run(
            [python, str(HERE / "fixtures/h2_spike_peer.py"), tmp],
            cwd=HERE,
            check=False,
        )
    return result.returncode


if __name__ == "__main__":
    raise SystemExit(main())

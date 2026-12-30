"""Run the H2 M4 fan-out / thin-thread / loop-guard probe (temp HERMES_HOME)."""
import os
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent


def main() -> int:
    import tempfile

    python = os.environ.get("H2_TEST_PYTHON") or sys.executable
    with tempfile.TemporaryDirectory(prefix="h2-m4-") as tmp:
        return subprocess.run(
            [python, str(HERE / "fixtures/h2_m4_threads_peer.py"), tmp],
            cwd=HERE,
            check=False,
        ).returncode


if __name__ == "__main__":
    raise SystemExit(main())

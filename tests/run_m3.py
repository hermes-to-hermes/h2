"""Run the H2 M3 async-notification probe (temp HERMES_HOME)."""
import os
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent


def main() -> int:
    import tempfile

    python = os.environ.get("H2_TEST_PYTHON") or sys.executable
    with tempfile.TemporaryDirectory(prefix="h2-m3-") as tmp:
        return subprocess.run(
            [python, str(HERE / "fixtures/h2_m3_async_peer.py"), tmp],
            cwd=HERE,
            check=False,
        ).returncode


if __name__ == "__main__":
    raise SystemExit(main())

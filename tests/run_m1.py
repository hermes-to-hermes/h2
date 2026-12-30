"""Run the H2 M1 toolset probe (temp HERMES_HOME; no real sessions touched)."""
import os
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent


def main() -> int:
    import tempfile

    python = os.environ.get("H2_TEST_PYTHON") or sys.executable
    with tempfile.TemporaryDirectory(prefix="h2-m1-") as tmp:
        return subprocess.run(
            [python, str(HERE / "fixtures/h2_m1_tools_peer.py"), tmp],
            cwd=HERE,
            check=False,
        ).returncode


if __name__ == "__main__":
    raise SystemExit(main())

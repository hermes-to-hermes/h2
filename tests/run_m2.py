"""Run the H2 M2 cross-host probe (two temp HERMES_HOMEs; HTTP or TLS)."""
import os
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent


def main() -> int:
    import tempfile

    python = os.environ.get("H2_TEST_PYTHON") or sys.executable
    with tempfile.TemporaryDirectory(prefix="h2-m2-") as tmp:
        return subprocess.run(
            [python, str(HERE / "fixtures/h2_m2_crosshost_peer.py"), tmp],
            cwd=HERE,
            check=False,
        ).returncode


if __name__ == "__main__":
    raise SystemExit(main())

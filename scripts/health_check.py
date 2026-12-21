"""Is the recorder actually recording right now?

A recorder that stops quietly is worse than one that never ran, because the
gap is only discovered when someone goes looking. This answers the question in
one command and exits non-zero when something is wrong, so it can be wired to
a schedule or a shell prompt.

    python scripts/health_check.py
    python scripts/health_check.py --max-age 120
"""

from __future__ import annotations

import argparse
import subprocess
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from mdr.ch import connect  # noqa: E402
from mdr.config import load_config  # noqa: E402

LABEL = "com.hadivarp.mdrec"


def shell(command: list[str]) -> tuple[int, str]:
    try:
        done = subprocess.run(command, capture_output=True, text=True, timeout=20)
        return done.returncode, (done.stdout + done.stderr).strip()
    except Exception as exc:
        return 1, str(exc)


def main() -> None:
    parser = argparse.ArgumentParser(description="Check the recorder is alive.")
    parser.add_argument("--max-age", type=float, default=120.0,
                        help="seconds since the last recorded row before this is a failure")
    args = parser.parse_args()

    cfg = load_config()
    problems: list[str] = []
    lines: list[str] = []

    code, _ = shell(["docker", "info"])
    docker_up = code == 0
    lines.append(f"docker daemon        {'up' if docker_up else 'DOWN'}")
    if not docker_up:
        problems.append("Docker is not running, so ClickHouse is unreachable")

    container = "(unknown)"
    if docker_up:
        _, container = shell(
            ["docker", "ps", "--filter", "name=mdr-clickhouse", "--format", "{{.Status}}"]
        )
        container = container or "NOT RUNNING"
        lines.append(f"clickhouse container {container}")
        if "Up" not in container:
            problems.append("the ClickHouse container is not running")

    code, out = shell(["launchctl", "print", f"gui/{__import__('os').getuid()}/{LABEL}"])
    if code == 0:
        state = next((l.strip() for l in out.splitlines() if l.strip().startswith("state =")), "?")
        pid = next((l.strip() for l in out.splitlines() if l.strip().startswith("pid =")), "no pid")
        lines.append(f"launchd service      {state}, {pid}")
        if "running" not in state:
            problems.append(f"the launchd service is not running ({state})")
    else:
        lines.append("launchd service      not installed")
        code, out = shell(["pgrep", "-f", "mdr.recorder"])
        if code == 0:
            lines.append("recorder process     running (started by hand, unsupervised)")
        else:
            problems.append("no recorder is running and no service is installed")

    spool = Path(cfg.writer.spool_dir).expanduser()
    pending = len(list(spool.glob("*.json"))) if spool.exists() else 0
    lines.append(f"spool backlog        {pending} batches")
    if pending:
        lines.append("                     (data is safe on disk; it replays when the "
                     "database returns)")

    if docker_up and "Up" in container:
        try:
            client = connect(cfg)
            rows = client.query(
                f"SELECT exchange, (now64(3) - toDateTime64(max(recv_ns) / 1e9, 3)) "
                f"FROM {cfg.clickhouse.database}.raw_messages GROUP BY exchange ORDER BY exchange"
            ).result_rows
            if not rows:
                problems.append("no rows have ever been recorded")
            for exchange, age in rows:
                age_s = float(age)
                flag = "" if age_s <= args.max_age else "  <-- STALE"
                lines.append(f"last row {exchange:<12} {age_s:7.1f}s ago{flag}")
                if age_s > args.max_age:
                    problems.append(
                        f"{exchange} has recorded nothing for {age_s:.0f}s "
                        f"(threshold {args.max_age:.0f}s)"
                    )
        except Exception as exc:
            problems.append(f"could not query ClickHouse: {exc}")

    print(f"market-data-recorder health at {time.strftime('%Y-%m-%d %H:%M:%S')}")
    for line in lines:
        print(f"  {line}")

    if problems:
        print("\nNOT RECORDING:")
        for problem in problems:
            print(f"  - {problem}")
        sys.exit(1)
    print("\nrecording normally")


if __name__ == "__main__":
    main()

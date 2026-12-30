"""Call the installed entry point directly; neither uv nor setup belongs in the timing."""

import os
import sys
from pathlib import Path


def invocation(
    target: str, paths: list[Path], output: Path, database: str
) -> tuple[list[str], dict[str, str]]:
    command = [str(Path(sys.executable).with_name("discogskit"))]
    env = {
        k: v
        for k, v in os.environ.items()
        if not k.startswith(("AWS_", "DISCOGSKIT_BENCH_")) and k != "DATABASE_URL"
    }
    if target in ("jsonl", "parquet"):
        command.extend(
            ["convert", "--format", target, "--no-progress", "--output", str(output)]
        )
    else:
        command.extend(["load", "--no-progress"])
        env["DATABASE_URL"] = database
    command.extend(map(str, paths))
    return command, env

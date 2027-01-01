"""Runs commands of the team's dbt and of the runtime image, each with the
environment a Job's pod gives it."""
import json
import logging
import os
import subprocess
import uuid
from collections.abc import Mapping, Sequence
from pathlib import Path

logger = logging.getLogger(__name__)

DBT_PROJECT = Path(__file__).parent / "dbt-project"
# The folder of the table whose place the project names. Each run of the test has
# its own: Trino creates no table in a folder that holds files, and a run that
# was stopped leaves its files behind.
_NAMED_PLACE = "s3://continuo/trino-seed-load/i_located_" + uuid.uuid4().hex
_RESULT_BEGIN, _RESULT_END = "===CONTINUO_VALIDATION_RESULT_BEGIN===", "===CONTINUO_VALIDATION_RESULT_END==="


class CommandFailed(Exception):
    pass


def dbt(command: Sequence[str], folder: Path, env: Mapping[str, str] | None = None) -> None:
    """Run a command of the team's dbt image in the image's project, which it
    only reads: dbt writes its target and its log under folder."""
    _run(command, {"PATH": f"/opt/team/bin:{os.environ['PATH']}", "DBT_TARGET_PATH": str(folder / "target"),
                   "DBT_LOG_PATH": str(folder / "log"), "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
                   "NAMED_PLACE": _NAMED_PLACE, **(env or {})}, DBT_PROJECT)


def runtime(command: Sequence[str], env: Mapping[str, str]) -> dict:
    """Run a command of the runtime image and return its result block, {} when it
    prints none."""
    return _block(_run(["continuo-runtime", *command], env, Path("/app")))


def runtime_python(script: Path, *arguments: str) -> str:
    """Run a script with the Python of the runtime image and return what it prints."""
    return _run(["/usr/local/bin/python3", str(script), *arguments], {}, Path("/app"))


def _run(command: Sequence[str], env: Mapping[str, str], folder: Path) -> str:
    done = subprocess.run(command, cwd=folder, env={**os.environ, **env}, capture_output=True, text=True, check=False)
    if done.returncode:
        logger.info("%s exited %d:\n%s%s", " ".join(command), done.returncode, done.stdout, done.stderr)
        raise CommandFailed(_block(done.stdout).get("message") or (done.stdout + done.stderr)[-2000:])
    return done.stdout


def _block(output: str) -> dict:
    """The result block the runtime or continuo-dbt printed in output, {} when it
    holds none."""
    if _RESULT_BEGIN not in output:
        return {}
    return json.loads(output.split(_RESULT_BEGIN)[1].split(_RESULT_END)[0])

"""Manifest filtering and S3 upload logic."""
import json
import logging
import os
import shutil
import subprocess
import sys
import tarfile

import boto3

from dbt_upload.paths import build_dir

logger = logging.getLogger(__name__)


def filter_manifest(project_dir: str) -> None:
    """Keep only the node kinds topology-controller reads.

    Retains model, seed, snapshot, test and operation nodes and drops
    local_stub-tagged ones; every other manifest entry (sources, analyses)
    never reaches a topology node. Tests are kept because topology-controller
    emits a dbt-test node for each test of a tracked model, and the seeded
    baseline must carry the same nodes the release candidate does — otherwise
    every test node reads as newly changed against a test-less baseline.
    Operations are kept because each project hook is an operation node that
    topology-controller hashes into the nodes that run with it, so dropping
    them would give the baseline other hashes than the release candidate. The
    fine-grained tracking (a test only counts when its model is tracked, a node
    needs an owner, and a model or snapshot with no schedule tag becomes a
    dormant node) still happens downstream in the parser; this is only the
    coarse resource-type gate. The manifest is the one in the project's build
    directory.
    """
    manifest_path = os.path.join(build_dir(project_dir), "manifest.json")
    with open(manifest_path) as f:
        manifest = json.load(f)

    manifest["nodes"] = {
        k: v
        for k, v in manifest["nodes"].items()
        if v.get("resource_type") in ("model", "seed", "snapshot", "test", "operation")
        and "local_stub" not in v.get("tags", [])
    }

    with open(manifest_path, "w") as f:
        json.dump(manifest, f)


def upload_manifest(
    s3_client,
    project_dir: str,
    env: str,
    bucket: str,
    release_id: str = "",
) -> bool:
    """Upload the manifest in the project's build directory to S3 at the
    canonical key. Returns True on success.

    Writes to <project_name>/<release_id>/manifest.json — the same path that
    release-controller's Go CanonicalManifestKey function constructs. The
    release_id already namespaces the path, so no version suffix is needed.

    Raises ValueError if release_id is empty.
    """
    if not release_id:
        raise ValueError("release_id is required")

    project_name = os.path.basename(project_dir)
    manifest_path = os.path.join(build_dir(project_dir), "manifest.json")

    if not os.path.exists(manifest_path):
        logger.error("manifest.json not found at %s", manifest_path)
        return False

    key = f"{project_name}/{release_id}/manifest.json"
    try:
        s3_client.upload_file(manifest_path, bucket, key)
    except Exception:
        logger.exception("S3 upload failed for %s", project_name)
        return False
    logger.info("Uploaded %s -> s3://%s/%s", project_name, bucket, key)
    return True


# The compile Job's outputs step (s3-sidecar's compiled_code.py), which the
# image copies from the s3-sidecar image. It writes each node's compiled code
# into one archive, one member per node named as a compile Job's object is.
COMPILED_CODE_SCRIPT = "/compiled_code.py"

# How long the outputs step may run for one project.
COMPILED_CODE_TIMEOUT_SECONDS = 600


def upload_compiled_code(s3_client, project_dir: str, bucket: str, release_id: str) -> bool:
    """Store each node's compiled code of the project's filtered manifest at
    <project>/<release_id>/compiled/<unique_id>.sql (.py for a Python model),
    beside its manifest, where a compile Job's outputs are stored: the compile
    Job's own outputs step writes the archive, and each member is stored as an
    object of its own, as execution-controller stores it. A validation Job
    reads a node's compiled SQL from there, so a release built on this
    baseline can validate a node of this project. Returns True on success.
    """
    project_name = os.path.basename(project_dir)
    archive = os.path.join(build_dir(project_dir), "compiled-code.tar")
    env = {
        **os.environ,
        "COMPILE_MANIFEST_PATH": os.path.join(build_dir(project_dir), "manifest.json"),
        "COMPILED_CODE_ARCHIVE": archive,
    }
    try:
        result = subprocess.run(
            [sys.executable, COMPILED_CODE_SCRIPT], env=env, capture_output=True, text=True,
            timeout=COMPILED_CODE_TIMEOUT_SECONDS, check=False,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        logger.error("Writing the compiled code of %s failed: %s", project_name, exc)
        return False
    if result.returncode != 0:
        logger.error("Writing the compiled code of %s failed (exit %d): %s",
                     project_name, result.returncode, (result.stderr or "").strip())
        return False
    prefix = f"{project_name}/{release_id}/compiled/"
    try:
        with tarfile.open(archive, mode="r:") as tf:
            for member in tf.getmembers():
                body = tf.extractfile(member)
                if not member.isfile() or body is None:
                    raise ValueError(f"member {member.name!r} of {archive} is no file")
                s3_client.put_object(Bucket=bucket, Key=prefix + member.name, Body=body.read())
    except Exception:
        logger.exception("Storing the compiled code of %s failed", project_name)
        return False
    logger.info("Stored the compiled code of %s -> s3://%s/%s", project_name, bucket, prefix)
    return True


COMPILE_EXTRAS_SCRIPT = "/compile_extras.py"

# How long compile_extras.py may run for one project. It reads the manifest and
# hashes the project's seed files, which takes seconds; a script still running
# after this is stuck, and the project is failed instead of waited on.
COMPILE_EXTRAS_TIMEOUT_SECONDS = 600

# The options of env that take the next word as their argument.
_ENV_OPTIONS_WITH_ARGUMENT = frozenset({"-u", "--unset", "-C", "--chdir", "-P"})


def dbt_interpreter() -> str:
    """The Python that runs dbt: the interpreter named by the shebang of the
    `dbt` console script on PATH (the program `env` runs when the shebang goes
    through it, past env's options, with the argument of `-u`, `-C` and `-P`,
    and its `NAME=value` settings).

    compile_extras.py reads the installed dbt versions and PyYAML, which live
    with dbt and not in this package's environment. Raises RuntimeError when
    no `dbt` is on PATH, its first line is not a shebang, or the program it
    names is not a Python interpreter (its file name does not start with
    `python`).
    """
    dbt = shutil.which("dbt")
    if dbt is None:
        raise RuntimeError("no dbt executable on PATH")
    with open(dbt, "rb") as f:
        first_line = f.readline().decode("utf-8", errors="replace").strip()
    if not first_line.startswith("#!"):
        raise RuntimeError(f"{dbt} has no shebang line")
    words = first_line[2:].split()
    if words and os.path.basename(words[0]) == "env":
        words = words[1:]
        while words and (words[0].startswith("-") or "=" in words[0]):
            words = words[2:] if words[0] in _ENV_OPTIONS_WITH_ARGUMENT else words[1:]
    if not words:
        raise RuntimeError(f"{dbt} has an empty shebang line")
    if not os.path.basename(words[0]).startswith("python"):
        raise RuntimeError(
            f"{dbt}'s shebang {first_line!r} runs {words[0]!r}, which is not a Python interpreter: "
            "compile_extras.py must run with the Python that runs dbt")
    return words[0]


def write_compile_extras(project_dir: str, release_id: str) -> str:
    """Write compile-extras.json into a compiled project's build directory and
    return its path.

    Runs compile_extras.py with the interpreter that runs dbt, over the
    manifest in the project's build directory and its dbt project directory, for at most
    COMPILE_EXTRAS_TIMEOUT_SECONDS, and logs what it wrote to stderr at INFO.
    Raises subprocess.CalledProcessError when the script fails and
    subprocess.TimeoutExpired when it runs past its timeout.
    """
    project_name = os.path.basename(project_dir)
    target_dir = build_dir(project_dir)
    out = os.path.join(target_dir, "compile-extras.json")
    result = subprocess.run(
        [
            dbt_interpreter(), COMPILE_EXTRAS_SCRIPT,
            "--manifest", os.path.join(target_dir, "manifest.json"),
            "--project-dir", project_dir,
            "--project", project_name,
            "--release-id", release_id,
            "--out", out,
        ],
        check=True,
        capture_output=True,
        text=True,
        timeout=COMPILE_EXTRAS_TIMEOUT_SECONDS,
    )
    if result.stderr and result.stderr.strip():
        logger.info("compile_extras.py for %s: %s", project_name, result.stderr.strip())
    return out


def upload_compile_extras(s3_client, project_dir: str, bucket: str, release_id: str) -> bool:
    """Upload the compile-extras.json in the project's build directory to
    <project_name>/<release_id>/compile-extras.json, beside the manifest, where
    topology-controller reads it. Returns True on success."""
    project_name = os.path.basename(project_dir)
    extras_path = os.path.join(build_dir(project_dir), "compile-extras.json")
    key = f"{project_name}/{release_id}/compile-extras.json"
    try:
        s3_client.upload_file(extras_path, bucket, key)
    except Exception:
        logger.exception("S3 upload of compile extras failed for %s", project_name)
        return False
    logger.info("Uploaded %s compile extras -> s3://%s/%s", project_name, bucket, key)
    return True


def upload_projects(
    project_dirs: list[str], target_config: dict, release_id: str = ""
) -> tuple[list[str], list[str]]:
    """Filter and upload manifests for each project directory, each with its
    compile extras.

    Manifests are uploaded to the canonical per-release key
    <project_name>/<release_id>/manifest.json, each node's compiled code beside
    it under compiled/ (upload_compiled_code), and the compile-extras.json
    written from each one beside it. A project whose manifest or compile
    extras cannot be written or uploaded is failed. release_id must be
    non-empty; upload_manifest raises ValueError otherwise.

    Returns (succeeded_dirs, failed_dirs).
    """
    s3_client = boto3.client(
        "s3",
        endpoint_url=target_config["endpoint_url"],
        aws_access_key_id=target_config["access_key_id"],
        aws_secret_access_key=target_config["secret_access_key"],
        region_name=target_config["region"],
    )

    bucket = target_config["bucket"]

    succeeded: list[str] = []
    failed: list[str] = []

    for project_dir in project_dirs:
        project_name = os.path.basename(project_dir)
        logger.info("Uploading %s", project_name)

        try:
            filter_manifest(project_dir)
        except FileNotFoundError:
            logger.error("No compiled manifest for %s", project_name)
            failed.append(project_dir)
            continue

        if not upload_manifest(
            s3_client, project_dir, target_config.get("env", ""), bucket,
            release_id=release_id,
        ):
            failed.append(project_dir)
            continue

        if not upload_compiled_code(s3_client, project_dir, bucket, release_id):
            failed.append(project_dir)
            continue

        try:
            write_compile_extras(project_dir, release_id)
        except subprocess.TimeoutExpired as exc:
            logger.error("Writing compile extras for %s timed out after %ss", project_name, exc.timeout)
            failed.append(project_dir)
            continue
        except (OSError, RuntimeError, subprocess.CalledProcessError) as exc:
            stderr = getattr(exc, "stderr", None) or ""
            logger.error("Writing compile extras failed for %s: %s %s", project_name, exc, stderr.strip())
            failed.append(project_dir)
            continue

        if upload_compile_extras(s3_client, project_dir, bucket, release_id):
            succeeded.append(project_dir)
        else:
            failed.append(project_dir)

    return succeeded, failed

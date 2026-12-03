"""Integration tests that pin the compile Job's parse-export leg against a
REAL dbt (not mocks). These tests exist to empirically prove the assumptions
that execution-controller's compile Job (adapters/k8s/compile_job.go) and the
s3-sidecar's parse_rehearsal_check.py hard-code. In each context the Job runs
the project's parse command twice as a plain command, with dbt's target path in
the same scratch folder (DBT_TARGET_PATH): the export, and the rehearsal, which
also writes dbt's whole debug log to one file (DBT_LOG_PATH,
DBT_LOG_LEVEL_FILE=debug, DBT_LOG_FILE_MAX_BYTES=0).
The check then reads that log for three markers:

  1. A second `dbt parse` into the same target path, with an unchanged env,
     hits the partial-parse cache: its log holds "skipping partial parsing"
     and neither "Unable to do partial parsing" (env-invalidation marker,
     exit 42) nor "Partial parsing not enabled" (disabled-project marker,
     exit 43).
  2. An env_var() read at parse time that changes between the two runs (the
     real-world case: DBT_TARGET_SCHEMA differing between the compile pod's
     prod and candidate rehearsal legs) invalidates the cache and DOES log
     "Unable to do partial parsing" on the second run.
  3. A project with partial parsing disabled (flags.partial_parse: false)
     logs "Partial parsing not enabled" (a debug line) on the second run, even
     though it does NOT log "Unable to do partial parsing": the two markers
     detect two distinct conditions and neither one covers the other.
  4. The DEPLOYED s3-sidecar scripts (/compile_uploader.py, /parse_cache_fetcher.py)
     round-trip a partial_parse.msgpack byte-for-byte through S3.

Each of the first three runs the DEPLOYED /parse_rehearsal_check.py over what
dbt wrote. If any of these fail against the pinned dbt version
(dbt-core==1.12.0b1, dbt-postgres==1.10.0), the check's markers are wrong and
must be corrected: this suite is the empirical source of truth for them, not
the other way around.

dbt writes partial_parse.msgpack unconditionally on every successful parse,
whatever the partial_parse flag says: the flag only suppresses *reading* an
existing cache, never *writing* one. The disabled-project signal is the
debug-level "Partial parsing not enabled" log line of the second run, which
tests 1 and 3 below pin.

Run inside the dbt-compile-and-load image (bakes the pinned dbt + the
deployed s3-sidecar scripts at /compile_uploader.py, /parse_cache_fetcher.py,
/parse_rehearsal_check.py, and the shared macros at /project/macros):

  docker run --rm -v $(pwd)/dbt:/app -w /app --network <net> \
    -e AWS_ACCESS_KEY_ID=minioadmin -e AWS_SECRET_ACCESS_KEY=minioadmin \
    -e AWS_DEFAULT_REGION=us-east-1 -e S3_ENDPOINT_URL=http://<minio>:9000 \
    -e S3_BUCKET=continuo -e S3_ENV=local \
    <dbt-compile-and-load image> uv run --with pytest pytest tests/test_parse_rehearsal.py -v -m integration
"""
import os
import shutil
import subprocess
import sys

import boto3
import pytest

PARTIAL_PARSE_MARKER = "Unable to do partial parsing"
DISABLED_PARSE_MARKER = "Partial parsing not enabled"
CLEAN_HIT_MARKER = "skipping partial parsing"

PROJECT_FIXTURE_DIR = "/app/projects/service-1"
# Baked into every dbt project image (dbt-base's Dockerfile COPYs macros/ here);
# dbt-compile-and-load inherits FROM dbt-base so this path exists even though
# its own WORKDIR is /app. Copying from here (not from a live-mounted
# dbt/base/macros path) means the fixture project picks up the exact macro
# content the real project images ship, including generate_schema_name's
# DBT_TARGET_SCHEMA env_var() read.
BASE_MACROS_DIR = "/project/macros"

S3_ENDPOINT = os.getenv("S3_ENDPOINT_URL", "http://minio:9000")
S3_BUCKET = os.getenv("S3_BUCKET", "continuo")


def _fixture_project(tmp_path):
    """Copy the service-1 fixture project + the real generate_schema_name
    macro into an isolated tmp dir, replicating the production project layout
    (dbt_project.yml/profiles.yml/models/seeds from the project image, macros/
    from the base image) without mutating the shared fixture under
    /app/projects."""
    project_dir = tmp_path / "project"
    shutil.copytree(PROJECT_FIXTURE_DIR, project_dir, ignore=shutil.ignore_patterns("target"))
    shutil.copytree(BASE_MACROS_DIR, project_dir / "macros")
    return project_dir


def _run_parse(project_dir, target_path, env, log_path=None):
    """Runs `dbt parse` as the compile Job does: a plain command whose target
    path is in DBT_TARGET_PATH, and, for the rehearsal (log_path set), whose
    debug log goes to a file in DBT_LOG_PATH."""
    env = dict(env, DBT_TARGET_PATH=str(target_path))
    if log_path is not None:
        env.update(DBT_LOG_PATH=str(log_path), DBT_LOG_LEVEL_FILE="debug", DBT_LOG_FILE_MAX_BYTES="0")
    return subprocess.run(
        ["dbt", "parse", "--profiles-dir", "."],
        cwd=str(project_dir),
        capture_output=True,
        text=True,
        env=env,
    )


def _check(target_path, log_path, context="prod"):
    """Runs the DEPLOYED /parse_rehearsal_check.py over what the two parses wrote."""
    return subprocess.run(
        [sys.executable, "/parse_rehearsal_check.py"],
        capture_output=True,
        text=True,
        env={
            **os.environ,
            "PARSE_CONTEXT": context,
            "PARSE_CACHE_PATH": str(target_path / "partial_parse.msgpack"),
            "PARSE_REHEARSAL_LOG": str(log_path / "dbt.log"),
        },
    )


def _base_env():
    env = dict(os.environ)
    env.setdefault("POSTGRES_HOST", "postgres")
    env.setdefault("POSTGRES_PORT", "5432")
    env.setdefault("POSTGRES_DB", "continuo_dbt")
    env.setdefault("POSTGRES_USER", "continuo_svc")
    env.setdefault("POSTGRES_PASSWORD", "continuo")
    # Parse-time env_var() reads must resolve; the values themselves are
    # irrelevant since `dbt parse` never opens a connection.
    return env


@pytest.mark.integration
def test_second_parse_hits_cache(tmp_path):
    """Pins invariant 1: a same-env second `dbt parse` into the same target
    path hits the partial-parse cache written by the first run, and the check
    passes: neither the env-invalidation marker nor the disabled-project marker
    shows in the rehearsal's debug log, and the clean-hit marker does."""
    project_dir = _fixture_project(tmp_path)
    target = tmp_path / "target"
    log_dir = tmp_path / "rehearsal-log"
    env = _base_env()

    run1 = _run_parse(project_dir, target, env)
    assert run1.returncode == 0, f"run1 dbt parse failed:\nstdout={run1.stdout}\nstderr={run1.stderr}"
    assert (target / "partial_parse.msgpack").exists(), (
        "run1 did not write partial_parse.msgpack in DBT_TARGET_PATH: either dbt no longer reads the "
        "variable or the fixture project setup is wrong"
    )

    run2 = _run_parse(project_dir, target, env, log_path=log_dir)
    assert run2.returncode == 0, f"run2 dbt parse failed:\nstdout={run2.stdout}\nstderr={run2.stderr}"
    log = (log_dir / "dbt.log").read_text()
    assert PARTIAL_PARSE_MARKER not in log, f"run2 re-parsed with an unchanged env:\n{log}"
    assert DISABLED_PARSE_MARKER not in log, (
        f"run2 logged the disabled-partial-parse marker with partial parsing enabled; setting "
        f"DBT_LOG_PATH and DBT_LOG_LEVEL_FILE only on run2 must not itself invalidate the cache:\n{log}"
    )
    assert CLEAN_HIT_MARKER in log, (
        f"run2's debug log holds no clean partial-parse-hit marker ({CLEAN_HIT_MARKER!r}), which the "
        f"check's exit 45 treats as an unrecognized state:\n{log}"
    )
    checked = _check(target, log_dir)
    assert checked.returncode == 0, f"the check refused a clean hit:\n{checked.stderr}"


@pytest.mark.integration
def test_env_change_invalidates_cache(tmp_path):
    """Pins invariant 2: changing DBT_TARGET_SCHEMA between two parses into the
    same target path (the real prod-vs-candidate rehearsal condition:
    generate_schema_name.sql reads it via env_var() at parse time) invalidates
    dbt's partial-parse cache, logs the marker the check reads, and the check
    exits 42."""
    project_dir = _fixture_project(tmp_path)
    target = tmp_path / "target"
    log_dir = tmp_path / "rehearsal-log"
    env = _base_env()

    run1 = _run_parse(project_dir, target, env)
    assert run1.returncode == 0, f"run1 dbt parse failed:\nstdout={run1.stdout}\nstderr={run1.stderr}"
    assert (target / "partial_parse.msgpack").exists()

    run2 = _run_parse(project_dir, target, dict(env, DBT_TARGET_SCHEMA="_candidate_x"), log_path=log_dir)
    # dbt still exits 0 even when it falls back to a full (non-partial) parse.
    assert run2.returncode == 0, f"run2 dbt parse failed:\nstdout={run2.stdout}\nstderr={run2.stderr}"
    log = (log_dir / "dbt.log").read_text()
    assert PARTIAL_PARSE_MARKER in log, (
        f"run2 (with DBT_TARGET_SCHEMA changed) did NOT log the partial-parse-miss marker; the "
        f"cache-invalidation assumption is WRONG:\n{log}"
    )
    checked = _check(target, log_dir, context="candidate")
    assert checked.returncode == 42, f"exit {checked.returncode}:\n{checked.stderr}"
    assert "continuo parse-rehearsal FAILED (candidate)" in checked.stderr


@pytest.mark.integration
def test_disabled_partial_parse_is_detected(tmp_path):
    """Pins invariant 3: a project with partial parsing disabled
    (flags.partial_parse: false in dbt_project.yml, the config-level
    equivalent of --no-partial-parse) logs the debug-level marker "Partial
    parsing not enabled" on run 2, but does NOT log "Unable to do partial
    parsing", proving the two markers are independent and the check must read
    both (exit 42 vs exit 43), since neither one covers the other."""
    project_dir = _fixture_project(tmp_path)
    with open(project_dir / "dbt_project.yml", "a") as f:
        f.write("\nflags:\n  partial_parse: false\n")
    target = tmp_path / "target"
    log_dir = tmp_path / "rehearsal-log"
    env = _base_env()

    run1 = _run_parse(project_dir, target, env)
    assert run1.returncode == 0, f"run1 dbt parse failed:\nstdout={run1.stdout}\nstderr={run1.stderr}"

    run2 = _run_parse(project_dir, target, env, log_path=log_dir)
    assert run2.returncode == 0, f"run2 dbt parse failed:\nstdout={run2.stdout}\nstderr={run2.stderr}"
    log = (log_dir / "dbt.log").read_text()
    assert DISABLED_PARSE_MARKER in log, (
        f"run2 (partial parsing disabled) did NOT log the disabled-project marker at debug level; "
        f"the exit-43 detection is WRONG:\n{log}"
    )
    assert PARTIAL_PARSE_MARKER not in log, (
        f"run2 (partial parsing disabled) also logged the env-invalidation marker, which would make "
        f"exit 42 and exit 43 indistinguishable by this marker alone:\n{log}"
    )
    checked = _check(target, log_dir)
    assert checked.returncode == 43, f"exit {checked.returncode}:\n{checked.stderr}"


@pytest.mark.integration
def test_fetcher_round_trip_through_deployed_script():
    """Pins invariant 3: the DEPLOYED /compile_uploader.py and
    /parse_cache_fetcher.py round-trip a partial_parse.msgpack byte-for-byte
    through real S3 (minio), and the fetcher's termination message is
    exactly "hydrated" on success."""
    s3 = boto3.client(
        "s3",
        endpoint_url=S3_ENDPOINT,
        aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID", "minioadmin"),
        aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY", "minioadmin"),
        region_name=os.getenv("AWS_DEFAULT_REGION", "us-east-1"),
    )
    try:
        s3.create_bucket(Bucket=S3_BUCKET)
    except s3.exceptions.BucketAlreadyOwnedByYou:
        pass
    except Exception:
        pass

    import tempfile
    with tempfile.TemporaryDirectory() as tmp:
        manifest_path = os.path.join(tmp, "manifest.json")
        with open(manifest_path, "w") as f:
            f.write('{"nodes": {}}')

        msgpack_bytes = b"\x81\xa4test\xa9partial_parse_payload_bytes_1234567890"
        local_msgpack = os.path.join(tmp, "partial_parse.msgpack")
        with open(local_msgpack, "wb") as f:
            f.write(msgpack_bytes)

        release_id = "test-rel-fetcher-roundtrip"
        manifest_key = f"service-1/{release_id}/manifest.json"
        parse_key = f"service-1/parse-cache/test-tag-fetcher/partial_parse.msgpack"
        parse_uri = f"s3://{S3_BUCKET}/{parse_key}"

        upload_env = {
            **os.environ,
            "COMPILE_MANIFEST_PATH": manifest_path,
            "MANIFEST_S3_URI": f"s3://{S3_BUCKET}/{manifest_key}",
            "PARSE_PROD_LOCAL_PATH": local_msgpack,
            "PARSE_PROD_S3_URI": parse_uri,
            "S3_ENDPOINT_URL": S3_ENDPOINT,
            "AWS_ACCESS_KEY_ID": os.getenv("AWS_ACCESS_KEY_ID", "minioadmin"),
            "AWS_SECRET_ACCESS_KEY": os.getenv("AWS_SECRET_ACCESS_KEY", "minioadmin"),
            "AWS_DEFAULT_REGION": os.getenv("AWS_DEFAULT_REGION", "us-east-1"),
        }
        uploaded = subprocess.run(
            [sys.executable, "/compile_uploader.py"], capture_output=True, text=True, env=upload_env,
        )
        assert uploaded.returncode == 0, f"compile_uploader failed:\n{uploaded.stderr}"

        dest = os.path.join(tmp, "hydrated_partial_parse.msgpack")
        term_log = os.path.join(tmp, "termination-log")
        fetch_env = {
            **os.environ,
            "PARSE_CACHE_S3_URI": parse_uri,
            "PARSE_CACHE_DEST": dest,
            "TERMINATION_LOG_PATH": term_log,
            "S3_ENDPOINT_URL": S3_ENDPOINT,
            "AWS_ACCESS_KEY_ID": os.getenv("AWS_ACCESS_KEY_ID", "minioadmin"),
            "AWS_SECRET_ACCESS_KEY": os.getenv("AWS_SECRET_ACCESS_KEY", "minioadmin"),
            "AWS_DEFAULT_REGION": os.getenv("AWS_DEFAULT_REGION", "us-east-1"),
        }
        fetched = subprocess.run(
            [sys.executable, "/parse_cache_fetcher.py"], capture_output=True, text=True, env=fetch_env,
        )
        assert fetched.returncode == 0, f"parse_cache_fetcher failed:\n{fetched.stderr}"

        with open(dest, "rb") as f:
            got_bytes = f.read()
        assert got_bytes == msgpack_bytes, "fetched msgpack bytes differ from the uploaded original"

        with open(term_log) as f:
            termination = f.read()
        assert termination == "hydrated", f"expected termination message 'hydrated', got {termination!r}"

"""
Tests for dbt manifest upload logic.

Integration tests (requiring minio) are marked with @pytest.mark.integration
and skipped by default. Run them inside the dbt-compile-and-load container:
  docker exec -e AWS_ACCESS_KEY_ID=minioadmin -e AWS_SECRET_ACCESS_KEY=minioadmin \
    -e AWS_DEFAULT_REGION=us-east-1 \
    -e S3_ENDPOINT_URL=http://minio:9000 -e S3_BUCKET=continuo -e S3_ENV=local \
    -e POSTGRES_HOST=postgres -e POSTGRES_PORT=5432 \
    -e POSTGRES_DB=continuo_dbt -e POSTGRES_USER=continuo_svc \
    -e POSTGRES_PASSWORD=continuo \
    dbt-compile-and-load uv run --with pytest pytest tests/test_upload.py -v -m integration
"""
import json
import os
import subprocess
import sys

import boto3
import pytest

from dbt_upload.paths import build_dir
from dbt_upload.upload import filter_manifest, upload_manifest

PROJECTS_DIR = "/app/projects"
S3_ENDPOINT = os.getenv("S3_ENDPOINT_URL", "http://minio:9000")
S3_BUCKET = os.getenv("S3_BUCKET", "continuo")
S3_ENV = os.getenv("S3_ENV", "local")


@pytest.fixture
def s3():
    client = boto3.client(
        "s3",
        endpoint_url=S3_ENDPOINT,
        aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID", "minioadmin"),
        aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY", "minioadmin"),
        region_name=os.getenv("AWS_DEFAULT_REGION", "us-east-1"),
    )
    try:
        client.create_bucket(Bucket=S3_BUCKET)
    except client.exceptions.BucketAlreadyOwnedByYou:
        pass
    except Exception:
        pass  # already exists / created by infra setup
    return client


# ---------------------------------------------------------------------------
# Unit tests (no minio required)
# ---------------------------------------------------------------------------


def test_filter_manifest_keeps_the_kinds_topology_controller_emits(tmp_path, build_root):
    """filter_manifest keeps model/seed/snapshot/test/operation and drops
    local_stub and every other kind. Tests must survive: topology-controller
    emits a dbt-test node per test of a tracked model, so a test-less baseline
    would make every test read as newly changed against the release candidate.
    Operations must survive: topology-controller hashes each project hook (an
    operation node) into the nodes that run with it.
    """
    project_dir = tmp_path / "svc"
    target = build_root / "svc"
    target.mkdir(parents=True)
    manifest = {
        "nodes": {
            "model.svc.m": {"resource_type": "model", "name": "m", "tags": []},
            "seed.svc.s": {"resource_type": "seed", "name": "s", "tags": []},
            "snapshot.svc.sn": {"resource_type": "snapshot", "name": "sn", "tags": []},
            "test.svc.not_null_m_id.ab": {
                "resource_type": "test", "name": "not_null_m_id", "tags": []
            },
            "model.svc.stub": {
                "resource_type": "model", "name": "stub", "tags": ["local_stub"]
            },
            "operation.svc.op": {"resource_type": "operation", "name": "op", "tags": []},
        }
    }
    (target / "manifest.json").write_text(json.dumps(manifest))

    filter_manifest(str(project_dir))

    kept = set(json.loads((target / "manifest.json").read_text())["nodes"])
    assert kept == {
        "model.svc.m",
        "seed.svc.s",
        "snapshot.svc.sn",
        "test.svc.not_null_m_id.ab",
        "operation.svc.op",
    }


def test_filter_manifest_keeps_operation_nodes(tmp_path, build_root):
    """An operation node (a project hook) survives the filter; a source does not."""
    project_dir = tmp_path / "svc"
    target = build_root / "svc"
    target.mkdir(parents=True)
    manifest = {
        "nodes": {
            "operation.svc.svc-on-run-start-0": {
                "resource_type": "operation", "name": "svc-on-run-start-0", "tags": []
            },
            "source.svc.raw.orders": {"resource_type": "source", "name": "orders", "tags": []},
        }
    }
    (target / "manifest.json").write_text(json.dumps(manifest))

    filter_manifest(str(project_dir))

    kept = set(json.loads((target / "manifest.json").read_text())["nodes"])
    assert kept == {"operation.svc.svc-on-run-start-0"}


def test_dbt_interpreter_reads_the_shebang(tmp_path, monkeypatch):
    """dbt_interpreter names the Python of the dbt console script's shebang."""
    from dbt_upload.upload import dbt_interpreter

    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    dbt = bin_dir / "dbt"
    dbt.write_text("#!/usr/local/bin/python3.12\nimport sys\n")
    dbt.chmod(0o755)
    monkeypatch.setenv("PATH", str(bin_dir))

    assert dbt_interpreter() == "/usr/local/bin/python3.12"


def _dbt_with_shebang(tmp_path, monkeypatch, shebang: str) -> None:
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    dbt = bin_dir / "dbt"
    dbt.write_text(f"{shebang}\nimport sys\n")
    dbt.chmod(0o755)
    monkeypatch.setenv("PATH", str(bin_dir))


@pytest.mark.parametrize("shebang", ["#!/usr/bin/env python3", "#!/usr/bin/env -S python3 -u",
                                     "#!/usr/bin/env -S PYTHONUTF8=1 python3", "#!/usr/bin/env -u PYTHONPATH python3",
                                     "#!/usr/bin/env -C /opt/dbt -S python3", "#!/usr/bin/env --unset PYTHONHOME python3"])
def test_dbt_interpreter_reads_a_shebang_through_env(tmp_path, monkeypatch, shebang):
    """dbt_interpreter names the program env runs, past env's options and variables."""
    from dbt_upload.upload import dbt_interpreter

    _dbt_with_shebang(tmp_path, monkeypatch, shebang)

    assert dbt_interpreter() == "python3"


@pytest.mark.parametrize("shebang", ["#!/bin/sh", "#!/usr/bin/env bash", "#!/usr/bin/env -S node --x"])
def test_dbt_interpreter_refuses_a_shebang_that_names_no_python(tmp_path, monkeypatch, shebang):
    """A dbt console script whose shebang runs another program than Python is refused."""
    from dbt_upload.upload import dbt_interpreter

    _dbt_with_shebang(tmp_path, monkeypatch, shebang)

    with pytest.raises(RuntimeError, match="not a Python interpreter") as refused:
        dbt_interpreter()
    assert shebang in str(refused.value), "the refusal names the shebang"


def test_write_compile_extras_bounds_the_script_and_logs_its_stderr(tmp_path, monkeypatch, caplog, build_root):
    """write_compile_extras gives the script a timeout and logs what it wrote to
    stderr at INFO when it succeeds."""
    import logging
    from unittest.mock import patch
    from dbt_upload import upload

    project_dir = tmp_path / "service-1"
    (build_root / project_dir.name).mkdir(parents=True)
    monkeypatch.setattr(upload, "dbt_interpreter", lambda: "python3")

    caplog.set_level(logging.INFO, logger="dbt_upload.upload")
    with patch("dbt_upload.upload.subprocess.run") as run:
        run.return_value = subprocess.CompletedProcess(args=[], returncode=0, stdout="", stderr="hashed 3 seeds\n")
        upload.write_compile_extras(str(project_dir), "rel")

    assert run.call_args.kwargs["timeout"] == upload.COMPILE_EXTRAS_TIMEOUT_SECONDS
    assert any(r.levelno == logging.INFO and "hashed 3 seeds" in r.getMessage() for r in caplog.records)


def test_upload_projects_fails_a_project_whose_compile_extras_time_out(tmp_path, monkeypatch, caplog, build_root):
    """A compile-extras script that runs past its timeout fails the project with an
    ERROR that says so."""
    import logging
    from unittest.mock import MagicMock, patch
    from dbt_upload import upload

    project_dir = tmp_path / "service-1"
    (build_root / project_dir.name).mkdir(parents=True)
    (build_root / project_dir.name / "manifest.json").write_text('{"nodes": {}}')

    def time_out(project_dir, release_id):
        raise subprocess.TimeoutExpired(["compile_extras.py"], upload.COMPILE_EXTRAS_TIMEOUT_SECONDS)

    monkeypatch.setattr(upload, "write_compile_extras", time_out)
    monkeypatch.setattr(upload, "upload_compiled_code", lambda *a, **k: True)
    target_config = {
        "endpoint_url": "http://minio:9000", "access_key_id": "test",
        "secret_access_key": "test", "region": "us-east-1", "bucket": "continuo",
    }
    with patch("dbt_upload.upload.boto3.client", return_value=MagicMock()):
        succeeded, failed = upload.upload_projects([str(project_dir)], target_config, release_id="rel")

    assert (succeeded, failed) == ([], [str(project_dir)])
    assert any(r.levelno == logging.ERROR and "timed out" in r.getMessage() for r in caplog.records)


def test_write_compile_extras_runs_the_script_with_the_dbt_interpreter(tmp_path, monkeypatch, build_root):
    """write_compile_extras runs /compile_extras.py with the interpreter that runs
    dbt, for the project's compiled manifest and project, and returns the
    compile-extras.json it writes in the project's build directory."""
    from unittest.mock import patch
    from dbt_upload import upload

    project_dir = tmp_path / "service-1"
    (build_root / project_dir.name).mkdir(parents=True)
    monkeypatch.setattr(upload, "dbt_interpreter", lambda: "/usr/local/bin/python3.12")

    with patch("dbt_upload.upload.subprocess.run") as run:
        run.return_value = subprocess.CompletedProcess(args=[], returncode=0, stdout="", stderr="")
        out = upload.write_compile_extras(str(project_dir), "e2e-baseline")

    expected_out = str(build_root / project_dir.name / "compile-extras.json")
    assert out == expected_out
    argv = run.call_args.args[0]
    assert argv == [
        "/usr/local/bin/python3.12", "/compile_extras.py",
        "--manifest", str(build_root / project_dir.name / "manifest.json"),
        "--project-dir", str(project_dir),
        "--project", "service-1",
        "--release-id", "e2e-baseline",
        "--out", expected_out,
    ]


def test_upload_compile_extras_writes_beside_the_manifest(tmp_path, build_root):
    """upload_compile_extras puts the project's compile-extras.json at
    <project>/<release_id>/compile-extras.json, beside the manifest."""
    from unittest.mock import MagicMock
    from dbt_upload.upload import upload_compile_extras

    project_dir = tmp_path / "service-2"
    (build_root / project_dir.name).mkdir(parents=True)
    extras = build_root / project_dir.name / "compile-extras.json"
    extras.write_text("{}")
    mock_s3 = MagicMock()

    assert upload_compile_extras(mock_s3, str(project_dir), "continuo", "rel-abc") is True
    mock_s3.upload_file.assert_called_once_with(
        str(extras), "continuo", "service-2/rel-abc/compile-extras.json"
    )


def test_upload_projects_fails_a_project_whose_compile_extras_cannot_be_written(tmp_path, monkeypatch, build_root):
    """A project whose compile extras the script cannot write is failed, though
    its manifest uploaded."""
    from unittest.mock import MagicMock, patch
    from dbt_upload import upload

    project_dir = tmp_path / "service-1"
    (build_root / project_dir.name).mkdir(parents=True)
    (build_root / project_dir.name / "manifest.json").write_text('{"nodes": {}}')

    def fail(project_dir, release_id):
        raise subprocess.CalledProcessError(1, ["compile_extras.py"])

    monkeypatch.setattr(upload, "write_compile_extras", fail)
    monkeypatch.setattr(upload, "upload_compiled_code", lambda *a, **k: True)
    target_config = {
        "endpoint_url": "http://minio:9000", "access_key_id": "test",
        "secret_access_key": "test", "region": "us-east-1", "bucket": "continuo",
    }
    with patch("dbt_upload.upload.boto3.client", return_value=MagicMock()):
        succeeded, failed = upload.upload_projects([str(project_dir)], target_config, release_id="rel")

    assert succeeded == []
    assert failed == [str(project_dir)]


def test_upload_manifest_canonical_key(tmp_path, build_root):
    """Cross-language drift guard for the manifest S3 key.

    The authoritative owner of the manifest layout is the Go function
    CanonicalManifestKey in
    release-controller/project/handlers/manifest_layout.go, which builds
    s3://<bucket>/<project>/<release_id>/manifest.json. release-controller
    derives the key it reads from (bucket, project, release_id), so the Python
    writer must produce the exact same <project>/<release_id>/manifest.json key
    object (the s3:// scheme + bucket are supplied to boto3 separately as the
    Bucket argument). If either side changes the layout, this test fails before
    the two can silently diverge.
    """
    from unittest.mock import MagicMock

    project = "service-2"
    release_id = "rel-abc"
    bucket = "continuo"

    project_dir = tmp_path / project
    (build_root / project_dir.name).mkdir(parents=True)
    (build_root / project_dir.name / "manifest.json").write_text('{"nodes": {}}')

    mock_s3 = MagicMock()

    result = upload_manifest(mock_s3, str(project_dir), "local", bucket, release_id=release_id)

    assert result is True
    # boto3 upload_file(filename, bucket, key) — assert the exact (bucket, key) pair.
    args, _ = mock_s3.upload_file.call_args
    _filename, called_bucket, called_key = args
    assert called_bucket == bucket
    assert called_key == f"{project}/{release_id}/manifest.json"
    # Exactly one upload — no sidecar.
    assert mock_s3.upload_file.call_count == 1


def test_upload_manifest_empty_release_id_raises():
    """upload_manifest raises ValueError when release_id is empty."""
    from unittest.mock import MagicMock

    mock_s3 = MagicMock()

    with pytest.raises(ValueError, match="release_id is required"):
        upload_manifest(mock_s3, "/some/project-dir", "local", "continuo", release_id="")


def test_upload_manifest_release_mode_no_version_lookup(tmp_path, build_root):
    """upload_manifest never calls get_paginator — there is no legacy version lookup."""
    from unittest.mock import MagicMock

    project_dir = tmp_path / "service-1"
    (build_root / project_dir.name).mkdir(parents=True)
    (build_root / project_dir.name / "manifest.json").write_text('{"nodes": {}}')

    mock_s3 = MagicMock()

    upload_manifest(mock_s3, str(project_dir), "local", "continuo", release_id="rel-abc")

    mock_s3.get_paginator.assert_not_called()


def test_upload_manifest_no_sidecar(tmp_path, build_root):
    """upload_manifest never uploads a project_metadata.json sidecar."""
    from unittest.mock import MagicMock

    project_dir = tmp_path / "service-1"
    (build_root / project_dir.name).mkdir(parents=True)
    (build_root / project_dir.name / "manifest.json").write_text('{"nodes": {}}')

    mock_s3 = MagicMock()

    upload_manifest(mock_s3, str(project_dir), "local", "continuo", release_id="rel-abc")

    upload_calls = [str(c) for c in mock_s3.upload_file.call_args_list]
    assert not any("project_metadata.json" in c for c in upload_calls), \
        f"project_metadata.json must NOT be uploaded; calls={upload_calls}"


def test_upload_manifest_missing_manifest_returns_false(tmp_path, build_root):
    """upload_manifest returns False and does not call S3 when manifest.json is absent."""
    from unittest.mock import MagicMock

    project_dir = tmp_path / "service-1"
    project_dir.mkdir(parents=True)

    mock_s3 = MagicMock()

    result = upload_manifest(mock_s3, str(project_dir), "local", "continuo", release_id="rel-abc")

    assert result is False
    mock_s3.upload_file.assert_not_called()


def test_upload_projects_release_mode_no_image_tag_required(tmp_path, monkeypatch, build_root):
    """With release_id set and IMAGE_TAG_PER_PROJECT empty, every project still
    uploads to <project>/<release_id>/manifest.json, with its compile-extras.json
    beside it and no other sidecar."""
    from unittest.mock import MagicMock, patch
    from dbt_upload import upload
    from dbt_upload.upload import upload_projects

    def write_extras(project_dir, release_id):
        path = os.path.join(build_dir(project_dir), "compile-extras.json")
        with open(path, "w") as f:
            f.write("{}")
        return path

    monkeypatch.setattr(upload, "write_compile_extras", write_extras)
    monkeypatch.setattr(upload, "upload_compiled_code", lambda *a, **k: True)

    projects = ["service-1", "service-2"]
    project_dirs = []
    for name in projects:
        d = tmp_path / name
        (build_root / name).mkdir(parents=True)
        (build_root / name / "manifest.json").write_text(
            '{"nodes": {"model.x.y": {"resource_type": "model", "name": "y", "tags": []}}}'
        )
        project_dirs.append(str(d))

    monkeypatch.setenv("IMAGE_TAG_PER_PROJECT", "")

    target_config = {
        "endpoint_url": "http://minio:9000",
        "access_key_id": "test",
        "secret_access_key": "test",
        "region": "us-east-1",
        "env": "local",
        "bucket": "continuo",
    }

    mock_s3 = MagicMock()
    with patch("dbt_upload.upload.boto3.client", return_value=mock_s3):
        succeeded, failed = upload_projects(
            project_dirs, target_config, release_id="rel-xyz"
        )

    assert failed == []
    assert succeeded == project_dirs

    upload_calls = [str(c) for c in mock_s3.upload_file.call_args_list]
    for name in projects:
        assert any(
            f"{name}/rel-xyz/manifest.json" in c for c in upload_calls
        ), f"missing canonical manifest for {name}; calls={upload_calls}"
        assert any(
            f"{name}/rel-xyz/compile-extras.json" in c for c in upload_calls
        ), f"missing compile extras for {name}; calls={upload_calls}"
    assert not any("project_metadata.json" in c for c in upload_calls), \
        f"no sidecar on the release path; calls={upload_calls}"


# ---------------------------------------------------------------------------
# Integration tests (require minio + compiled dbt projects)
# ---------------------------------------------------------------------------


@pytest.mark.integration
def test_dbt_compile_runs_in_the_read_only_project_directory():
    """A plain dbt command run in a project directory works though the directory
    is mounted read-only: its output goes to the image's DBT_TARGET_PATH."""
    project_dir = os.path.join(PROJECTS_DIR, "service-1")
    manifest = os.path.join(os.environ["DBT_TARGET_PATH"], "manifest.json")
    if os.path.exists(manifest):
        os.remove(manifest)
    result = subprocess.run(
        ["dbt", "compile", "--profiles-dir", "."],
        cwd=project_dir,
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, f"dbt compile failed:\n{result.stdout}\n{result.stderr}"
    assert os.path.exists(manifest), f"{manifest} not created"


@pytest.mark.integration
def test_compile_project_compiles_the_base_image_macros_into_the_root_project():
    """compile_project gives service-1 the manifest its image's compile gives: the
    dbt base image's generate_schema_name is a macro of the root project, which
    every model, seed and snapshot content_hash folds."""
    from dbt_upload.compile import compile_project

    project_dir = os.path.join(PROJECTS_DIR, "service-1")
    assert compile_project(project_dir), "compile_project returned False"
    with open(os.path.join(build_dir(project_dir), "manifest.json")) as f:
        manifest = json.load(f)
    assert "macro.service_1.generate_schema_name" in manifest["macros"]


@pytest.mark.integration
def test_upload_and_read_back_canonical(s3):
    """compile + upload produces a readable manifest.json at the canonical key."""
    from dbt_upload.compile import compile_project

    project_dir = os.path.join(PROJECTS_DIR, "service-1")
    assert compile_project(project_dir), "compile_project returned False"
    assert upload_manifest(s3, project_dir, S3_ENV, S3_BUCKET, release_id="test-rel-001"), \
        "upload_manifest returned False"

    key = "service-1/test-rel-001/manifest.json"
    response = s3.get_object(Bucket=S3_BUCKET, Key=key)
    content = json.loads(response["Body"].read())

    assert "nodes" in content
    node_names = [n["name"] for n in content["nodes"].values()]
    assert "table_a" in node_names


@pytest.mark.integration
def test_all_valid_projects_upload_canonical(s3):
    """service-1, service-2, service-3 all compile and upload at canonical keys."""
    from dbt_upload.compile import compile_project

    valid = ["service-1", "service-2", "service-3"]
    release_id = "test-rel-all"
    for name in valid:
        project_dir = os.path.join(PROJECTS_DIR, name)
        assert compile_project(project_dir), f"{name} failed to compile"
        assert upload_manifest(s3, project_dir, S3_ENV, S3_BUCKET, release_id=release_id), \
            f"{name} failed to upload"

    for name in valid:
        key = f"{name}/{release_id}/manifest.json"
        response = s3.get_object(Bucket=S3_BUCKET, Key=key)
        content = json.loads(response["Body"].read())
        assert "nodes" in content, f"manifest missing nodes for {name}"


@pytest.mark.integration
def test_compile_uploader_lands_manifest_at_canonical_key(s3, tmp_path):
    """The DEPLOYED uploader: real `dbt compile` + /compile_uploader.py -> manifest at the
    canonical S3 key, readable and parseable. Proves the actual adapter-sidecar main container."""
    project_dir = os.path.join(PROJECTS_DIR, "service-1")
    # 1) real dbt compile (init-container step)
    target_path = str(tmp_path / "target")
    compiled = subprocess.run(
        ["dbt", "compile", "--profiles-dir", ".", "--target-path", target_path],
        cwd=project_dir, capture_output=True, text=True,
    )
    assert compiled.returncode == 0, f"dbt compile failed:\n{compiled.stderr}"
    manifest_path = os.path.join(target_path, "manifest.json")
    assert os.path.exists(manifest_path)

    # 2) run the DEPLOYED uploader exactly as the pod's main container does
    release_id = "test-rel-compile-uploader"
    key = f"service-1/{release_id}/manifest.json"
    env = {
        **os.environ,
        "COMPILE_MANIFEST_PATH": manifest_path,
        "MANIFEST_S3_URI": f"s3://{S3_BUCKET}/{key}",
        "S3_ENDPOINT_URL": S3_ENDPOINT,
        "AWS_ACCESS_KEY_ID": os.getenv("AWS_ACCESS_KEY_ID", "minioadmin"),
        "AWS_SECRET_ACCESS_KEY": os.getenv("AWS_SECRET_ACCESS_KEY", "minioadmin"),
        "AWS_DEFAULT_REGION": os.getenv("AWS_DEFAULT_REGION", "us-east-1"),
    }
    uploaded = subprocess.run(
        [sys.executable, "/compile_uploader.py"], capture_output=True, text=True, env=env,
    )
    assert uploaded.returncode == 0, f"compile_uploader failed:\n{uploaded.stderr}"

    # 3) the object exists at the canonical key and is a parseable manifest
    response = s3.get_object(Bucket=S3_BUCKET, Key=key)
    content = json.loads(response["Body"].read())
    assert "nodes" in content
    node_names = [n["name"] for n in content["nodes"].values()]
    assert "table_a" in node_names


@pytest.mark.integration
def test_the_compile_jobs_upload_stores_each_nodes_compiled_code(s3, tmp_path, request):
    """The compile Job's steps as its containers run them: `dbt compile` as a
    plain command with its target path in DBT_TARGET_PATH, then the DEPLOYED
    /compile_uploader.py with COMPILED_CODE_S3_PREFIX. Every model of the
    project is stored under compiled/ as <unique_id>.sql, and each object holds
    exactly the file dbt wrote for the node under the target's compiled/
    folder."""
    project_dir = os.path.join(PROJECTS_DIR, "service-1")
    target = tmp_path / "dbt-target" / "compile"
    compiled = subprocess.run(
        ["dbt", "compile", "--profiles-dir", "."],
        cwd=project_dir, capture_output=True, text=True, env={**os.environ, "DBT_TARGET_PATH": str(target)},
    )
    assert compiled.returncode == 0, f"dbt compile failed:\n{compiled.stdout}\n{compiled.stderr}"
    manifest = json.loads((target / "manifest.json").read_text())

    release_id = "test-rel-compiled-sql"
    prefix = f"service-1/{release_id}/compiled/"
    env = {
        **os.environ,
        "COMPILE_MANIFEST_PATH": str(target / "manifest.json"),
        "MANIFEST_S3_URI": f"s3://{S3_BUCKET}/service-1/{release_id}/manifest.json",
        "COMPILED_CODE_S3_PREFIX": f"s3://{S3_BUCKET}/{prefix}",
        "S3_ENDPOINT_URL": S3_ENDPOINT,
        "AWS_ACCESS_KEY_ID": os.getenv("AWS_ACCESS_KEY_ID", "minioadmin"),
        "AWS_SECRET_ACCESS_KEY": os.getenv("AWS_SECRET_ACCESS_KEY", "minioadmin"),
        "AWS_DEFAULT_REGION": os.getenv("AWS_DEFAULT_REGION", "us-east-1"),
    }
    uploaded = subprocess.run([sys.executable, "/compile_uploader.py"], capture_output=True, text=True, env=env)
    assert uploaded.returncode == 0, f"compile_uploader failed:\n{uploaded.stderr}"

    stored = s3.list_objects_v2(Bucket=S3_BUCKET, Prefix=prefix).get("Contents", [])
    request.addfinalizer(lambda: [s3.delete_object(Bucket=S3_BUCKET, Key=o["Key"]) for o in stored])
    keys = {o["Key"] for o in stored}
    models = {uid: node for uid, node in manifest["nodes"].items() if node["resource_type"] == "model"}
    assert models, "service-1 has no model to compile"
    for uid, node in models.items():
        key = prefix + uid + ".sql"
        assert key in keys, f"no compiled code object for {uid}"
        written = (target / "compiled" / node["package_name"] / node["original_file_path"]).read_bytes()
        assert s3.get_object(Bucket=S3_BUCKET, Key=key)["Body"].read() == written, (
            f"the object of {uid} differs from the file dbt wrote for it")
    assert not [k for k in keys if ".seed." in k or k.split("/")[-1].startswith("seed.")], "a seed has no compiled code"


@pytest.mark.integration
def test_load_uploads_compile_extras_beside_the_manifest(s3, request):
    """`load` compiles a project and uploads its compile-extras.json, written by
    /compile_extras.py with the Python that runs dbt, beside its manifest."""
    from dbt_upload.cli import main

    release_id = "test-rel-compile-extras"
    project_dir = os.path.join(PROJECTS_DIR, "service-1")
    keys = [f"service-1/{release_id}/manifest.json", f"service-1/{release_id}/compile-extras.json"]
    request.addfinalizer(lambda: [s3.delete_object(Bucket=S3_BUCKET, Key=key) for key in keys])
    assert main(["load", project_dir, "--target", "minio", "--release-id", release_id]) == 0

    response = s3.get_object(Bucket=S3_BUCKET, Key=f"service-1/{release_id}/compile-extras.json")
    extras = json.loads(response["Body"].read())
    assert extras["version"] == 1
    assert extras["project"] == "service-1"
    assert extras["release_id"] == release_id
    assert "dbt-core" in extras["packages"]
    assert any(seed_id.startswith("seed.") for seed_id in extras["seeds"]), extras["seeds"]
    s3.head_object(Bucket=S3_BUCKET, Key=f"service-1/{release_id}/manifest.json")


def test_upload_compiled_code_runs_the_compile_jobs_uploader_beside_the_manifest(tmp_path, monkeypatch, build_root):
    """A baseline release stores each node's compiled code where a compile Job
    stores it, <project>/<release>/compiled/, by running the compile Job's own
    uploader on the filtered manifest, so a validation Job of a later release can
    read a production node's compiled SQL."""
    from dbt_upload import upload

    project_dir = str(tmp_path / "service-1")
    (build_root / "service-1").mkdir(parents=True)
    calls = []

    def run(argv, **kwargs):
        calls.append((argv, kwargs))
        return subprocess.CompletedProcess(argv, 0, "", "")

    monkeypatch.setattr(upload.subprocess, "run", run)
    target_config = {
        "endpoint_url": "http://minio:9000", "access_key_id": "ak", "secret_access_key": "sk",
        "region": "us-east-1", "env": "local", "bucket": "continuo",
    }

    assert upload.upload_compiled_code(project_dir, target_config, "rel-xyz") is True

    ((argv, kwargs),) = calls
    assert argv == [sys.executable, "/compile_uploader.py"]
    env = kwargs["env"]
    assert env["COMPILE_MANIFEST_PATH"] == os.path.join(build_dir(project_dir), "manifest.json")
    assert env["MANIFEST_S3_URI"] == "s3://continuo/service-1/rel-xyz/manifest.json"
    assert env["COMPILED_CODE_S3_PREFIX"] == "s3://continuo/service-1/rel-xyz/compiled/"
    assert (env["S3_ENDPOINT_URL"], env["AWS_ACCESS_KEY_ID"], env["AWS_SECRET_ACCESS_KEY"], env["AWS_DEFAULT_REGION"]) == (
        "http://minio:9000", "ak", "sk", "us-east-1")


def test_upload_compiled_code_fails_when_the_uploader_fails(tmp_path, monkeypatch, caplog, build_root):
    from dbt_upload import upload

    (build_root / "service-1").mkdir(parents=True)
    monkeypatch.setattr(upload.subprocess, "run",
                        lambda argv, **kw: subprocess.CompletedProcess(argv, 4, "", "upload failed"))
    target_config = {"endpoint_url": "", "access_key_id": "", "secret_access_key": "", "region": "", "bucket": "b"}

    assert upload.upload_compiled_code(str(tmp_path / "service-1"), target_config, "rel-xyz") is False
    assert "upload failed" in caplog.text

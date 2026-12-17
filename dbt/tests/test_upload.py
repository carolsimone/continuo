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
import io
import json
import os
import subprocess
import tarfile
import uuid

import boto3
import pytest

from dbt_upload.paths import build_dir
from dbt_upload.sealed_object import SealedObjects
from dbt_upload.upload import filter_manifest, upload_manifest

# The install key the baseline seals its files with in these tests.
_KEY = "AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE="
_OBJECTS = SealedObjects.from_base64(_KEY)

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
    monkeypatch.setenv("OBJECT_ENCRYPTION_KEY", _KEY)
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
    """upload_compile_extras puts the project's compile-extras.json, sealed, at
    tenants/default/projects/<project>/<release_id>/compile-extras.json, beside the
    manifest."""
    from unittest.mock import MagicMock
    from dbt_upload.upload import upload_compile_extras

    project_dir = tmp_path / "service-2"
    (build_root / project_dir.name).mkdir(parents=True)
    extras = build_root / project_dir.name / "compile-extras.json"
    extras.write_text("{}")
    mock_s3 = MagicMock()

    assert upload_compile_extras(mock_s3, str(project_dir), "continuo", "rel-abc", _OBJECTS) is True
    put = mock_s3.put_object.call_args.kwargs
    assert (put["Bucket"], put["Key"]) == ("continuo", "tenants/default/projects/service-2/rel-abc/compile-extras.json")
    assert _OBJECTS.open(put["Key"], put["Body"]) == b"{}"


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
    monkeypatch.setenv("OBJECT_ENCRYPTION_KEY", _KEY)
    with patch("dbt_upload.upload.boto3.client", return_value=MagicMock()):
        succeeded, failed = upload.upload_projects([str(project_dir)], target_config, release_id="rel")

    assert succeeded == []
    assert failed == [str(project_dir)]


def test_upload_manifest_canonical_key(tmp_path, build_root):
    """Cross-language drift guard for the manifest S3 key.

    The authoritative owner of the manifest layout is the Go function
    CanonicalManifestKey in
    release-controller/service/handlers/manifest_layout.go, which builds
    s3://<bucket>/tenants/default/projects/<project>/<release_id>/manifest.json.
    release-controller derives the key it reads from (bucket, tenant, project,
    release_id), so the Python writer must produce the exact same key (the s3://
    scheme + bucket are supplied to boto3 separately as the Bucket argument), and
    seal what it stores there. If either side changes the layout, this test fails
    before the two can silently diverge.
    """
    from unittest.mock import MagicMock

    project = "service-2"
    release_id = "rel-abc"
    bucket = "continuo"

    project_dir = tmp_path / project
    (build_root / project_dir.name).mkdir(parents=True)
    (build_root / project_dir.name / "manifest.json").write_text('{"nodes": {}}')

    mock_s3 = MagicMock()

    result = upload_manifest(mock_s3, str(project_dir), "local", bucket, _OBJECTS, release_id=release_id)

    assert result is True
    put = mock_s3.put_object.call_args.kwargs
    assert put["Bucket"] == bucket
    assert put["Key"] == f"tenants/default/projects/{project}/{release_id}/manifest.json"
    assert _OBJECTS.open(put["Key"], put["Body"]) == b'{"nodes": {}}'
    # Exactly one upload — no sidecar.
    assert mock_s3.put_object.call_count == 1


def test_upload_manifest_empty_release_id_raises():
    """upload_manifest raises ValueError when release_id is empty."""
    from unittest.mock import MagicMock

    mock_s3 = MagicMock()

    with pytest.raises(ValueError, match="release_id is required"):
        upload_manifest(mock_s3, "/some/project-dir", "local", "continuo", _OBJECTS, release_id="")


def test_upload_manifest_release_mode_no_version_lookup(tmp_path, build_root):
    """upload_manifest never calls get_paginator — there is no legacy version lookup."""
    from unittest.mock import MagicMock

    project_dir = tmp_path / "service-1"
    (build_root / project_dir.name).mkdir(parents=True)
    (build_root / project_dir.name / "manifest.json").write_text('{"nodes": {}}')

    mock_s3 = MagicMock()

    upload_manifest(mock_s3, str(project_dir), "local", "continuo", _OBJECTS, release_id="rel-abc")

    mock_s3.get_paginator.assert_not_called()


def test_upload_manifest_no_sidecar(tmp_path, build_root):
    """upload_manifest never uploads a project_metadata.json sidecar."""
    from unittest.mock import MagicMock

    project_dir = tmp_path / "service-1"
    (build_root / project_dir.name).mkdir(parents=True)
    (build_root / project_dir.name / "manifest.json").write_text('{"nodes": {}}')

    mock_s3 = MagicMock()

    upload_manifest(mock_s3, str(project_dir), "local", "continuo", _OBJECTS, release_id="rel-abc")

    upload_keys = [c.kwargs["Key"] for c in mock_s3.put_object.call_args_list]
    assert not any("project_metadata.json" in k for k in upload_keys), \
        f"project_metadata.json must NOT be uploaded; keys={upload_keys}"


def test_upload_manifest_missing_manifest_returns_false(tmp_path, build_root):
    """upload_manifest returns False and does not call S3 when manifest.json is absent."""
    from unittest.mock import MagicMock

    project_dir = tmp_path / "service-1"
    project_dir.mkdir(parents=True)

    mock_s3 = MagicMock()

    result = upload_manifest(mock_s3, str(project_dir), "local", "continuo", _OBJECTS, release_id="rel-abc")

    assert result is False
    mock_s3.put_object.assert_not_called()


def test_upload_projects_release_mode_no_image_tag_required(tmp_path, monkeypatch, build_root):
    """With release_id set and IMAGE_TAG_PER_PROJECT empty, every project still
    uploads to tenants/default/projects/<project>/<release_id>/manifest.json, with
    its compile-extras.json beside it and no other sidecar."""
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
    monkeypatch.setenv("OBJECT_ENCRYPTION_KEY", _KEY)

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

    upload_keys = [c.kwargs["Key"] for c in mock_s3.put_object.call_args_list]
    for name in projects:
        assert f"tenants/default/projects/{name}/rel-xyz/manifest.json" in upload_keys, \
            f"missing canonical manifest for {name}; keys={upload_keys}"
        assert f"tenants/default/projects/{name}/rel-xyz/compile-extras.json" in upload_keys, \
            f"missing compile extras for {name}; keys={upload_keys}"
    assert not any("project_metadata.json" in k for k in upload_keys), \
        f"no sidecar on the release path; keys={upload_keys}"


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
    assert upload_manifest(s3, project_dir, S3_ENV, S3_BUCKET, _OBJECTS, release_id="test-rel-001"), \
        "upload_manifest returned False"

    key = "tenants/default/projects/service-1/test-rel-001/manifest.json"
    response = s3.get_object(Bucket=S3_BUCKET, Key=key)
    content = json.loads(_OBJECTS.open(key, response["Body"].read()))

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
        assert upload_manifest(s3, project_dir, S3_ENV, S3_BUCKET, _OBJECTS, release_id=release_id), \
            f"{name} failed to upload"

    for name in valid:
        key = f"tenants/default/projects/{name}/{release_id}/manifest.json"
        response = s3.get_object(Bucket=S3_BUCKET, Key=key)
        content = json.loads(_OBJECTS.open(key, response["Body"].read()))
        assert "nodes" in content, f"manifest missing nodes for {name}"


@pytest.mark.integration
def test_load_uploads_compile_extras_beside_the_manifest(s3, request, monkeypatch):
    """`load` compiles a project and uploads its compile-extras.json, written by
    /compile_extras.py with the Python that runs dbt, beside its manifest."""
    from dbt_upload.cli import main

    release_id = "test-rel-compile-extras"
    project_dir = os.path.join(PROJECTS_DIR, "service-1")
    folder = f"tenants/default/projects/service-1/{release_id}/"
    keys = [folder + "manifest.json", folder + "compile-extras.json"]
    request.addfinalizer(lambda: [s3.delete_object(Bucket=S3_BUCKET, Key=key) for key in keys])
    monkeypatch.setenv("OBJECT_ENCRYPTION_KEY", _KEY)
    assert main(["load", project_dir, "--target", "minio", "--release-id", release_id]) == 0

    response = s3.get_object(Bucket=S3_BUCKET, Key=folder + "compile-extras.json")
    extras = json.loads(_OBJECTS.open(folder + "compile-extras.json", response["Body"].read()))
    assert extras["version"] == 1
    assert extras["project"] == "service-1"
    assert extras["release_id"] == release_id
    assert "dbt-core" in extras["packages"]
    assert any(seed_id.startswith("seed.") for seed_id in extras["seeds"]), extras["seeds"]
    s3.head_object(Bucket=S3_BUCKET, Key=folder + "manifest.json")


def _stored_under(s3, prefix):
    """Every object stored under prefix, by key, with its bytes."""
    listed = s3.list_objects_v2(Bucket=S3_BUCKET, Prefix=prefix).get("Contents", [])
    return {o["Key"]: s3.get_object(Bucket=S3_BUCKET, Key=o["Key"])["Body"].read() for o in listed}


@pytest.fixture
def compiled_release(s3, request):
    """A release id of its own and the prefix its compiled code is stored
    under, emptied after the test."""
    release_id = f"test-rel-compiled-{uuid.uuid4().hex[:8]}"
    prefix = f"tenants/default/projects/service-1/{release_id}/compiled/"
    def empty():
        for key in _stored_under(s3, prefix):
            s3.delete_object(Bucket=S3_BUCKET, Key=key)

    request.addfinalizer(empty)
    return release_id, prefix


def _archive(path, members):
    """Write members, by name, as the tar archive at path, as continuo-dbt
    writes the compiled code archive."""
    with tarfile.open(path, mode="w:") as tf:
        for name, body in members.items():
            info = tarfile.TarInfo(name)
            info.size = len(body)
            tf.addfile(info, io.BytesIO(body))


@pytest.mark.integration
def test_upload_compiled_code_stores_each_nodes_compiled_code_beside_the_manifest(s3, build_root, compiled_release):
    """A baseline release stores each member of the compiled code archive
    continuo-dbt wrote when it compiled the project where a compile Job's
    outputs are stored, tenants/default/projects/<project>/<release>/compiled/,
    sealed, so a validation Job of a later release can read a production node's
    compiled SQL."""
    from dbt_upload import upload

    release_id, prefix = compiled_release
    (build_root / "service-1").mkdir(parents=True)
    _archive(build_root / "service-1" / "compiled-code.tar", {
        "model.svc.orders.sql": b"select 1",
        "model.svc.scores.py": b"def model(dbt, session): ...",
    })

    assert upload.upload_compiled_code(s3, os.path.join(PROJECTS_DIR, "service-1"), S3_BUCKET, release_id, _OBJECTS) is True

    assert {key: _OBJECTS.open(key, body) for key, body in _stored_under(s3, prefix).items()} == {
        prefix + "model.svc.orders.sql": b"select 1",
        prefix + "model.svc.scores.py": b"def model(dbt, session): ...",
    }


@pytest.mark.integration
def test_upload_compiled_code_fails_when_the_compile_wrote_no_archive(s3, build_root, compiled_release, caplog):
    """A project whose compile wrote no archive, or one that is no tar archive,
    fails the upload, and nothing is stored."""
    from dbt_upload import upload

    release_id, prefix = compiled_release
    (build_root / "service-1").mkdir(parents=True)
    assert upload.upload_compiled_code(s3, os.path.join(PROJECTS_DIR, "service-1"), S3_BUCKET, release_id, _OBJECTS) is False

    (build_root / "service-1" / "compiled-code.tar").write_text("not a tar archive")
    assert upload.upload_compiled_code(s3, os.path.join(PROJECTS_DIR, "service-1"), S3_BUCKET, release_id, _OBJECTS) is False
    assert "Storing the compiled code of service-1 failed" in caplog.text
    assert _stored_under(s3, prefix) == {}


@pytest.mark.integration
def test_upload_compiled_code_fails_when_a_member_cannot_be_stored(s3, build_root, compiled_release):
    """A store that refuses the members (a bucket that does not exist) fails
    the upload."""
    from dbt_upload import upload

    release_id, _ = compiled_release
    (build_root / "service-1").mkdir(parents=True)
    _archive(build_root / "service-1" / "compiled-code.tar", {"model.svc.orders.sql": b"select 1"})

    assert upload.upload_compiled_code(s3, os.path.join(PROJECTS_DIR, "service-1"), f"no-such-bucket-{uuid.uuid4().hex[:8]}",
                                       release_id, _OBJECTS) is False


def test_the_baseline_is_not_written_without_the_install_key(tmp_path, monkeypatch, build_root):
    """Every file the baseline writes sits in the default tenant's sealed folder,
    so without OBJECT_ENCRYPTION_KEY nothing is written."""
    from unittest.mock import MagicMock, patch
    from dbt_upload.upload import upload_projects

    monkeypatch.delenv("OBJECT_ENCRYPTION_KEY", raising=False)
    mock_s3 = MagicMock()
    with patch("dbt_upload.upload.boto3.client", return_value=mock_s3), \
            pytest.raises(ValueError, match="OBJECT_ENCRYPTION_KEY"):
        upload_projects([str(tmp_path / "service-1")], {
            "endpoint_url": "http://minio:9000", "access_key_id": "test",
            "secret_access_key": "test", "region": "us-east-1", "bucket": "continuo",
        }, release_id="rel")
    mock_s3.put_object.assert_not_called()

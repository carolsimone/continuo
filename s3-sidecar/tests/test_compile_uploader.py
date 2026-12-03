"""Unit tests for compile_uploader.main.

No S3 access required — boto3 is patched with a MagicMock.
"""
import os
from unittest import mock

import pytest

import compile_uploader  # pythonpath="." (sidecar root) in pyproject
import s3_common


def test_uploads_file_to_parsed_key(tmp_path, monkeypatch):
    manifest = tmp_path / "manifest.json"
    manifest.write_text('{"nodes":{}}')
    monkeypatch.setenv("COMPILE_MANIFEST_PATH", str(manifest))
    monkeypatch.setenv("MANIFEST_S3_URI", "s3://continuo/svc/rel-1/manifest.json")
    fake = mock.MagicMock()
    monkeypatch.setattr(s3_common.boto3, "client", lambda *a, **k: fake)

    compile_uploader.main()

    fake.put_object.assert_called_once()
    _, kwargs = fake.put_object.call_args
    assert kwargs["Bucket"] == "continuo"
    assert kwargs["Key"] == "svc/rel-1/manifest.json"
    assert kwargs["Body"] == b'{"nodes":{}}'


def test_missing_manifest_file_exits_nonzero(monkeypatch):
    monkeypatch.setenv("COMPILE_MANIFEST_PATH", "/nope/manifest.json")
    monkeypatch.setenv("MANIFEST_S3_URI", "s3://continuo/svc/rel-1/manifest.json")
    with pytest.raises(SystemExit) as e:
        compile_uploader.main()
    assert e.value.code != 0


def test_missing_env_exits_nonzero(monkeypatch):
    monkeypatch.delenv("COMPILE_MANIFEST_PATH", raising=False)
    with pytest.raises(SystemExit) as e:
        compile_uploader.main()
    assert e.value.code != 0


def test_malformed_manifest_s3_uri_exits_nonzero(tmp_path, monkeypatch):
    manifest = tmp_path / "manifest.json"
    manifest.write_text('{"nodes":{}}')
    monkeypatch.setenv("COMPILE_MANIFEST_PATH", str(manifest))
    monkeypatch.setenv("MANIFEST_S3_URI", "not-an-s3-uri")
    with pytest.raises(SystemExit) as e:
        compile_uploader.main()
    assert e.value.code != 0


def test_put_object_failure_exits_nonzero(tmp_path, monkeypatch):
    manifest = tmp_path / "manifest.json"
    manifest.write_text('{"nodes":{}}')
    monkeypatch.setenv("COMPILE_MANIFEST_PATH", str(manifest))
    monkeypatch.setenv("MANIFEST_S3_URI", "s3://continuo/svc/rel-1/manifest.json")
    fake = mock.MagicMock()
    fake.put_object.side_effect = RuntimeError("connection refused")
    monkeypatch.setattr(s3_common.boto3, "client", lambda *a, **k: fake)

    with pytest.raises(SystemExit) as e:
        compile_uploader.main()
    assert e.value.code != 0


def test_uploads_parse_artifacts_when_envs_set(tmp_path, monkeypatch):
    manifest = tmp_path / "manifest.json"
    manifest.write_text('{"nodes":{}}')
    prod = tmp_path / "pp_prod"
    prod.write_bytes(b"PROD")
    cand = tmp_path / "pp_cand"
    cand.write_bytes(b"CAND")
    monkeypatch.setenv("COMPILE_MANIFEST_PATH", str(manifest))
    monkeypatch.setenv("MANIFEST_S3_URI", "s3://continuo/svc/rel-1/manifest.json")
    monkeypatch.setenv("PARSE_PROD_LOCAL_PATH", str(prod))
    monkeypatch.setenv("PARSE_PROD_S3_URI", "s3://continuo/svc/parse-cache/team-x/partial_parse.msgpack")
    monkeypatch.setenv("PARSE_CANDIDATE_LOCAL_PATH", str(cand))
    monkeypatch.setenv("PARSE_CANDIDATE_S3_URI", "s3://continuo/svc/rel-1/partial_parse.candidate.msgpack")
    fake = mock.MagicMock()
    monkeypatch.setattr(s3_common.boto3, "client", lambda *a, **k: fake)

    compile_uploader.main()

    assert fake.put_object.call_count == 3
    _, manifest_kwargs = fake.put_object.call_args_list[0]
    assert manifest_kwargs["Key"] == "svc/rel-1/manifest.json"
    _, prod_kwargs = fake.put_object.call_args_list[1]
    assert prod_kwargs["Bucket"] == "continuo"
    assert prod_kwargs["Key"] == "svc/parse-cache/team-x/partial_parse.msgpack"
    assert prod_kwargs["Body"] == b"PROD"
    _, cand_kwargs = fake.put_object.call_args_list[2]
    assert cand_kwargs["Key"] == "svc/rel-1/partial_parse.candidate.msgpack"
    assert cand_kwargs["Body"] == b"CAND"


def test_skips_parse_artifacts_when_envs_absent(tmp_path, monkeypatch):
    manifest = tmp_path / "manifest.json"
    manifest.write_text('{"nodes":{}}')
    monkeypatch.setenv("COMPILE_MANIFEST_PATH", str(manifest))
    monkeypatch.setenv("MANIFEST_S3_URI", "s3://continuo/svc/rel-1/manifest.json")
    monkeypatch.delenv("PARSE_PROD_S3_URI", raising=False)
    monkeypatch.delenv("PARSE_CANDIDATE_S3_URI", raising=False)
    fake = mock.MagicMock()
    monkeypatch.setattr(s3_common.boto3, "client", lambda *a, **k: fake)

    compile_uploader.main()

    assert fake.put_object.call_count == 1


def test_parse_artifact_missing_local_file_exits_3(tmp_path, monkeypatch):
    manifest = tmp_path / "manifest.json"
    manifest.write_text('{"nodes":{}}')
    monkeypatch.setenv("COMPILE_MANIFEST_PATH", str(manifest))
    monkeypatch.setenv("MANIFEST_S3_URI", "s3://continuo/svc/rel-1/manifest.json")
    monkeypatch.setenv("PARSE_PROD_LOCAL_PATH", str(tmp_path / "does-not-exist"))
    monkeypatch.setenv("PARSE_PROD_S3_URI", "s3://continuo/svc/parse-cache/team-x/partial_parse.msgpack")
    fake = mock.MagicMock()
    monkeypatch.setattr(s3_common.boto3, "client", lambda *a, **k: fake)

    with pytest.raises(SystemExit) as e:
        compile_uploader.main()
    assert e.value.code == 3


def test_main_uploads_the_compile_extras_beside_the_manifest(tmp_path, monkeypatch):
    manifest = tmp_path / "manifest.json"
    manifest.write_text('{"nodes":{}}')
    extras = tmp_path / "compile-extras.json"
    extras.write_bytes(b'{"version":1}')
    monkeypatch.setenv("COMPILE_MANIFEST_PATH", str(manifest))
    monkeypatch.setenv("MANIFEST_S3_URI", "s3://continuo/svc/rel-1/manifest.json")
    monkeypatch.setenv("COMPILE_EXTRAS_LOCAL_PATH", str(extras))
    monkeypatch.setenv("COMPILE_EXTRAS_S3_URI", "s3://continuo/svc/rel-1/compile-extras.json")
    fake = mock.MagicMock()
    monkeypatch.setattr(s3_common.boto3, "client", lambda *a, **k: fake)

    compile_uploader.main()

    assert fake.put_object.call_count == 2
    _, kwargs = fake.put_object.call_args_list[1]
    assert (kwargs["Bucket"], kwargs["Key"], kwargs["Body"]) == ("continuo", "svc/rel-1/compile-extras.json", b'{"version":1}')


def test_main_fails_when_the_extras_uri_names_no_file(tmp_path, monkeypatch):
    manifest = tmp_path / "manifest.json"
    manifest.write_text('{"nodes":{}}')
    monkeypatch.setenv("COMPILE_MANIFEST_PATH", str(manifest))
    monkeypatch.setenv("MANIFEST_S3_URI", "s3://continuo/svc/rel-1/manifest.json")
    monkeypatch.setenv("COMPILE_EXTRAS_LOCAL_PATH", str(tmp_path / "does-not-exist"))
    monkeypatch.setenv("COMPILE_EXTRAS_S3_URI", "s3://continuo/svc/rel-1/compile-extras.json")
    monkeypatch.setattr(s3_common.boto3, "client", lambda *a, **k: mock.MagicMock())

    with pytest.raises(SystemExit) as e:
        compile_uploader.main()
    assert e.value.code == 3


MANIFEST_WITH_CODE = {
    "nodes": {
        "model.svc.orders": {
            "resource_type": "model", "language": "sql",
            "compiled_code": 'select o.order_id from "analytics"."stg_orders" o\n',
        },
        "test.svc.not_null_orders_order_id.5c1e2a": {
            "resource_type": "test", "language": "sql",
            "compiled_code": "select * from \"analytics\".\"orders\" where order_id is null",
        },
        "model.svc.scores": {
            "resource_type": "model", "language": "python",
            "compiled_code": "def model(dbt, session):\n    return session.table('x')\n",
        },
        "snapshot.svc.orders_snapshot": {
            "resource_type": "snapshot", "language": "sql",
            "compiled_code": "select * from \"analytics\".\"orders\"",
        },
        "seed.svc.fx_rates": {"resource_type": "seed"},
        "model.svc.never_compiled": {"resource_type": "model", "language": "sql", "compiled_code": ""},
    }
}


def _with_compiled_code(tmp_path, monkeypatch, manifest_doc):
    import json
    manifest = tmp_path / "manifest.json"
    manifest.write_text(json.dumps(manifest_doc))
    monkeypatch.setenv("COMPILE_MANIFEST_PATH", str(manifest))
    monkeypatch.setenv("MANIFEST_S3_URI", "s3://continuo/svc/rel-1/manifest.json")
    monkeypatch.setenv("COMPILED_CODE_S3_PREFIX", "s3://continuo/svc/rel-1/compiled/")
    fake = mock.MagicMock()
    monkeypatch.setattr(s3_common.boto3, "client", lambda *a, **k: fake)
    return fake


def _uploads(fake):
    return {kwargs["Key"]: kwargs["Body"] for _, kwargs in fake.put_object.call_args_list}


def test_main_stores_each_nodes_compiled_code_as_an_object_of_its_own(tmp_path, monkeypatch):
    fake = _with_compiled_code(tmp_path, monkeypatch, MANIFEST_WITH_CODE)

    compile_uploader.main()

    uploads = _uploads(fake)
    compiled = {k: v for k, v in uploads.items() if k.startswith("svc/rel-1/compiled/")}
    assert compiled == {
        "svc/rel-1/compiled/model.svc.orders.sql": b'select o.order_id from "analytics"."stg_orders" o\n',
        "svc/rel-1/compiled/test.svc.not_null_orders_order_id.5c1e2a.sql":
            b"select * from \"analytics\".\"orders\" where order_id is null",
        "svc/rel-1/compiled/model.svc.scores.py": b"def model(dbt, session):\n    return session.table('x')\n",
        "svc/rel-1/compiled/snapshot.svc.orders_snapshot.sql": b"select * from \"analytics\".\"orders\"",
    }
    assert "svc/rel-1/manifest.json" in uploads
    for _, kwargs in fake.put_object.call_args_list:
        assert kwargs["Bucket"] == "continuo"


def test_main_stores_compiled_code_as_utf8(tmp_path, monkeypatch):
    fake = _with_compiled_code(tmp_path, monkeypatch, {"nodes": {
        "model.svc.café": {"resource_type": "model", "language": "sql", "compiled_code": "select 'é' as e"},
    }})

    compile_uploader.main()

    assert _uploads(fake)["svc/rel-1/compiled/model.svc.café.sql"] == "select 'é' as e".encode("utf-8")


def test_main_stores_no_compiled_code_without_a_prefix(tmp_path, monkeypatch):
    fake = _with_compiled_code(tmp_path, monkeypatch, MANIFEST_WITH_CODE)
    monkeypatch.delenv("COMPILED_CODE_S3_PREFIX")

    compile_uploader.main()

    assert list(_uploads(fake)) == ["svc/rel-1/manifest.json"]


def test_main_refuses_a_unique_id_that_is_no_object_name(tmp_path, monkeypatch):
    fake = _with_compiled_code(tmp_path, monkeypatch, {"nodes": {
        "model.svc/../x": {"resource_type": "model", "language": "sql", "compiled_code": "select 1"},
    }})

    with pytest.raises(SystemExit) as e:
        compile_uploader.main()
    assert e.value.code == 5
    assert not [k for k in _uploads(fake) if "compiled/" in k]


def test_main_refuses_a_manifest_it_cannot_read_as_json(tmp_path, monkeypatch):
    manifest = tmp_path / "manifest.json"
    manifest.write_text("{not json")
    monkeypatch.setenv("COMPILE_MANIFEST_PATH", str(manifest))
    monkeypatch.setenv("MANIFEST_S3_URI", "s3://continuo/svc/rel-1/manifest.json")
    monkeypatch.setenv("COMPILED_CODE_S3_PREFIX", "s3://continuo/svc/rel-1/compiled/")
    monkeypatch.setattr(s3_common.boto3, "client", lambda *a, **k: mock.MagicMock())

    with pytest.raises(SystemExit) as e:
        compile_uploader.main()
    assert e.value.code == 5


def test_main_fails_when_a_compiled_code_upload_fails(tmp_path, monkeypatch):
    fake = _with_compiled_code(tmp_path, monkeypatch, MANIFEST_WITH_CODE)

    def put_object(**kwargs):
        if kwargs["Key"].endswith("model.svc.scores.py"):
            raise RuntimeError("connection refused")

    fake.put_object.side_effect = put_object

    with pytest.raises(SystemExit) as e:
        compile_uploader.main()
    assert e.value.code == 4


def test_a_missing_setting_is_logged_under_the_callers_logger(monkeypatch, caplog):
    monkeypatch.delenv("COMPILE_MANIFEST_PATH", raising=False)
    with pytest.raises(SystemExit) as e:
        compile_uploader.main()
    assert e.value.code == 2
    assert [(r.name, r.getMessage()) for r in caplog.records] == [
        ("compile_uploader", "missing required env var COMPILE_MANIFEST_PATH")]

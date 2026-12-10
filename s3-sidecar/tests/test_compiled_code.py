"""Unit tests for compiled_code: the compile Job's main container writes each
node's compiled code into one archive, which the worker stages out. It holds no
storage keys and reaches no store."""
import io
import json
import os
import stat
import tarfile

import pytest

import compiled_code  # pythonpath="." (sidecar root) in pyproject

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


def _settings(tmp_path, monkeypatch, manifest_doc) -> str:
    manifest = tmp_path / "manifest.json"
    manifest.write_text(json.dumps(manifest_doc) if isinstance(manifest_doc, dict) else manifest_doc)
    archive = tmp_path / "out" / "compiled-code.tar"
    archive.parent.mkdir()
    monkeypatch.setenv("COMPILE_MANIFEST_PATH", str(manifest))
    monkeypatch.setenv("COMPILED_CODE_ARCHIVE", str(archive))
    return str(archive)


def _members(path: str) -> dict[str, bytes]:
    with tarfile.open(path, mode="r:") as tf:
        out = {}
        for m in tf.getmembers():
            assert m.isfile(), f"{m.name} is a regular file"
            out[m.name] = tf.extractfile(m).read()
        return out


def test_writes_each_nodes_compiled_code_as_a_member_of_its_own(tmp_path, monkeypatch):
    archive = _settings(tmp_path, monkeypatch, MANIFEST_WITH_CODE)

    compiled_code.main()

    assert _members(archive) == {
        "model.svc.orders.sql": b'select o.order_id from "analytics"."stg_orders" o\n',
        "test.svc.not_null_orders_order_id.5c1e2a.sql": b"select * from \"analytics\".\"orders\" where order_id is null",
        "model.svc.scores.py": b"def model(dbt, session):\n    return session.table('x')\n",
        "snapshot.svc.orders_snapshot.sql": b"select * from \"analytics\".\"orders\"",
    }


def test_the_archive_is_readable_by_every_user_and_the_same_for_the_same_manifest(tmp_path, monkeypatch):
    archive = _settings(tmp_path, monkeypatch, MANIFEST_WITH_CODE)
    old = os.umask(0o077)
    try:
        compiled_code.main()
    finally:
        os.umask(old)
    first = open(archive, "rb").read()
    assert stat.S_IMODE(os.stat(archive).st_mode) == 0o644

    compiled_code.main()

    assert open(archive, "rb").read() == first, "the archive does not depend on when it was written"


def test_writes_compiled_code_as_utf8(tmp_path, monkeypatch):
    archive = _settings(tmp_path, monkeypatch, {"nodes": {
        "model.svc.café": {"resource_type": "model", "language": "sql", "compiled_code": "select 'é' as e"},
    }})

    compiled_code.main()

    assert _members(archive) == {"model.svc.café.sql": "select 'é' as e".encode("utf-8")}


def test_a_manifest_with_no_compiled_code_writes_an_empty_archive(tmp_path, monkeypatch):
    archive = _settings(tmp_path, monkeypatch, {"nodes": {"seed.svc.fx_rates": {"resource_type": "seed"}}})

    compiled_code.main()

    assert _members(archive) == {}


@pytest.mark.parametrize("unique_id", ["model.svc/../x", "model.svc\x01x", ""])
def test_refuses_a_unique_id_that_is_no_file_name(tmp_path, monkeypatch, unique_id):
    archive = _settings(tmp_path, monkeypatch, {"nodes": {
        unique_id: {"resource_type": "model", "language": "sql", "compiled_code": "select 1"},
    }})

    with pytest.raises(SystemExit) as e:
        compiled_code.main()
    assert e.value.code == 5
    assert not os.path.exists(archive)


def test_refuses_a_manifest_it_cannot_read_as_json(tmp_path, monkeypatch):
    _settings(tmp_path, monkeypatch, "{not json")

    with pytest.raises(SystemExit) as e:
        compiled_code.main()
    assert e.value.code == 5


def test_a_manifest_it_cannot_read_exits_3(tmp_path, monkeypatch):
    _settings(tmp_path, monkeypatch, MANIFEST_WITH_CODE)
    monkeypatch.setenv("COMPILE_MANIFEST_PATH", str(tmp_path / "nope.json"))

    with pytest.raises(SystemExit) as e:
        compiled_code.main()
    assert e.value.code == 3


def test_an_archive_it_cannot_write_exits_4(tmp_path, monkeypatch):
    _settings(tmp_path, monkeypatch, MANIFEST_WITH_CODE)
    monkeypatch.setenv("COMPILED_CODE_ARCHIVE", str(tmp_path / "no-such-folder" / "compiled-code.tar"))

    with pytest.raises(SystemExit) as e:
        compiled_code.main()
    assert e.value.code == 4


@pytest.mark.parametrize("missing", ["COMPILE_MANIFEST_PATH", "COMPILED_CODE_ARCHIVE"])
def test_a_missing_setting_exits_2_under_the_callers_logger(tmp_path, monkeypatch, caplog, missing):
    _settings(tmp_path, monkeypatch, MANIFEST_WITH_CODE)
    monkeypatch.delenv(missing)

    with pytest.raises(SystemExit) as e:
        compiled_code.main()
    assert e.value.code == 2
    assert [(r.name, r.getMessage()) for r in caplog.records] == [
        ("compiled_code", f"missing required env var {missing}")]


def test_compiled_files_names_each_node_as_the_archive_does():
    files = compiled_code.compiled_files(json.dumps(MANIFEST_WITH_CODE).encode())
    assert [f.name for f in files] == [
        "model.svc.orders.sql", "model.svc.scores.py", "snapshot.svc.orders_snapshot.sql",
        "test.svc.not_null_orders_order_id.5c1e2a.sql",
    ]
    assert io.BytesIO(files[0].body).read() == b'select o.order_id from "analytics"."stg_orders" o\n'

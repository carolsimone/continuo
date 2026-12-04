import hashlib
import json
import logging
from pathlib import Path
import pytest
from continuo_contracts import dbt
from continuo_contracts.hashing import shared_fold
from domain.contract_vocabulary import NodeType, ParseFailureKind
from domain.dormant import is_dormant
from domain.exceptions import InvalidNodeSettingError
from domain.model import FailedNode, ExcludedModel, ExclusionReason
from tests.fakes import parse_manifest

FIXTURES = Path(__file__).parent / "fixtures"


def test_parse_valid_manifest():
    nodes = parse_manifest(str(FIXTURES / "manifest_valid.json")).nodes
    assert len(nodes) == 4
    names = {n.table_name for n in nodes}
    assert names == {"orders", "users", "my_seed", "my_snapshot"}


def test_parse_sets_node_type_model():
    nodes = parse_manifest(str(FIXTURES / "manifest_valid.json")).nodes
    orders = next(n for n in nodes if n.table_name == "orders")
    assert orders.node_type == "dbt-model"


def test_parse_sets_node_type_seed():
    nodes = parse_manifest(str(FIXTURES / "manifest_valid.json")).nodes
    my_seed = next(n for n in nodes if n.table_name == "my_seed")
    assert my_seed.node_type == "dbt-seed"


def test_parse_sets_node_type_snapshot():
    nodes = parse_manifest(str(FIXTURES / "manifest_valid.json")).nodes
    my_snapshot = next(n for n in nodes if n.table_name == "my_snapshot")
    assert my_snapshot.node_type == "dbt-snapshot"


def test_parse_sets_criticality_default():
    nodes = parse_manifest(str(FIXTURES / "manifest_valid.json")).nodes
    users = next(n for n in nodes if n.table_name == "users")
    assert users.criticality == "SECONDARY"


def test_parse_sets_criticality_from_meta():
    nodes = parse_manifest(str(FIXTURES / "manifest_valid.json")).nodes
    orders = next(n for n in nodes if n.table_name == "orders")
    assert orders.criticality == "CORE"


def test_parse_sets_schedule_from_first_tag():
    nodes = parse_manifest(str(FIXTURES / "manifest_valid.json")).nodes
    assert all(n.schedule_name == "daily" for n in nodes)


def test_parse_sets_project_from_fqn():
    nodes = parse_manifest(str(FIXTURES / "manifest_valid.json")).nodes
    assert all(n.project_name == "service-1" for n in nodes)


def test_parse_excludes_a_model_missing_owner():
    nodes = parse_manifest(str(FIXTURES / "manifest_missing_owner.json")).nodes
    assert nodes == []


def test_a_model_with_an_owner_and_no_tag_is_kept_dormant():
    excluded: list[ExcludedModel] = []
    nodes = parse_manifest(str(FIXTURES / "manifest_missing_tags.json"), excluded=excluded).nodes
    (orders,) = nodes
    assert (orders.table_name, orders.schedule_name, orders.node_type) == ("orders", "", NodeType.DBT_MODEL)
    assert is_dormant(orders.node_type, orders.schedule_name)
    assert excluded == []


def test_a_snapshot_with_an_owner_and_no_tag_is_kept_dormant(tmp_path):
    path = _write_nodes(tmp_path, **{
        "snapshot.svc_a.history": _svc_a_model("history", tags=[], resource_type="snapshot"),
    })
    excluded: list[ExcludedModel] = []
    (history,) = parse_manifest(path, excluded=excluded).nodes
    assert (history.table_name, history.schedule_name, history.node_type) == ("history", "", NodeType.DBT_SNAPSHOT)
    assert is_dormant(history.node_type, history.schedule_name)
    assert excluded == []


def test_a_model_with_no_owner_and_no_tag_is_excluded_as_no_owner(tmp_path):
    path = _write_nodes(tmp_path, **{"model.svc_a.bare": _svc_a_model("bare", owner=None, tags=[])})
    excluded: list[ExcludedModel] = []
    assert parse_manifest(path, excluded=excluded).nodes == []
    assert excluded == [ExcludedModel("model.svc_a.bare", "svc-a", ExclusionReason.NO_OWNER)]


def test_an_untagged_seed_still_gets_the_seed_schedule_beside_a_dormant_model(tmp_path):
    path = _write_nodes(tmp_path, **{
        "model.svc_a.dormant": _svc_a_model("dormant", tags=[]),
        "seed.svc_a.countries": _svc_a_model("countries", tags=[], resource_type="seed"),
    })
    nodes = {n.table_name: n for n in parse_manifest(path).nodes}
    assert (nodes["countries"].schedule_name, nodes["dormant"].schedule_name) == ("seed", "")
    assert not is_dormant(nodes["countries"].node_type, nodes["countries"].schedule_name)


def test_a_dormant_models_tests_are_kept(tmp_path):
    """A test is kept when its target is tracked, and a dormant model is tracked:
    the test becomes a test node and counts against the model."""
    path = _write_nodes(tmp_path, **{
        "model.svc_a.dormant": _svc_a_model("dormant", tags=[]),
        "test.svc_a.not_null_dormant_id": {
            "resource_type": "test", "name": "not_null_dormant_id", "schema": "analytics",
            "fqn": ["svc_a", "not_null_dormant_id"], "attached_node": "model.svc_a.dormant",
            "compiled_code": "select id from analytics.dormant where id is null",
        },
    })
    nodes = {n.table_name: n for n in parse_manifest(path).nodes}
    assert sorted(nodes) == ["dormant", "not_null_dormant_id"]
    assert nodes["dormant"].test_count == 1
    test_node = nodes["not_null_dormant_id"]
    assert (test_node.node_type, test_node.schedule_name) == (NodeType.DBT_TEST, "")
    assert not is_dormant(test_node.node_type, test_node.schedule_name)


def test_parse_seed_without_tags_defaults_schedule_to_seed():
    nodes = parse_manifest(str(FIXTURES / "manifest_seed_no_tags.json")).nodes
    assert len(nodes) == 1
    assert nodes[0].schedule_name == "seed"


def test_parse_sets_source_hash_from_the_normalised_raw_code_not_the_dbt_checksum(tmp_path):
    # A model's source part is the SHA-256 of its raw_code with line endings and
    # outer whitespace normalised; dbt's own file checksum is not read.
    manifest = {
        "nodes": {
            "model.svc.users": {
                "resource_type": "model",
                "name": "users",
                "schema": "public",
                "fqn": ["svc_a"],
                "original_file_path": "models/users.sql",
                "config": {"materialized": "table", "meta": {"owner": "team-a"}},
                "tags": ["nightly"],
                "checksum": {"name": "sha256", "checksum": "deadbeefcafef00d"},
                "raw_code": "select 1\r\n",
            }
        }
    }
    path = tmp_path / "manifest.json"
    path.write_text(json.dumps(manifest))

    nodes = parse_manifest(str(path)).nodes

    assert len(nodes) == 1
    assert nodes[0].source_hash == hashlib.sha256(b"select 1").hexdigest()
    assert nodes[0].content_hash.startswith("sha256:")


def _manifest_with(raw_code: str | None) -> dict:
    node = {
        "resource_type": "model",
        "name": "users",
        "schema": "public",
        "fqn": ["svc_a"],
        "original_file_path": "models/users.sql",
        "config": {"materialized": "table", "meta": {"owner": "team-a"}},
        "tags": ["nightly"],
    }
    if raw_code is not None:
        node["raw_code"] = raw_code
    return {"nodes": {"model.svc.users": node}}


def test_parse_hashes_the_empty_text_for_a_model_without_raw_code(tmp_path):
    # A model with no raw_code still gets a source part (the SHA-256 of the empty
    # text) and a non-empty content_hash, which release-controller compares.
    path = tmp_path / "manifest.json"
    path.write_text(json.dumps(_manifest_with(raw_code=None)))

    nodes = parse_manifest(str(path)).nodes

    assert len(nodes) == 1
    assert nodes[0].source_hash == hashlib.sha256(b"").hexdigest()
    assert nodes[0].content_hash.startswith("sha256:")


def test_the_source_hash_is_deterministic_and_change_sensitive(tmp_path):
    def hash_for(raw_code, fname):
        p = tmp_path / fname
        p.write_text(json.dumps(_manifest_with(raw_code=raw_code)))
        nodes = parse_manifest(str(p)).nodes
        return nodes[0].content_hash

    h1 = hash_for("select 1", "a.json")
    h1_again = hash_for("select 1", "a_again.json")
    h2 = hash_for("select 2", "b.json")

    assert h1 == h1_again, "same source -> same hash (deterministic)"
    assert h1 != h2, "different source -> different hash (change-sensitive)"


def _manifest_with_macros(model_macros: dict[str, str]) -> dict:
    """Build a single-model manifest plus a macro graph.

    model_macros maps a macro unique_id the model directly depends on to that
    macro's source SQL. Macro-to-macro edges are added separately by the tests
    that exercise transitive resolution.
    """
    model = {
        "resource_type": "model",
        "name": "orders",
        "schema": "public",
        "fqn": ["svc_a"],
        "original_file_path": "models/orders.sql",
        "config": {"materialized": "table", "meta": {"owner": "team-a"}},
        "tags": ["nightly"],
        "checksum": {"name": "sha256", "checksum": "modelsource0001"},
        "raw_code": "select 1 as orders",
        "depends_on": {"macros": list(model_macros.keys())},
    }
    macros = {
        mid: {"unique_id": mid, "macro_sql": sql, "depends_on": {"macros": []}}
        for mid, sql in model_macros.items()
    }
    return {"nodes": {"model.svc.orders": model}, "macros": macros}


def _hash_of(manifest: dict, tmp_path, fname: str) -> str:
    p = tmp_path / fname
    p.write_text(json.dumps(manifest))
    nodes = parse_manifest(str(p)).nodes
    return nodes[0].content_hash


def test_macro_change_flips_dependent_model_hash(tmp_path):
    # A model that depends on a macro must re-fingerprint when that macro's
    # source changes, even though the model's own .sql (and dbt checksum) did not.
    before = _manifest_with_macros({"macro.svc.cents_to_dollars": "{% macro x() %}a{% endmacro %}"})
    after = _manifest_with_macros({"macro.svc.cents_to_dollars": "{% macro x() %}b{% endmacro %}"})

    h_before = _hash_of(before, tmp_path, "before.json")
    h_after = _hash_of(after, tmp_path, "after.json")

    assert h_before != h_after, "macro-only change must flip the dependent model's content_hash"


def test_unrelated_macro_change_leaves_model_hash_untouched(tmp_path):
    # Changing a macro the model does NOT depend on must not move its hash.
    base = _manifest_with_macros({"macro.svc.used": "{% macro u() %}same{% endmacro %}"})
    # Add an unrelated macro and then change it; the model still only depends on `used`.
    with_unrelated_v1 = json.loads(json.dumps(base))
    with_unrelated_v1["macros"]["macro.svc.unused"] = {
        "unique_id": "macro.svc.unused", "macro_sql": "v1", "depends_on": {"macros": []},
    }
    with_unrelated_v2 = json.loads(json.dumps(with_unrelated_v1))
    with_unrelated_v2["macros"]["macro.svc.unused"]["macro_sql"] = "v2"

    h1 = _hash_of(with_unrelated_v1, tmp_path, "u1.json")
    h2 = _hash_of(with_unrelated_v2, tmp_path, "u2.json")

    assert h1 == h2, "a change to an unrelated macro must not move the model's content_hash"


def test_transitive_macro_change_flips_model_hash(tmp_path):
    # model -> macro A -> macro B. A change to B (reached only through A) must flip
    # the model's hash, mirroring dbt's transitive state:modified.macros behaviour.
    def manifest(b_sql: str) -> dict:
        return {
            "nodes": {
                "model.svc.orders": {
                    "resource_type": "model", "name": "orders", "schema": "public",
                    "fqn": ["svc_a"], "original_file_path": "models/orders.sql",
                    "config": {"materialized": "table", "meta": {"owner": "team-a"}},
                    "tags": ["nightly"], "checksum": {"name": "sha256", "checksum": "modelsource0001"},
                    "depends_on": {"macros": ["macro.svc.a"]},
                }
            },
            "macros": {
                "macro.svc.a": {"unique_id": "macro.svc.a", "macro_sql": "calls b",
                                "depends_on": {"macros": ["macro.svc.b"]}},
                "macro.svc.b": {"unique_id": "macro.svc.b", "macro_sql": b_sql,
                                "depends_on": {"macros": []}},
            },
        }

    h_before = _hash_of(manifest("leaf v1"), tmp_path, "t1.json")
    h_after = _hash_of(manifest("leaf v2"), tmp_path, "t2.json")

    assert h_before != h_after, "a change to a transitively-reached macro must flip the model's hash"


def test_node_without_macros_has_empty_shared_code_hash(tmp_path):
    # A model with no macro dependencies gets shared_code_hash == "" and its
    # source_hash is the hash of its own raw_code, untouched by macro-folding.
    p = tmp_path / "n.json"
    p.write_text(json.dumps(_manifest_with_macros({})))
    nodes = parse_manifest(str(p)).nodes
    node = nodes[0]
    assert node.source_hash == hashlib.sha256(b"select 1 as orders").hexdigest()
    assert node.shared_code_hash == ""
    assert node.content_hash.startswith("sha256:")


def test_parse_manifest_stamps_image_tag_on_every_node(tmp_path):
    manifest = {
        "nodes": {
            "model.svc.users": {
                "resource_type": "model",
                "name": "users",
                "schema": "public",
                "fqn": ["svc_a"],
                "original_file_path": "models/users.sql",
                "config": {"materialized": "table", "meta": {"owner": "team-a"}},
                "tags": ["nightly"],
            }
        }
    }
    path = tmp_path / "manifest.json"
    path.write_text(json.dumps(manifest))

    nodes = parse_manifest(str(path), image_tag="abc123-1714300000").nodes

    assert len(nodes) == 1
    assert nodes[0].image_tag == "abc123-1714300000"


def test_parse_manifest_captures_original_file_path(tmp_path):
    manifest = {
        "nodes": {
            "model.svc.stg_orders": {
                "resource_type": "model",
                "name": "stg_orders",
                "schema": "analytics",
                "fqn": ["svc", "staging", "stg_orders"],
                "original_file_path": "models/staging/stg_orders.sql",
                "config": {"materialized": "table", "meta": {"owner": "team-a"}},
                "tags": ["daily"],
            }
        }
    }
    path = tmp_path / "manifest.json"
    path.write_text(json.dumps(manifest))

    nodes = parse_manifest(str(path)).nodes

    assert len(nodes) == 1
    assert nodes[0].original_file_path == "models/staging/stg_orders.sql"


def _minimal_node(name: str, schema: str, fqn: list, owner: str, tags: list) -> dict:
    return {
        "resource_type": "model",
        "name": name,
        "schema": schema,
        "fqn": fqn,
        "original_file_path": f"models/{name}.sql",
        "config": {"materialized": "table", "meta": {"owner": owner}},
        "tags": tags,
    }


def _write(tmp_path, manifest: dict) -> str:
    path = tmp_path / "manifest.json"
    path.write_text(json.dumps(manifest))
    return str(path)


def test_parse_manifest_drops_local_stub_nodes(tmp_path):
    manifest = {
        "macros": {},
        "nodes": {
            "model.svc.keep": _minimal_node(name="keep", schema="analytics", fqn=["svc", "keep"], owner="o", tags=["daily"]),
            "model.svc.stub": _minimal_node(name="stub", schema="analytics", fqn=["svc", "stub"], owner="o", tags=["daily", "local_stub"]),
        },
    }
    path = _write(tmp_path, manifest)
    nodes = parse_manifest(path, "v1").nodes
    names = {n.table_name for n in nodes}
    assert "keep" in names
    assert "stub" not in names


def _node(**over):
    node = {
        "resource_type": "model",
        "name": "revenue",
        "schema": "analytics",
        "fqn": ["service_a", "revenue"],
        "tags": ["daily"],
        "checksum": {"checksum": "abc123"},
        "raw_code": "select 1 as x",
        "compiled_code": "select 1 as x",
        "config": {"meta": {"owner": "team-a"}, "materialized": "table"},
        "depends_on": {"macros": [], "nodes": []},
        "original_file_path": "models/revenue.sql",
    }
    node.update(over)
    return node


def _manifest_path(tmp_path, nodes, macros=None, name="manifest.json"):
    p = tmp_path / name
    p.write_text(json.dumps({"nodes": nodes, "macros": macros or {}}))
    return str(p)


def test_out_of_file_config_change_flips_content_hash(tmp_path):
    table = _manifest_path(tmp_path, {"model.svc.revenue": _node()}, name="a.json")
    incr = _manifest_path(
        tmp_path,
        {"model.svc.revenue": _node(config={"meta": {"owner": "team-a"}, "materialized": "incremental"})},
        name="b.json",
    )
    (n1,) = parse_manifest(table, "v1").nodes
    (n2,) = parse_manifest(incr, "v1").nodes
    assert n1.source_hash == n2.source_hash          # file bytes identical
    assert n1.config_hash != n2.config_hash
    assert n1.content_hash != n2.content_hash        # the gate now sees it


def test_denylisted_config_keys_do_not_flip_hash(tmp_path):
    base = _manifest_path(tmp_path, {"model.svc.revenue": _node()}, name="a.json")
    noisy = _manifest_path(
        tmp_path,
        {"model.svc.revenue": _node(config={
            "meta": {"owner": "someone-else"}, "materialized": "table",
            "tags": ["x"], "docs": {"show": False}, "description": "d", "grants": {"select": ["r"]},
        })},
        name="b.json",
    )
    (n1,) = parse_manifest(base, "v1").nodes
    (n2,) = parse_manifest(noisy, "v1").nodes
    assert n1.content_hash == n2.content_hash


def test_unknown_config_key_participates(tmp_path):
    base = _manifest_path(tmp_path, {"model.svc.revenue": _node()}, name="a.json")
    future = _manifest_path(
        tmp_path,
        {"model.svc.revenue": _node(config={"meta": {"owner": "team-a"}, "materialized": "table",
                                            "some_future_key": True})},
        name="b.json",
    )
    (n1,) = parse_manifest(base, "v1").nodes
    (n2,) = parse_manifest(future, "v1").nodes
    assert n1.content_hash != n2.content_hash


def test_transitive_shared_code_change_flips_hash(tmp_path):
    macros_v1 = {
        "macro.svc.m1": {"macro_sql": "select 1", "depends_on": {"macros": ["macro.svc.m2"]}},
        "macro.svc.m2": {"macro_sql": "select 2", "depends_on": {"macros": []}},
    }
    macros_v2 = {
        "macro.svc.m1": {"macro_sql": "select 1", "depends_on": {"macros": ["macro.svc.m2"]}},
        "macro.svc.m2": {"macro_sql": "select 2 -- edited", "depends_on": {"macros": []}},
    }
    node = _node(depends_on={"macros": ["macro.svc.m1"], "nodes": []})
    p1 = _manifest_path(tmp_path, {"model.svc.revenue": node}, macros_v1, name="a.json")
    p2 = _manifest_path(tmp_path, {"model.svc.revenue": node}, macros_v2, name="b.json")
    (n1,) = parse_manifest(p1, "v1").nodes
    (n2,) = parse_manifest(p2, "v1").nodes
    assert n1.source_hash == n2.source_hash
    assert n1.shared_code_hash == shared_fold({"macro.svc.m1": hashlib.sha256(b"select 1").hexdigest(),
                                               "macro.svc.m2": hashlib.sha256(b"select 2").hexdigest()})
    assert n1.shared_code_hash != n2.shared_code_hash
    assert n1.content_hash != n2.content_hash


def test_shared_code_map_covers_transitive_units(tmp_path):
    macros = {
        "macro.svc.m1": {"macro_sql": "select 1", "depends_on": {"macros": ["macro.svc.m2"]}},
        "macro.svc.m2": {"macro_sql": "select 2", "depends_on": {"macros": []}},
        "macro.svc.unused": {"macro_sql": "select 9", "depends_on": {"macros": []}},
    }
    node = _node(depends_on={"macros": ["macro.svc.m1"], "nodes": []})
    p = _manifest_path(tmp_path, {"model.svc.revenue": node}, macros)
    parsed = parse_manifest(p, "v1")
    (n,), shared = parsed.nodes, parsed.shared_code
    assert set(shared) == {"macro.svc.m1", "macro.svc.m2"}   # unused macro excluded
    assert shared["macro.svc.m1"]["source"] == "select 1"
    assert shared["macro.svc.m1"]["depends_on"] == ["macro.svc.m2"]
    assert shared["macro.svc.m2"]["checksum"] == hashlib.sha256(b"select 2").hexdigest()
    assert n.code_unit_ids == ["macro.svc.m1", "macro.svc.m2"]   # every folded unit


def test_node_carries_new_fields(tmp_path):
    p = _manifest_path(tmp_path, {"model.svc.revenue": _node()})
    parsed = parse_manifest(p, "v1")
    (n,), shared = parsed.nodes, parsed.shared_code
    assert n.runtime == "dbt"
    assert n.raw_code == "select 1 as x"
    assert n.config["materialized"] == "table"
    assert n.source_hash and n.config_hash
    assert n.shared_code_hash == ""                          # no shared-code deps
    assert n.content_hash.startswith("sha256:")
    assert shared == {}


def test_parser_fills_dependency_sqls_and_compiled_code_from_compiled_code(tmp_path):
    node = _minimal_node(name="orders", schema="public", fqn=["svc", "orders"], owner="o", tags=["daily"])
    node["compiled_code"] = "select 1 as x"
    manifest = {"nodes": {"model.svc.orders": node}}
    manifest_path = _write(tmp_path, manifest)

    nodes = parse_manifest(manifest_path, "v1").nodes

    model = next(n for n in nodes if n.node_type == "dbt-model")
    assert model.dependency_sqls == ["select 1 as x"]
    assert model.compiled_code == "select 1 as x"


def test_parser_seed_yields_empty_dependency_sqls():
    # Seed nodes have no compiled_code; manifest_valid.json's my_seed already
    # carries compiled_code="", so no extra fixture needs to be built here.
    nodes = parse_manifest(str(FIXTURES / "manifest_valid.json")).nodes

    seed = next(n for n in nodes if n.node_type == "dbt-seed")
    assert seed.dependency_sqls == []
    assert seed.compiled_code == ""


def test_parse_reads_alias_when_present(tmp_path):
    # dbt writes to <schema>.<alias>, not <schema>.<name>, when a node
    # overrides its alias; resolved_relation must carry that override so the
    # duplicate-relation gate groups on the relation actually written.
    node = _minimal_node(name="orders_v2", schema="analytics", fqn=["svc", "orders_v2"],
                          owner="o", tags=["daily"])
    node["alias"] = "orders"
    manifest = {"nodes": {"model.svc.orders_v2": node}}
    path = _write(tmp_path, manifest)

    nodes = parse_manifest(path, "v1").nodes

    assert len(nodes) == 1
    assert nodes[0].table_name == "orders_v2"
    assert nodes[0].resolved_relation == "orders"
    assert nodes[0].resolved_relation_id == "analytics.orders"


def test_parse_falls_back_to_name_when_alias_absent(tmp_path):
    # None of the hand-written fixtures declare `alias` — this pins the
    # fallback that keeps them (and any real manifest node with no alias
    # override) resolving to their own declared name.
    node = _minimal_node(name="orders", schema="analytics", fqn=["svc", "orders"],
                          owner="o", tags=["daily"])
    manifest = {"nodes": {"model.svc.orders": node}}
    path = _write(tmp_path, manifest)

    nodes = parse_manifest(path, "v1").nodes

    assert len(nodes) == 1
    assert nodes[0].resolved_relation == "orders"
    assert nodes[0].resolved_relation_id == "analytics.orders"


def _timeout_node(**meta):
    return _node(config={"meta": {"owner": "o", **meta}, "materialized": "table"})


def test_parse_reads_the_timeout_dbt_resolved_into_config_meta(tmp_path):
    path = _manifest_path(tmp_path, {"model.svc.revenue": _timeout_node(timeout_minutes=480)})
    (node,) = parse_manifest(path, "v1").nodes
    assert node.timeout_seconds == 28800


def test_parse_leaves_an_undeclared_timeout_unset(tmp_path):
    path = _manifest_path(tmp_path, {"model.svc.revenue": _timeout_node()})
    (node,) = parse_manifest(path, "v1").nodes
    assert node.timeout_seconds is None


@pytest.mark.parametrize("value", [0, 10081, -5, "2h", "120", 1.5, True])
def test_a_bad_timeout_is_an_invalid_contract_naming_the_node(tmp_path, value):
    """The timeout's range is a contract rule: a value outside it fails the node's
    contract, and the node is one failed node of the parse, not a node."""
    path = _manifest_path(tmp_path, {"model.svc.revenue": _timeout_node(timeout_minutes=value)})
    parsed = parse_manifest(path, "v1")
    assert parsed.nodes == []
    assert parsed.failed == (FailedNode(
        node_id="analytics.revenue",
        kind=ParseFailureKind.INVALID_CONTRACT,
        project="service-a",
        file_path="models/revenue.sql",
        node_type=NodeType.DBT_MODEL,
        detail=f"customProperties[4].value: `timeoutMinutes` is {value!r}, it must be an integer number"
               " of minutes from 1 to 10080",
    ),)


@pytest.mark.parametrize("value", [[], {}, ""])
def test_an_empty_timeout_is_no_timeout(tmp_path, value):
    """The contract leaves out a field with no value, so an empty timeout is read as
    none declared."""
    path = _manifest_path(tmp_path, {"model.svc.revenue": _timeout_node(timeout_minutes=value)})
    parsed = parse_manifest(path, "v1")
    assert parsed.failed == ()
    (node,) = parsed.nodes
    assert node.timeout_seconds is None


def test_parse_ignores_a_bad_timeout_on_a_node_it_drops(tmp_path):
    dropped = _node(
        tags=["local_stub"],
        config={"meta": {"owner": "o", "timeout_minutes": "2h"}, "materialized": "table"},
    )
    path = _manifest_path(tmp_path, {"model.svc.revenue": dropped})
    nodes = parse_manifest(path, "v1").nodes
    assert nodes == []


def test_a_timeout_change_keeps_the_content_hash(tmp_path):
    hashes = []
    for name, meta in (("a", {"timeout_minutes": 120}), ("b", {"timeout_minutes": 480}), ("c", {})):
        path = _manifest_path(
            tmp_path, {"model.svc.revenue": _timeout_node(**meta)}, name=f"{name}.json"
        )
        (node,) = parse_manifest(path, "v1").nodes
        hashes.append(node.content_hash)
    assert hashes[0] == hashes[1] == hashes[2]


@pytest.mark.parametrize("meta", [None, {}])
def test_parse_excludes_a_model_without_meta_owner_whether_meta_is_null_or_empty(tmp_path, meta):
    # dbt serialises an unset meta as an explicit null in some versions; it must
    # read as "no owner" (the model is excluded), not raise a non-retryable error.
    node = _node()
    node["config"]["meta"] = meta
    path = _manifest_path(tmp_path, {"model.svc.revenue": node})
    nodes = parse_manifest(path, "v1").nodes
    assert nodes == []


def _write_nodes(tmp_path, **nodes) -> str:
    path = tmp_path / "manifest.json"
    path.write_text(json.dumps({"macros": {}, "nodes": nodes}))
    return str(path)


# What dbt writes for every node of each resource type: its materialization and the
# file it is declared in.
_MATERIALIZED = {"model": "table", "seed": "seed", "snapshot": "snapshot"}
_FILE_PATH = {"model": "models/{}.sql", "seed": "seeds/{}.csv", "snapshot": "snapshots/{}.sql"}


def _svc_a_model(name, *, owner="team-a", tags=("daily",), **over):
    resource_type = over.get("resource_type", "model")
    node = {
        "resource_type": "model",
        "name": name,
        "schema": "analytics",
        "fqn": ["svc_a", name],
        "tags": list(tags),
        "original_file_path": _FILE_PATH[resource_type].format(name),
        "config": {"materialized": _MATERIALIZED[resource_type], "meta": {"owner": owner} if owner else {}},
        "checksum": {"checksum": name},
    }
    node.update(over)
    return node


def test_a_test_node_is_skipped_by_the_first_pass_without_a_log_line(tmp_path, caplog):
    path = _write_nodes(
        tmp_path,
        **{
            "model.svc_a.kept": _svc_a_model("kept"),
            "test.svc_a.not_null_kept_id": {
                "resource_type": "test", "name": "not_null_kept_id", "schema": "analytics",
                "fqn": ["svc_a", "not_null_kept_id"], "attached_node": "model.svc_a.kept",
                "compiled_code": "select id from analytics.kept where id is null",
            },
        },
    )
    with caplog.at_level(logging.DEBUG, logger="service.parser"):
        parse_manifest(path)
    assert not [r for r in caplog.records if getattr(r, "node_id", "") == "test.svc_a.not_null_kept_id"]


def test_an_unsupported_resource_type_is_logged_at_debug_with_its_node_id(tmp_path, caplog):
    path = _write_nodes(
        tmp_path,
        **{"analysis.svc_a.report": {"resource_type": "analysis", "name": "report", "fqn": ["svc_a", "report"]}},
    )
    with caplog.at_level(logging.DEBUG, logger="service.parser"):
        parse_manifest(path)
    (record,) = [r for r in caplog.records if r.name == "service.parser"]
    assert (record.levelno, record.node_id) == (logging.DEBUG, "analysis.svc_a.report")


def test_the_gates_report_each_excluded_model_and_its_reason_without_a_warning(tmp_path, caplog):
    path = _write_nodes(
        tmp_path,
        **{
            "model.svc_a.kept": _svc_a_model("kept"),
            "model.svc_a.no_owner": _svc_a_model("no_owner", owner=None),
            "model.svc_a.stub": _svc_a_model("stub", tags=["local_stub"]),
            "model.svc_a.untagged": _svc_a_model("untagged", tags=[]),
        },
    )
    excluded: list[ExcludedModel] = []
    with caplog.at_level(logging.DEBUG, logger="service.parser"):
        nodes = parse_manifest(path, excluded=excluded).nodes
    assert [n.table_name for n in nodes] == ["kept", "untagged"]
    assert excluded == [
        ExcludedModel("model.svc_a.no_owner", "svc-a", ExclusionReason.NO_OWNER),
        ExcludedModel("model.svc_a.stub", "svc-a", ExclusionReason.LOCAL_STUB),
    ]
    assert not [r for r in caplog.records if r.levelno >= logging.WARNING]


def test_an_excluded_model_with_no_fqn_is_reported_with_an_empty_project(tmp_path):
    bare = _svc_a_model("bare", owner=None)
    del bare["fqn"]
    excluded: list[ExcludedModel] = []
    parse_manifest(_write_nodes(tmp_path, **{"model.svc_a.bare": bare}), excluded=excluded)
    assert excluded == [ExcludedModel("model.svc_a.bare", "", ExclusionReason.NO_OWNER)]


PACKAGE_FIXTURE = FIXTURES / "manifest_installed_package.json"


def _write_manifest(tmp_path, nodes, *, metadata=None) -> str:
    """A manifest of `nodes`, with a `metadata` block when one is given."""
    manifest = {"macros": {}, "nodes": nodes}
    if metadata is not None:
        manifest["metadata"] = metadata
    path = tmp_path / "manifest.json"
    path.write_text(json.dumps(manifest))
    return str(path)


def _package_node(name, *, package="evalpkg", owner="finance", tags=(), resource_type="model"):
    """A node of the dbt package `package` as dbt writes it: its fqn starts with
    the package's name."""
    return _svc_a_model(name, owner=owner, tags=tags, resource_type=resource_type,
                        package_name=package, fqn=[package, name])


def _parse_package_fixture(**options):
    excluded: list[ExcludedModel] = []
    nodes = parse_manifest(str(PACKAGE_FIXTURE), excluded=excluded, **options).nodes
    return {n.table_name: n for n in nodes}, excluded


def test_an_untagged_node_of_an_installed_package_is_excluded():
    """dbt applies a project's top-level `models: +meta` to the models of its
    installed packages too, so such a model has an owner. With no tag it is left
    out: it belongs to the package, not to the project the manifest is of."""
    nodes, excluded = _parse_package_fixture()
    assert sorted(nodes) == ["countries", "monthly_report", "orders"]
    assert excluded == [
        ExcludedModel("model.evalpkg.pkg_model", "evalpkg", ExclusionReason.INSTALLED_PACKAGE),
        ExcludedModel("seed.evalpkg.pkg_seed", "evalpkg", ExclusionReason.INSTALLED_PACKAGE),
        ExcludedModel("model.evalpkg.pkg_no_owner", "evalpkg", ExclusionReason.NO_OWNER),
    ]


def test_an_untagged_node_of_the_project_is_kept_beside_an_installed_package():
    nodes, _ = _parse_package_fixture()
    report, countries = nodes["monthly_report"], nodes["countries"]
    assert (report.project_name, report.schedule_name) == ("shop-core", "")
    assert is_dormant(report.node_type, report.schedule_name)
    assert (countries.project_name, countries.schedule_name) == ("shop-core", "seed")


def test_a_tagged_node_of_an_installed_package_is_kept_for_the_project_check(tmp_path):
    """A tag on a package's node is a choice to schedule it, so the parse keeps
    it under the package's project and the handler's project check refuses it."""
    path = _write_manifest(tmp_path, {"model.evalpkg.pkg_daily": _package_node("pkg_daily", tags=["daily"])},
                           metadata={"project_name": "shop_core"})
    excluded: list[ExcludedModel] = []
    (node,) = parse_manifest(path, excluded=excluded).nodes
    assert (node.project_name, node.schedule_name) == ("evalpkg", "daily")
    assert excluded == []


def test_the_owner_and_local_stub_gates_run_before_the_package_gate(tmp_path):
    path = _write_manifest(tmp_path, {
        "model.evalpkg.bare": _package_node("bare", owner=None),
        "model.evalpkg.stub": _package_node("stub", tags=["local_stub"]),
    }, metadata={"project_name": "shop_core"})
    excluded: list[ExcludedModel] = []
    assert parse_manifest(path, excluded=excluded).nodes == []
    assert excluded == [
        ExcludedModel("model.evalpkg.bare", "evalpkg", ExclusionReason.NO_OWNER),
        ExcludedModel("model.evalpkg.stub", "evalpkg", ExclusionReason.LOCAL_STUB),
    ]


@pytest.mark.parametrize("top_level", [
    {}, {"metadata": None}, {"metadata": {}}, {"metadata": {"project_name": ""}}, {"metadata": {"project_name": None}},
])
def test_with_no_project_known_no_model_is_excluded_as_a_package_model(tmp_path, top_level):
    """Without the manifest's project name or a declared project the parse cannot
    tell the project from a package, so it keeps the node and no project check
    follows. A release never parses this way: its manifest_keys entry requires a
    project for every manifest, so the project is always known there."""
    manifest = {"macros": {}, "nodes": {"model.evalpkg.pkg_model": _package_node("pkg_model")}, **top_level}
    path = tmp_path / "manifest.json"
    path.write_text(json.dumps(manifest))
    excluded: list[ExcludedModel] = []
    (node,) = parse_manifest(str(path), excluded=excluded).nodes
    assert (node.project_name, node.schedule_name) == ("evalpkg", "")
    assert excluded == []


def test_the_declared_project_names_the_project_when_the_manifest_does_not(tmp_path):
    path = _write_manifest(tmp_path, {
        "model.shop_core.report": _package_node("report", package="shop_core"),
        "model.evalpkg.pkg_model": _package_node("pkg_model"),
    })
    excluded: list[ExcludedModel] = []
    nodes = parse_manifest(path, excluded=excluded, declared_project="shop-core").nodes
    assert [(n.table_name, n.schedule_name) for n in nodes] == [("report", "")]
    assert excluded == [ExcludedModel("model.evalpkg.pkg_model", "evalpkg", ExclusionReason.INSTALLED_PACKAGE)]


def test_the_manifests_own_project_name_wins_over_the_declared_project():
    """A declared project that differs from the manifest's project (a misnamed
    project, which the handler's project check refuses) does not turn the
    project's own untagged nodes into package nodes."""
    nodes, excluded = _parse_package_fixture(declared_project="billing")
    assert sorted(nodes) == ["countries", "monthly_report", "orders"]
    assert [s.reason for s in excluded] == [
        ExclusionReason.INSTALLED_PACKAGE, ExclusionReason.INSTALLED_PACKAGE, ExclusionReason.NO_OWNER]


def test_a_model_counts_its_declared_columns(tmp_path):
    columns = {name: {"name": name} for name in ("id", "amount", "created_at")}
    path = _write_nodes(tmp_path, **{"model.svc_a.wide": _svc_a_model("wide", columns=columns)})
    nodes = parse_manifest(path).nodes
    assert nodes[0].declared_columns == 3


def test_a_model_with_no_columns_block_declares_none(tmp_path):
    nodes = parse_manifest(_write_nodes(tmp_path, **{"model.svc_a.bare": _svc_a_model("bare")})).nodes
    assert nodes[0].declared_columns == 0


@pytest.mark.parametrize("resource_type, value, expected", [
    ("seed", True, True),
    ("seed", False, False),
    ("seed", "true", None),
    ("seed", None, None),
    ("model", True, None),
])
def test_full_refresh_is_a_seeds_boolean_setting(tmp_path, resource_type, value, expected):
    config = {"meta": {"owner": "team-a"}, "materialized": resource_type}
    if value is not None:
        config["full_refresh"] = value
    path = _manifest_path(tmp_path, {f"{resource_type}.svc.revenue": _node(resource_type=resource_type, config=config)})
    (parsed,) = parse_manifest(path, "v1").nodes
    assert parsed.full_refresh is expected


def _project_model(name="orders", **over):
    """A node of the project `shop_core`, whose fqn starts with the project's name."""
    return _svc_a_model(name, **{"fqn": ["shop_core", name], **over})


def _without(node, *keys):
    return {key: value for key, value in node.items() if key not in keys}


VARIANTS = {
    "tagged project model": _project_model(),
    "untagged project model": _project_model(tags=[]),
    "untagged project seed": _project_model("countries", tags=[], resource_type="seed"),
    "untagged project snapshot": _project_model("history", tags=[], resource_type="snapshot"),
    "versioned project model": _project_model(version=2),
    "model with no tags key": _without(_project_model(), "tags"),
    "no owner": _project_model(owner=None),
    "empty owner": _project_model(config={"meta": {"owner": ""}}),
    "no config": _without(_project_model(), "config"),
    "null config": _project_model(config=None),
    "list config": _project_model(config=[]),
    "null meta": _project_model(config={"meta": None}),
    "string meta": _project_model(config={"meta": "team-a"}),
    "local stub": _project_model(tags=["local_stub"]),
    "local stub among tags": _project_model(tags=["daily", "local_stub"]),
    "local stub with no owner": _project_model(owner=None, tags=["local_stub"]),
    "untagged package model": _package_node("pkg_model"),
    "untagged package seed": _package_node("pkg_seed", resource_type="seed"),
    "tagged package model": _package_node("pkg_daily", tags=["daily"]),
    "package local stub": _package_node("pkg_stub", tags=["local_stub"]),
    "untagged package model with no owner": _package_node("pkg_bare", owner=None),
    "untagged model with no fqn": _without(_project_model(tags=[]), "fqn"),
    "untagged model with an empty fqn": _project_model(tags=[], fqn=[]),
}


def _library_gate(node):
    return dbt.skip_reason(json.loads(json.dumps(node)), project="shop-core")


def test_the_variants_reach_every_gate_and_the_kept_case():
    assert {_library_gate(node) for node in VARIANTS.values()} == {None, *dbt.SKIP_REASONS}


@pytest.mark.parametrize("node", VARIANTS.values(), ids=VARIANTS.keys())
def test_the_parser_excludes_exactly_what_the_library_skips(tmp_path, node):
    node_id = f"{node['resource_type']}.shop_core.variant"
    path = _write_manifest(tmp_path, {node_id: node}, metadata={"project_name": "shop_core"})
    reason = _library_gate(node)
    excluded: list[ExcludedModel] = []

    kept = parse_manifest(path, excluded=excluded).nodes

    if reason is None:
        assert excluded == []
        (parsed,) = kept
        library_node = json.loads(json.dumps(node))
        assert (parsed.project_name, parsed.schedule_name, parsed.table_name) == (
            dbt.node_project(library_node), dbt.schedule(library_node), dbt.table_name(library_node))
    else:
        assert kept == []
        assert [(s.node_id, s.reason.value) for s in excluded] == [(node_id, reason)]


@pytest.mark.parametrize("version, table", [
    (2, "orders.v2"), ("2", "orders.v2"), ("", "orders"), (None, "orders"),
])
def test_a_versioned_model_is_a_node_named_with_its_version(tmp_path, version, table):
    path = _write_nodes(tmp_path, **{"model.svc_a.orders": _svc_a_model("orders", version=version)})
    (parsed,) = parse_manifest(path).nodes
    assert parsed.table_name == table


@pytest.mark.parametrize("changes, name, project, message", [
    ({"tags": "daily"}, "analytics.bad", "svc-a", "model.svc_a.bad: tags must be a list of strings, got str"),
    ({"tags": ["daily", 3]}, "analytics.bad", "svc-a", "model.svc_a.bad: tags[1] must be a string, got int"),
    ({"fqn": "svc_a"}, "analytics.bad", "", "model.svc_a.bad: fqn must be a list, got str"),
    ({"fqn": [5]}, "analytics.bad", "", "model.svc_a.bad: fqn[0] must be a string, got int"),
    ({"name": ""}, "model.svc_a.bad", "svc-a",
     "model.svc_a.bad: name must be a non-empty string, got an empty string"),
    ({"version": True}, "model.svc_a.bad", "svc-a",
     "model.svc_a.bad: version must be a string or a number, got bool"),
])
def test_a_node_field_the_library_cannot_read_is_an_invalid_contract(tmp_path, changes, name, project, message):
    """A node the no-owner gate lets through, whose `tags`, `fqn`, `name` or `version` is
    not the shape dbt writes, has no contract: it is one failed node of the parse, named by
    its unique_id when that can be read (else by its manifest id), with the library's
    message, which names the node as the manifest does, as its detail."""
    node = _svc_a_model("bad")
    node.update(changes)
    parsed = parse_manifest(_write_nodes(tmp_path, **{"model.svc_a.bad": node}))
    assert parsed.nodes == []
    assert parsed.failed == (FailedNode(
        node_id=name, kind=ParseFailureKind.INVALID_CONTRACT, project=project,
        file_path="models/bad.sql", node_type=NodeType.DBT_MODEL, detail=message,
    ),)


@pytest.mark.parametrize("fqn", [None, []])
def test_a_kept_node_with_no_fqn_entry_is_an_invalid_artifact(tmp_path, fqn):
    """dbt writes an fqn for every node. A node the gates keep with none does not say
    which project it belongs to, so the parse refuses the artifact."""
    node = _without(_svc_a_model("bad"), "fqn")
    if fqn is not None:
        node["fqn"] = fqn
    with pytest.raises(InvalidNodeSettingError) as raised:
        parse_manifest(_write_nodes(tmp_path, **{"model.svc_a.bad": node}))
    assert str(raised.value) == "model.svc_a.bad: fqn must be a non-empty list of strings"


def test_a_test_node_with_no_fqn_entry_is_an_invalid_artifact(tmp_path):
    test_node = {
        "resource_type": "test", "name": "not_null_kept_id", "schema": "analytics", "fqn": [],
        "attached_node": "model.svc_a.kept", "compiled_code": "select id from analytics.kept where id is null",
    }
    path = _write_nodes(tmp_path, **{"model.svc_a.kept": _svc_a_model("kept"), "test.svc_a.not_null": test_node})
    with pytest.raises(InvalidNodeSettingError) as raised:
        parse_manifest(path)
    assert str(raised.value) == "test.svc_a.not_null: fqn must be a non-empty list of strings"


def test_a_project_name_that_is_not_a_string_is_an_invalid_artifact(tmp_path):
    path = _write_manifest(tmp_path, {"model.svc_a.m": _svc_a_model("m")}, metadata={"project_name": 7})
    with pytest.raises(InvalidNodeSettingError) as raised:
        parse_manifest(path)
    assert str(raised.value) == "manifest: metadata.project_name must be a string, got int"


@pytest.mark.parametrize("fqn", ["svc_a", [], [5], None])
def test_the_report_of_an_excluded_model_never_raises_on_its_fqn(tmp_path, fqn):
    bare = _svc_a_model("bare", owner=None, fqn=fqn)
    excluded: list[ExcludedModel] = []
    parse_manifest(_write_nodes(tmp_path, **{"model.svc_a.bare": bare}), excluded=excluded)
    assert excluded == [ExcludedModel("model.svc_a.bare", "", ExclusionReason.NO_OWNER)]

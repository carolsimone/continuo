import ast
import hashlib
import io
import json
import pathlib

import compile_extras


def _manifest(tmp_path, csv_bytes=b"id,name\n1,a\n", delimiter=None, root_path=True):
    seeds = tmp_path / "seeds"
    seeds.mkdir()
    (seeds / "seed_users.csv").write_bytes(csv_bytes)
    (tmp_path / "dbt_project.yml").write_text("name: core\nflags:\n  send_anonymous_usage_stats: false\n")
    cfg = {"column_types": {"id": "integer"}}
    if delimiter:
        cfg["delimiter"] = delimiter
    node = {"resource_type": "seed", "original_file_path": "seeds/seed_users.csv", "config": cfg}
    if root_path:
        node["root_path"] = str(tmp_path)
    return {"metadata": {"adapter_type": "postgres"}, "nodes": {"seed.core.seed_users": node}}


def test_seed_bytes_are_hashed_raw(tmp_path):
    raw = b"\xef\xbb\xbfid,name\r\n1,a  \r\n"
    doc = compile_extras.build_extras(_manifest(tmp_path, raw), str(tmp_path), "core", "rel-1")
    assert doc["seeds"]["seed.core.seed_users"]["sha256"] == hashlib.sha256(raw).hexdigest()


def test_header_strips_the_bom_and_honours_the_delimiter(tmp_path):
    raw = b'\xef\xbb\xbfid;"full, name"\n1;a\n'
    doc = compile_extras.build_extras(_manifest(tmp_path, raw, delimiter=";"), str(tmp_path), "core", "rel-1")
    assert doc["seeds"]["seed.core.seed_users"]["header"] == ["id", "full, name"]


def test_extras_carry_column_types_flags_and_identity(tmp_path):
    doc = compile_extras.build_extras(_manifest(tmp_path), str(tmp_path), "core", "rel-1")
    assert doc["version"] == 1 and doc["project"] == "core" and doc["release_id"] == "rel-1"
    assert doc["seeds"]["seed.core.seed_users"]["column_types"] == {"id": "integer"}
    assert doc["project_flags"] == {"send_anonymous_usage_stats": False}


def test_a_seed_without_root_path_is_read_from_the_project_dir(tmp_path):
    doc = compile_extras.build_extras(_manifest(tmp_path, root_path=False), str(tmp_path), "core", "rel-1")
    assert "seed.core.seed_users" in doc["seeds"]


def test_a_project_without_flags_or_seeds(tmp_path):
    (tmp_path / "dbt_project.yml").write_text("name: core\n")
    doc = compile_extras.build_extras({"metadata": {}, "nodes": {}}, str(tmp_path), "core", "rel-1")
    assert doc["seeds"] == {} and doc["project_flags"] == {}


def test_packages_name_the_installed_dbt_distributions(monkeypatch):
    versions = {"dbt-core": "1.12.0b1", "dbt-adapters": "1.24.5", "dbt-common": "1.39.0", "dbt-postgres": "1.10.0"}
    monkeypatch.setattr(compile_extras, "_version", versions.get)
    assert compile_extras.installed_packages("postgres") == versions


def test_main_fails_without_dbt_core(tmp_path, monkeypatch):
    monkeypatch.setattr(compile_extras, "_version", lambda dist: None)
    (tmp_path / "m.json").write_text(json.dumps(_manifest(tmp_path)))
    rc = compile_extras.main(["--manifest", str(tmp_path / "m.json"), "--project-dir", str(tmp_path),
                              "--project", "core", "--release-id", "rel-1", "--out", str(tmp_path / "x.json")])
    assert rc == 1 and not (tmp_path / "x.json").exists()


def test_main_fails_without_dbt_project_yml(tmp_path, monkeypatch):
    monkeypatch.setattr(compile_extras, "_version", lambda dist: "1.0")
    (tmp_path / "m.json").write_text(json.dumps({"metadata": {}, "nodes": {}}))
    rc = compile_extras.main(["--manifest", str(tmp_path / "m.json"), "--project-dir", str(tmp_path / "nope"),
                              "--project", "core", "--release-id", "rel-1", "--out", str(tmp_path / "x.json")])
    assert rc == 1


# The script runs on the team image's Python, which can be 3.9, while these tests run on 3.14.
def test_the_script_parses_as_python_3_9():
    ast.parse(pathlib.Path(compile_extras.__file__).read_text(), feature_version=(3, 9))


def _project_with_package_seed(tmp_path, project_yml="name: core\n", install_dir="dbt_packages"):
    """A root project and an installed package, each with seeds/shared.csv holding different bytes."""
    (tmp_path / "dbt_project.yml").write_text(project_yml)
    (tmp_path / "seeds").mkdir()
    (tmp_path / "seeds" / "shared.csv").write_bytes(b"root_col\n1\n")
    pkg_seeds = tmp_path / install_dir / "pkg" / "seeds"
    pkg_seeds.mkdir(parents=True)
    (pkg_seeds / "shared.csv").write_bytes(b"pkg_col\n2\n")
    node = {
        "resource_type": "seed",
        "package_name": "pkg",
        "original_file_path": "seeds/shared.csv",
        "config": {},
    }
    return {"metadata": {}, "nodes": {"seed.pkg.shared": node}}


def test_a_package_seed_is_read_from_the_installed_package(tmp_path):
    manifest = _project_with_package_seed(tmp_path)
    doc = compile_extras.build_extras(manifest, str(tmp_path), "core", "rel-1")
    seed = doc["seeds"]["seed.pkg.shared"]
    assert seed["sha256"] == hashlib.sha256(b"pkg_col\n2\n").hexdigest()
    assert seed["header"] == ["pkg_col"]


def test_a_package_seed_honours_packages_install_path(tmp_path):
    manifest = _project_with_package_seed(
        tmp_path, project_yml="name: core\npackages-install-path: vendor\n", install_dir="vendor"
    )
    doc = compile_extras.build_extras(manifest, str(tmp_path), "core", "rel-1")
    assert doc["seeds"]["seed.pkg.shared"]["header"] == ["pkg_col"]


def test_a_root_project_seed_with_a_package_name_is_read_from_the_project_dir(tmp_path):
    manifest = _project_with_package_seed(tmp_path)
    node = manifest["nodes"]["seed.pkg.shared"]
    node["package_name"] = "core"
    doc = compile_extras.build_extras(manifest, str(tmp_path), "core", "rel-1")
    assert doc["seeds"]["seed.pkg.shared"]["header"] == ["root_col"]


def test_a_package_seeds_check_file_is_read_from_the_installed_package(tmp_path):
    manifest = _project_with_package_seed(tmp_path)
    archive = compile_extras.SeedChecksArchive(str(tmp_path / "seed-checks.tar"))
    compile_extras.build_extras(manifest, str(tmp_path), "core", "rel-1", archive)
    archive.close()
    members = _members(tmp_path / "seed-checks.tar")
    assert list(members) == ["seed.pkg.shared.json"]
    assert members["seed.pkg.shared.json"]["csv"] == "pkg_col\n2\n"


def test_a_missing_package_seed_fails_naming_the_path(tmp_path, monkeypatch, caplog):
    monkeypatch.setattr(compile_extras, "_version", lambda dist: "1.0")
    manifest = _project_with_package_seed(tmp_path)
    (tmp_path / "dbt_packages" / "pkg" / "seeds" / "shared.csv").unlink()
    (tmp_path / "m.json").write_text(json.dumps(manifest))
    rc = compile_extras.main(["--manifest", str(tmp_path / "m.json"), "--project-dir", str(tmp_path),
                              "--project", "core", "--release-id", "rel-1", "--out", str(tmp_path / "x.json")])
    assert rc == 1 and not (tmp_path / "x.json").exists()
    assert str(tmp_path / "dbt_packages" / "pkg" / "seeds" / "shared.csv") in caplog.text


def test_main_writes_the_extras_with_sorted_keys(tmp_path, monkeypatch):
    monkeypatch.setattr(compile_extras, "_version", lambda dist: "1.0")
    (tmp_path / "m.json").write_text(json.dumps(_manifest(tmp_path)))
    out = tmp_path / "x.json"
    rc = compile_extras.main(["--manifest", str(tmp_path / "m.json"), "--project-dir", str(tmp_path),
                              "--project", "core", "--release-id", "rel-1", "--out", str(out)])
    assert rc == 0
    written = json.loads(out.read_text())
    assert list(written) == sorted(written)
    assert written["project"] == "core" and "seed.core.seed_users" in written["seeds"]
    seed = written["seeds"]["seed.core.seed_users"]
    assert list(seed) == sorted(seed)


def test_main_fails_when_a_seed_file_is_unreadable(tmp_path, monkeypatch):
    monkeypatch.setattr(compile_extras, "_version", lambda dist: "1.0")
    manifest = _manifest(tmp_path)
    (tmp_path / "seeds" / "seed_users.csv").unlink()
    (tmp_path / "m.json").write_text(json.dumps(manifest))
    rc = compile_extras.main(["--manifest", str(tmp_path / "m.json"), "--project-dir", str(tmp_path),
                              "--project", "core", "--release-id", "rel-1", "--out", str(tmp_path / "x.json")])
    assert rc == 1 and not (tmp_path / "x.json").exists()


def test_an_empty_seed_file_has_an_empty_header(tmp_path):
    doc = compile_extras.build_extras(_manifest(tmp_path, b""), str(tmp_path), "core", "rel-1")
    seed = doc["seeds"]["seed.core.seed_users"]
    assert seed["header"] == [] and seed["sha256"] == hashlib.sha256(b"").hexdigest()


# The worker's stage-out step runs as another user than the team image, so the
# extras are world-readable whatever umask the script runs with.
def test_main_writes_the_extras_readable_by_every_user(tmp_path, monkeypatch):
    import os
    monkeypatch.setattr(compile_extras, "_version", lambda dist: "1.0")
    (tmp_path / "m.json").write_text(json.dumps(_manifest(tmp_path)))
    out = tmp_path / "x.json"
    old = os.umask(0o077)
    try:
        rc = compile_extras.main(["--manifest", str(tmp_path / "m.json"), "--project-dir", str(tmp_path),
                                  "--project", "core", "--release-id", "rel-1", "--out", str(out)])
    finally:
        os.umask(old)
    assert rc == 0
    assert out.stat().st_mode & 0o777 == 0o644


# The compile Job passes "." as the project directory when the compile command
# names none: the script reads the project in the directory it starts in.
def test_main_reads_a_relative_project_dir_from_the_working_directory(tmp_path, monkeypatch):
    monkeypatch.setattr(compile_extras, "_version", lambda dist: "1.0")
    (tmp_path / "m.json").write_text(json.dumps(_manifest(tmp_path, root_path=False)))
    monkeypatch.chdir(tmp_path)
    out = tmp_path / "x.json"
    rc = compile_extras.main(["--manifest", str(tmp_path / "m.json"), "--project-dir", ".",
                              "--project", "core", "--release-id", "rel-1", "--out", str(out)])
    assert rc == 0
    assert "seed.core.seed_users" in json.loads(out.read_text())["seeds"]


# A compile command that wrote its manifest elsewhere (a target path of its
# own, given directly or through a wrapper) leaves none where the script reads
# it: the script says so, naming the path, rather than a bare FileNotFoundError.
def test_main_names_a_manifest_the_compile_did_not_write(tmp_path, monkeypatch, caplog):
    monkeypatch.setattr(compile_extras, "_version", lambda dist: "1.0")
    _manifest(tmp_path)
    missing = tmp_path / "dbt-target" / "compile" / "manifest.json"
    rc = compile_extras.main(["--manifest", str(missing), "--project-dir", str(tmp_path),
                              "--project", "core", "--release-id", "rel-1", "--out", str(tmp_path / "x.json")])
    assert rc == 1
    assert f"there is no manifest at {missing}: the compile command wrote it elsewhere or not at all" in caplog.text


def _run_main(tmp_path, monkeypatch, *extra):
    monkeypatch.setattr(compile_extras, "_version", lambda dist: "1.0")
    (tmp_path / "m.json").write_text(json.dumps(_manifest(tmp_path, b"\xef\xbb\xbfid;name\n1;EURO\n", delimiter=";")))
    return compile_extras.main(["--manifest", str(tmp_path / "m.json"), "--project-dir", str(tmp_path),
                                "--project", "core", "--release-id", "rel-1", "--out", str(tmp_path / "x.json"), *extra])


def test_main_writes_each_seeds_check_file_into_the_seed_checks_archive(tmp_path, monkeypatch):
    import tarfile

    archive = tmp_path / "seed-checks.tar"
    assert _run_main(tmp_path, monkeypatch, "--seed-checks-out", str(archive)) == 0

    with tarfile.open(archive) as tf:
        members = tf.getmembers()
        assert [m.name for m in members] == ["seed.core.seed_users.json"]
        assert members[0].mode == 0o644 and members[0].mtime == 0
        doc = json.loads(tf.extractfile(members[0]).read())
    assert doc == {"version": 1, "csv": "\ufeffid;name\n1;EURO\n", "delimiter": ";", "column_types": {"id": "integer"}}
    assert archive.stat().st_mode & 0o777 == 0o644


def test_the_seed_checks_archive_is_the_same_for_the_same_project(tmp_path, monkeypatch):
    first, second = tmp_path / "a.tar", tmp_path / "b.tar"
    assert _run_main(tmp_path, monkeypatch, "--seed-checks-out", str(first)) == 0
    argv = ["--manifest", str(tmp_path / "m.json"), "--project-dir", str(tmp_path), "--project", "core",
            "--release-id", "rel-1", "--out", str(tmp_path / "y.json"), "--seed-checks-out", str(second)]
    assert compile_extras.main(argv) == 0
    assert first.read_bytes() == second.read_bytes()


def test_without_the_option_no_seed_checks_archive_is_written(tmp_path, monkeypatch):
    assert _run_main(tmp_path, monkeypatch) == 0
    assert not list(tmp_path.glob("*.tar"))


def test_a_seed_whose_id_cannot_name_a_file_fails_the_seed_checks_archive(tmp_path, monkeypatch, caplog):
    monkeypatch.setattr(compile_extras, "_version", lambda dist: "1.0")
    manifest = _manifest(tmp_path)
    manifest["nodes"] = {"seed.core/../x": manifest["nodes"]["seed.core.seed_users"]}
    (tmp_path / "m.json").write_text(json.dumps(manifest))
    rc = compile_extras.main(["--manifest", str(tmp_path / "m.json"), "--project-dir", str(tmp_path),
                              "--project", "core", "--release-id", "rel-1", "--out", str(tmp_path / "x.json"),
                              "--seed-checks-out", str(tmp_path / "s.tar")])
    assert rc == 1 and not (tmp_path / "s.tar").exists()
    assert "cannot name a file" in caplog.text


def _seeds_project(tmp_path, seeds, column_types=None, delimiter=None):
    """A project whose seeds/<name>.csv hold seeds' bytes, and its manifest at tmp_path/m.json."""
    (tmp_path / "dbt_project.yml").write_text("name: core\n")
    (tmp_path / "seeds").mkdir()
    nodes = {}
    for name, body in seeds.items():
        (tmp_path / "seeds" / f"{name}.csv").write_bytes(body)
        config = {"column_types": column_types or {}}
        if delimiter:
            config["delimiter"] = delimiter
        nodes[f"seed.core.{name}"] = {"resource_type": "seed", "original_file_path": f"seeds/{name}.csv",
                                      "root_path": str(tmp_path), "config": config}
    (tmp_path / "m.json").write_text(json.dumps({"metadata": {}, "nodes": nodes}))


def _main_with_archive(tmp_path, monkeypatch):
    monkeypatch.setattr(compile_extras, "_version", lambda dist: "1.0")
    archive = tmp_path / "seed-checks.tar"
    rc = compile_extras.main(["--manifest", str(tmp_path / "m.json"), "--project-dir", str(tmp_path),
                              "--project", "core", "--release-id", "rel-1", "--out", str(tmp_path / "x.json"),
                              "--seed-checks-out", str(archive)])
    return rc, archive


def _members(archive):
    import tarfile

    with tarfile.open(archive) as tf:
        return {m.name: json.loads(tf.extractfile(m).read()) for m in tf.getmembers()}


def test_the_seed_checks_archive_holds_one_seed_in_memory_at_a_time(tmp_path, monkeypatch):
    import tracemalloc

    seed = b"id,label\n" + b"".join(b"%d,%s\n" % (i, b"x" * 40) for i in range(25_000))
    _seeds_project(tmp_path, {f"s{n:02d}": seed for n in range(16)})
    tracemalloc.start()
    try:
        rc, _ = _main_with_archive(tmp_path, monkeypatch)
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    assert rc == 0
    # Each seed is about 1.1 MiB; one seed's raw bytes, text and JSON take a few
    # MiB at once, while all sixteen seeds' check files would take far more.
    assert peak < 8 * len(seed), f"peak {peak} bytes for sixteen seeds of {len(seed)} bytes"


def test_a_seed_whose_check_file_is_too_large_keeps_only_its_header(tmp_path, monkeypatch, caplog):
    monkeypatch.setattr(compile_extras, "SEED_CHECK_FILE_MAX_BYTES", 200)
    _seeds_project(tmp_path, {"big": b"id;label\n" + b"1;" + b"x" * 300 + b"\n", "small": b"id;label\n1;a\n"},
                   column_types={"label": "varchar(3)"}, delimiter=";")

    rc, archive = _main_with_archive(tmp_path, monkeypatch)

    assert rc == 0, "a seed too large to copy never fails the compile"
    members = _members(archive)
    assert members["seed.core.small.json"]["csv"] == "id;label\n1;a\n"
    big = members["seed.core.big.json"]
    assert big["csv"] == "id;label\n", "the check finds no value to check, and confirms only that the table is empty"
    assert big["delimiter"] == ";" and big["column_types"] == {"label": "varchar(3)"}
    assert "more than the 200 bytes" in big["values_left_out"]
    assert "seed.core.big" in caplog.text and "values are not checked" in caplog.text


def test_the_seeds_past_the_archives_limit_keep_only_their_header(tmp_path, monkeypatch):
    seed = b"id\n" + b"1\n" * 2_000
    monkeypatch.setattr(compile_extras, "SEED_CHECKS_ARCHIVE_MAX_BYTES", 30_000)
    _seeds_project(tmp_path, {"a": seed, "b": seed, "c": seed, "d": seed})

    rc, archive = _main_with_archive(tmp_path, monkeypatch)

    assert rc == 0
    assert archive.stat().st_size <= 30_000
    members = _members(archive)
    assert len(members) == 4, "every seed has a check file"
    whole = [name for name, doc in members.items() if "values_left_out" not in doc]
    assert "seed.core.a.json" in whole, "the first seed in name order is copied whole"
    assert 0 < len(whole) < len(members), "a seed that does not fit keeps only its header"
    assert all(members[name]["csv"] == "id\n" for name in members if name not in whole)


def test_the_seeds_that_keep_only_their_header_never_take_the_archive_past_its_limit(tmp_path, monkeypatch):
    # A seed that fits the archive alone, then seeds with wide headers: the room
    # their header-only files would need is kept free before any seed is copied whole.
    monkeypatch.setattr(compile_extras, "SEED_CHECKS_ARCHIVE_MAX_BYTES", 60_000)
    wide = ",".join(f"column_{i:02d}" for i in range(50)).encode() + b"\n"
    seeds = {"a": b"id\n" + b"1\n" * 9_000}
    seeds.update({f"w{n}": wide + b",".join([b"1"] * 50) * 40 + b"\n" for n in range(10)})
    _seeds_project(tmp_path, seeds)

    rc, archive = _main_with_archive(tmp_path, monkeypatch)

    assert rc == 0
    assert archive.stat().st_size <= 60_000
    members = _members(archive)
    assert len(members) == 11, "every seed has a check file"
    assert "values_left_out" in members["seed.core.a.json"], "a seed that leaves no room for the later headers"
    assert any("values_left_out" not in doc for doc in members.values())


def test_seeds_whose_headers_alone_pass_the_archives_limit_fail_the_compile(tmp_path, monkeypatch, caplog):
    monkeypatch.setattr(compile_extras, "SEED_CHECKS_ARCHIVE_MAX_BYTES", 20_000)
    wide = ",".join(f"column_{i:03d}" for i in range(200)).encode() + b"\n"
    _seeds_project(tmp_path, {f"w{n:02d}": wide for n in range(20)})

    rc, archive = _main_with_archive(tmp_path, monkeypatch)

    assert rc == 1
    assert not archive.exists(), "no partial archive is left"
    assert "the headers of the project's 20 seeds alone" in caplog.text


def test_a_write_that_fails_leaves_no_archive_and_one_logged_line(tmp_path, monkeypatch, caplog):
    # A full disk is the edge case no real file here can reach: the archive's
    # file is a real buffered file whose disk refuses every write with ENOSPC,
    # so each flush fails, the one close makes included.
    import builtins
    import errno

    class FullDisk(io.FileIO):
        def write(self, data):
            raise OSError(errno.ENOSPC, "No space left on device")

    def opener(path, mode="r", *args, **kwargs):
        if str(path).endswith("seed-checks.tar") and "w" in mode:
            return io.BufferedWriter(FullDisk(path, "wb"))
        return builtins.open(path, mode, *args, **kwargs)

    monkeypatch.setattr(compile_extras, "open", opener, raising=False)
    _seeds_project(tmp_path, {"a": b"id\n" + b"1\n" * 20_000})

    rc, archive = _main_with_archive(tmp_path, monkeypatch)

    assert rc == 1
    assert not archive.exists()
    assert "No space left on device" in caplog.text

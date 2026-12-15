"""Pins what continuo-dbt does around one dbt command of a team's image, with a
fake command in place of dbt.

continuo-dbt is continuo's own static program (execution-controller/cmd/continuo-dbt),
shipped in continuo's continuo-dbt image: a setup init container copies it into
the pod, and execution-controller runs it as the one plain command of a team
container: the full refresh of a seed whose +full_refresh: false keeps its
table, every load of a seed on Trino (the seed load), the seed build and the
compile Job of a fix's release check, which lay the fix's overlay over the
project, and the compile container of every compile Job, which writes the
compiled code archive once dbt compiled the project.
test_full_refresh_macro.py runs the full refresh against a real dbt and
Postgres, tests/trino-seed-load runs the seed load against a real dbt and
Trino, and the archive tests below run a real dbt compile.

The tests run the continuo-dbt on PATH (the dbt-compile-and-load image copies
it from the continuo-dbt image to /usr/local/bin/continuo-dbt), or the file
CONTINUO_DBT names:

  docker exec dbt-compile-and-load uv run --with pytest pytest tests/test_continuo_dbt.py -v
"""
import json
import os
import shutil
import signal
import stat
import subprocess
import tarfile
import time

import pytest

PROGRAM = os.environ.get("CONTINUO_DBT") or shutil.which("continuo-dbt")
REFUSED_EXIT = 3
USAGE_EXIT = 2

# A fake command: it records the directory it runs in, its arguments and the
# variables continuo-dbt gives it, then runs FAKE_SCRIPT and exits FAKE_EXIT, or
# becomes FAKE_EXEC.
FAKE = """#!/bin/sh
pwd > "$FAKE_OUT/cwd"
echo "${CONTINUO_FULL_REFRESH_RELATION-unset}" > "$FAKE_OUT/relation"
echo "${DBT_WRITE_JSON-unset}" > "$FAKE_OUT/write_json"
echo "${DBT_PROJECT_DIR-unset}" > "$FAKE_OUT/project_dir"
echo "$*" > "$FAKE_OUT/args"
[ -z "$FAKE_EXEC" ] || exec sh -c "$FAKE_EXEC"
[ -z "$FAKE_SCRIPT" ] || sh -c "$FAKE_SCRIPT"
exit "${FAKE_EXIT:-0}"
"""


@pytest.fixture
def box(tmp_path):
    """An image's project at tmp_path/image/project, a workdir, and a fake
    command named dbt on PATH."""
    assert PROGRAM and os.path.isfile(PROGRAM), "continuo-dbt is not on PATH and CONTINUO_DBT names no file"
    project = tmp_path / "image" / "project"
    project.mkdir(parents=True)
    (project / "dbt_project.yml").write_text("name: finance\nprofile: default\n")
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    (bin_dir / "dbt").write_text(FAKE)
    (bin_dir / "dbt").chmod(0o755)
    out = tmp_path / "out"
    out.mkdir()
    return {"tmp": tmp_path, "project": project, "work": tmp_path / "work", "bin": bin_dir, "out": out,
            "termination": tmp_path / "termination-log"}


def write(root, files):
    for name, body in files.items():
        (root / name).parent.mkdir(parents=True, exist_ok=True)
        (root / name).write_text(body)


def start(box, options, command=("dbt", "seed", "--select", "seed_fx_rates_eur"), env=None, workdir=True):
    """Starts continuo-dbt in the image's project with options, then -- and
    command, and --workdir first unless workdir is False."""
    argv = [PROGRAM, *(["--workdir=" + str(box["work"])] if workdir else []), *options, "--", *command]
    full_env = dict(os.environ, PATH=str(box["bin"]) + os.pathsep + os.environ["PATH"], FAKE_OUT=str(box["out"]),
                    CONTINUO_DBT_TERMINATION_LOG=str(box["termination"]))
    full_env.pop("DBT_TARGET_PATH", None)
    full_env.update(env or {})
    return subprocess.Popen(argv, cwd=str(box["project"]), env=full_env, stdout=subprocess.PIPE,
                            stderr=subprocess.STDOUT, text=True)


def run(box, options, command=("dbt", "seed", "--select", "seed_fx_rates_eur"), env=None, workdir=True):
    """Runs continuo-dbt to its end: (exit status, termination message, output)."""
    p = start(box, options, command, env, workdir)
    output, _ = p.communicate(timeout=60)
    msg = box["termination"].read_text() if box["termination"].exists() else ""
    return p.returncode, msg, output


def copy_of(box):
    """Where continuo-dbt copies the image's project: the same absolute path under the workdir."""
    return box["work"] / str(box["project"]).lstrip(os.sep)


def ran(box):
    return (box["out"] / "cwd").exists()


# ── the copy and the command ─────────────────────────────────────────────────


def test_the_command_runs_in_a_copy_of_the_project_at_the_same_path_under_the_workdir(box):
    write(box["project"], {"seeds/seed_fx_rates_eur.csv": "id\n1\n"})

    code, msg, out = run(box, [])

    assert code == 0, out
    assert msg == ""
    assert (box["out"] / "cwd").read_text().strip() == str(copy_of(box))
    assert (box["out"] / "args").read_text().strip() == "seed --select seed_fx_rates_eur"
    assert (copy_of(box) / "seeds" / "seed_fx_rates_eur.csv").read_text() == "id\n1\n"


def test_the_command_gets_the_copy_as_its_pwd(box):
    # A team wrapper that is no shell may find its project through PWD, as a
    # shell's cd sets it; env prints the environment as it receives it.
    code, _, out = run(box, [], command=("env",), env={"PWD": str(box["project"])})

    assert code == 0, out
    assert "PWD=" + str(copy_of(box)) in out.splitlines()


def test_a_failed_command_keeps_its_exit_status_and_names_no_reason(box):
    code, msg, out = run(box, [], env={"FAKE_EXIT": "5"})

    assert code == 5, out
    assert msg == "", "a failed load names no reason, so the task is retried like any failed load"


def test_a_command_the_image_does_not_hold_fails_with_127(box):
    code, msg, out = run(box, [], command=("no-such-dbt", "seed"))

    assert code == 127, out
    assert "no-such-dbt" in out


def test_sigterm_reaches_the_command_and_the_program_exits_as_a_signal_kill(box):
    script = 'trap "echo stopped > $FAKE_OUT/term; exit 143" TERM; touch $FAKE_OUT/started; while :; do sleep 0.1; done'
    p = start(box, [], env={"FAKE_EXEC": script})
    deadline = time.monotonic() + 30
    while not (box["out"] / "started").exists():
        assert p.poll() is None, p.communicate()[0]
        assert time.monotonic() < deadline, "the command never started"
        time.sleep(0.05)

    p.send_signal(signal.SIGTERM)
    output, _ = p.communicate(timeout=30)

    assert (box["out"] / "term").read_text().strip() == "stopped", output
    assert p.returncode == 143, output


# ── the overlay ──────────────────────────────────────────────────────────────


def test_the_overlay_is_laid_over_the_copy_and_the_listed_paths_are_removed(box):
    write(box["project"], {"seeds/seed_fx_rates_eur.csv": "id\n1\n", "models/old_name.sql": "select 1\n",
                           "models/kept.sql": "select 2\n"})
    overlay = box["tmp"] / "shared" / "overlay"
    write(overlay, {"seeds/seed_fx_rates_eur.csv": "id\n1\n2\n", "models/new/new_name.sql": "select 1\n"})
    delete_list = box["tmp"] / "shared" / "overlay-delete-paths"
    delete_list.write_text("models/old_name.sql\nmodels/never_there.sql\n")

    code, msg, out = run(box, ["--overlay", str(overlay), "--delete-list", str(delete_list)])

    assert code == 0, out
    copy = copy_of(box)
    assert (copy / "seeds" / "seed_fx_rates_eur.csv").read_text() == "id\n1\n2\n"
    assert (copy / "models" / "new" / "new_name.sql").is_file()
    assert not (copy / "models" / "old_name.sql").exists()
    assert (copy / "models" / "kept.sql").is_file()
    assert (box["project"] / "models" / "old_name.sql").is_file(), "the image's project is never changed"
    assert (box["project"] / "seeds" / "seed_fx_rates_eur.csv").read_text() == "id\n1\n"


def test_a_delete_list_that_does_not_exist_removes_nothing(box):
    write(box["project"], {"models/kept.sql": "select 2\n"})
    overlay = box["tmp"] / "shared" / "overlay"
    write(overlay, {"models/kept.sql": "select 3\n"})

    code, _, out = run(box, ["--overlay", str(overlay), "--delete-list", str(box["tmp"] / "shared" / "none")])

    assert code == 0, out
    assert (copy_of(box) / "models" / "kept.sql").read_text() == "select 3\n"


def test_the_overlay_replaces_a_read_only_file_of_the_project(box):
    write(box["project"], {"seeds/seed_fx_rates_eur.csv": "id\n1\n"})
    (box["project"] / "seeds" / "seed_fx_rates_eur.csv").chmod(0o444)
    overlay = box["tmp"] / "shared" / "overlay"
    write(overlay, {"seeds/seed_fx_rates_eur.csv": "id\n1\n2\n"})

    code, _, out = run(box, ["--overlay", str(overlay)])

    assert code == 0, out
    assert (copy_of(box) / "seeds" / "seed_fx_rates_eur.csv").read_text() == "id\n1\n2\n"


def test_the_overlay_keeps_the_mode_of_a_file_it_replaces(box):
    # A fix that edits an executable wrapper of the project keeps it runnable:
    # the overlay fetcher writes its files 0644.
    write(box["project"], {"bin/run-seed": "#!/bin/sh\nexit 0\n"})
    (box["project"] / "bin" / "run-seed").chmod(0o755)
    overlay = box["tmp"] / "shared" / "overlay"
    write(overlay, {"bin/run-seed": "#!/bin/sh\nexit 0  # fixed\n", "bin/new-helper": "#!/bin/sh\n"})
    (overlay / "bin" / "run-seed").chmod(0o644)
    (overlay / "bin" / "new-helper").chmod(0o644)

    code, _, out = run(box, ["--overlay=" + str(overlay)])

    assert code == 0, out
    copied = copy_of(box) / "bin"
    assert (copied / "run-seed").read_text().endswith("# fixed\n")
    assert stat.S_IMODE((copied / "run-seed").stat().st_mode) == 0o755
    assert stat.S_IMODE((copied / "new-helper").stat().st_mode) == 0o644, "a new file keeps the overlay's mode"


def test_an_overlay_file_where_the_project_has_a_directory_stops_before_the_command(box):
    write(box["project"], {"seeds/fx/rates.csv": "id\n1\n"})
    overlay = box["tmp"] / "shared" / "overlay"
    write(overlay, {"seeds/fx": "id\n2\n"})

    code, msg, out = run(box, ["--overlay=" + str(overlay)])

    assert code == 1, out
    assert "seeds/fx" in out
    assert msg == ""
    assert not ran(box)
    assert not (copy_of(box) / "seeds" / "fx" / "fx").exists(), "the file is never copied into the directory"


def test_an_overlay_directory_where_the_project_has_a_file_stops_before_the_command(box):
    write(box["project"], {"seeds/fx": "id\n1\n"})
    overlay = box["tmp"] / "shared" / "overlay"
    write(overlay, {"seeds/fx/rates.csv": "id\n2\n"})

    code, msg, out = run(box, ["--overlay=" + str(overlay)])

    assert code == 1, out
    assert "cannot lay the overlay over the copy of the project" in out and "seeds/fx" in out
    assert msg == ""
    assert not ran(box)


@pytest.mark.parametrize("listed", ["models", "../outside.sql", "/etc/passwd"])
def test_a_listed_path_it_cannot_remove_stops_before_the_command(box, listed):
    write(box["project"], {"models/kept.sql": "select 2\n"})
    (box["tmp"] / "image" / "outside.sql").write_text("select 3\n")
    overlay = box["tmp"] / "shared" / "overlay"
    overlay.mkdir(parents=True)
    delete_list = box["tmp"] / "shared" / "overlay-delete-paths"
    delete_list.write_text(listed + "\n")

    code, msg, out = run(box, ["--overlay", str(overlay), "--delete-list", str(delete_list)])

    assert code == 1, out
    assert listed in out
    assert msg == ""
    assert not ran(box)
    assert (box["tmp"] / "image" / "outside.sql").is_file()


# ── the full refresh ─────────────────────────────────────────────────────────


def fake_dbt_loading(code_word, macros="macros"):
    """FAKE_SCRIPT for a dbt that writes run results for the seed with
    code_word, as dbt's seed materialization reports CREATE when
    should_full_refresh() answered yes, once the macro is in the macros
    directory."""
    results = json.dumps({"results": [{
        "unique_id": "seed.finance.seed_fx_rates_eur", "status": "success",
        "relation_name": '"warehouse"."analytics"."seed_fx_rates_eur"',
        "adapter_response": {"_message": code_word + " 2", "code": code_word, "rows_affected": 2},
    }]})
    return ('grep -rlq CONTINUO_FULL_REFRESH_RELATION ' + macros + ' && mkdir -p "$DBT_TARGET_PATH" && '
            "echo '" + results + "' > \"$DBT_TARGET_PATH/run_results.json\"")


def full_refresh(box, script, extra=(), command=("dbt", "seed", "--select", "seed_fx_rates_eur"), project_dir=""):
    target = copy_of(box) / project_dir / "target"
    options = ["--full-refresh=Analytics.Seed_Fx_Rates_EUR", *extra]
    return run(box, options, command=command, env={"FAKE_SCRIPT": script, "DBT_TARGET_PATH": str(target)})


def test_a_full_refresh_loads_in_a_copy_that_holds_the_macro(box):
    write(box["project"], {"seeds/seed_fx_rates_eur.csv": "id\n1\n2\n", "target/run_results.json": '{"results":[]}'})

    code, msg, out = full_refresh(box, fake_dbt_loading("CREATE"))

    assert code == 0, out
    assert msg == ""
    macro = (copy_of(box) / "macros" / "continuo_full_refresh.sql").read_text()
    assert "macro should_full_refresh()" in macro
    assert "env_var('CONTINUO_FULL_REFRESH_RELATION', '')" in macro
    assert (box["out"] / "relation").read_text().strip() == "analytics.seed_fx_rates_eur"
    assert (box["out"] / "write_json").read_text().strip() == "true"
    assert not (box["project"] / "macros").exists(), "the image's project is never changed"


def test_a_full_refresh_whose_dbt_kept_the_table_is_refused(box):
    code, msg, out = full_refresh(box, fake_dbt_loading("INSERT"))

    assert code == REFUSED_EXIT, out
    assert msg.startswith("seed_full_refresh_kept_table: dbt kept the table of analytics.seed_fx_rates_eur"), msg


def test_a_full_refresh_whose_dbt_wrote_no_run_results_is_refused_even_when_the_image_shipped_some(box):
    write(box["project"], {"target/run_results.json": json.dumps({"results": [{
        "unique_id": "seed.finance.seed_fx_rates_eur", "relation_name": '"w"."analytics"."seed_fx_rates_eur"',
        "adapter_response": {"code": "CREATE"}}]})})

    code, msg, out = full_refresh(box, "true")

    assert code == REFUSED_EXIT, out
    assert msg.startswith("seed_full_refresh_kept_table: dbt wrote no run_results.json"), msg


@pytest.mark.parametrize("run_results", ["{not json", "[]", '{"results": {"seed": 1}}'],
                         ids=["not JSON", "not an object", "results not a list"])
def test_run_results_it_cannot_read_are_refused_as_a_kept_table(box, run_results):
    script = 'mkdir -p "$DBT_TARGET_PATH" && printf %s \'' + run_results + '\' > "$DBT_TARGET_PATH/run_results.json"'

    code, msg, out = full_refresh(box, script)

    assert code == REFUSED_EXIT, out
    assert msg.startswith("seed_full_refresh_kept_table: dbt's run results cannot be read ("), msg


def test_a_dbt_project_yml_it_cannot_read_refuses_the_full_refresh_before_dbt(box):
    write(box["project"], {"dbt_project.yml": "name: [finance\n"})

    code, msg, out = full_refresh(box, fake_dbt_loading("CREATE"))

    assert code == REFUSED_EXIT, out
    assert msg.startswith("seed_load_refused: "), msg
    assert "dbt_project.yml" in msg and "cannot be read" in msg
    assert not ran(box)


def test_a_full_refresh_whose_load_failed_keeps_dbts_exit_status_and_is_not_checked(box):
    code, msg, out = run(box, ["--full-refresh", "analytics.seed_fx_rates_eur"], env={"FAKE_EXIT": "1"})

    assert code == 1, out
    assert msg == ""


def test_a_project_with_its_own_should_full_refresh_stops_before_dbt(box):
    write(box["project"], {"macros/full/mine.sql": "{%- macro should_full_refresh() -%}{{ return(false) }}{%- endmacro %}\n"})

    code, msg, out = full_refresh(box, fake_dbt_loading("CREATE"))

    assert code == REFUSED_EXIT, out
    assert msg == ("seed_full_refresh_macro_conflict: the project already defines a macro named should_full_refresh "
                   "(macros/full/mine.sql), so continuo cannot add its full refresh macro; remove that macro, or set "
                   "+full_refresh: true on the seed")
    assert not ran(box)


def test_a_commented_out_should_full_refresh_is_no_conflict(box):
    write(box["project"], {"macros/mine.sql": "{# {% macro should_full_refresh() %}{% endmacro %} #}\n"})

    code, msg, out = full_refresh(box, fake_dbt_loading("CREATE"))

    assert code == 0, out + msg


def test_an_existing_file_of_the_macros_name_is_kept(box):
    write(box["project"], {"macros/continuo_full_refresh.sql": "-- the team's own\n"})

    code, msg, out = full_refresh(box, fake_dbt_loading("CREATE"))

    assert code == 0, out + msg
    assert (copy_of(box) / "macros" / "continuo_full_refresh.sql").read_text() == "-- the team's own\n"
    assert "macro should_full_refresh()" in (copy_of(box) / "macros" / "continuo_full_refresh_1.sql").read_text()


def test_a_full_refresh_with_a_project_dir_writes_the_macro_into_that_project(box):
    write(box["project"], {"dbt/dbt_project.yml": "name: finance\nprofile: default\n",
                           "dbt/seeds/seed_fx_rates_eur.csv": "id\n1\n"})

    code, msg, out = full_refresh(box, "cd dbt && " + fake_dbt_loading("CREATE"), extra=["--project-dir", "dbt"],
                                  command=("dbt", "seed", "--project-dir", "dbt", "--select", "seed_fx_rates_eur"),
                                  project_dir="dbt")

    assert code == 0, out + msg
    assert (copy_of(box) / "dbt" / "macros" / "continuo_full_refresh.sql").is_file()
    assert not (copy_of(box) / "macros").exists()


@pytest.mark.parametrize("project_file", [
    'name: finance\nmacro-paths: ["custom_macros", \'shared\']\n',
    "name: finance\nmacro-paths:\n  - custom_macros  # the team's\n  - \"shared\"\nseeds:\n  finance: {}\n",
    "name: finance\nmacro-paths: [\n  \"custom_macros\",  # the team's\n  'shared'\n]\nseeds:\n  finance: {}\n",
], ids=["flow list", "block list", "flow list over several lines"])
def test_the_macro_paths_are_read_in_each_yaml_form(box, project_file):
    write(box["project"], {"dbt_project.yml": project_file})

    code, msg, out = full_refresh(box, fake_dbt_loading("CREATE", macros="custom_macros"))

    assert code == 0, out + msg
    assert (copy_of(box) / "custom_macros" / "continuo_full_refresh.sql").is_file()

    shutil.rmtree(box["work"])
    write(box["project"], {"shared/mine.sql": "{% macro should_full_refresh() %}{{ return(false) }}{% endmacro %}\n"})
    code, msg, out = full_refresh(box, "true")
    assert code == REFUSED_EXIT, out
    assert msg.startswith("seed_full_refresh_macro_conflict: the project already defines a macro named "
                          "should_full_refresh (shared/mine.sql)"), msg


# ── the seed load ────────────────────────────────────────────────────────────

SEED = "seed.finance.seed_fx_rates_eur"


def fake_dbt_seed_loading(result, macros="macros"):
    """FAKE_SCRIPT for a dbt that writes run results holding result for the
    seed: with "message" and "_message" filled in as the seed load macro fills
    them once its file is in the macros directory, as dbt-trino's own load
    fills them otherwise."""
    marked = dict(result, adapter_response=dict(result.get("adapter_response", {}),
                                                _message="INSERT 2 (continuo seed load)"))
    plain = dict(result, adapter_response=dict(result.get("adapter_response", {}), _message="INSERT 2"))

    def results(r):
        return json.dumps({"results": [dict(r, unique_id=SEED)]})

    return ('mkdir -p "$DBT_TARGET_PATH" && if grep -rlq "materialization seed, adapter=\'trino\'" ' + macros
            + "; then echo '" + results(marked) + "' > \"$DBT_TARGET_PATH/run_results.json\";"
            + " else echo '" + results(plain) + "' > \"$DBT_TARGET_PATH/run_results.json\"; fi")


def fake_dbt_failing(message):
    """FAKE_SCRIPT for a dbt whose load of the seed failed with message, then
    FAKE_EXIT 1."""
    results = json.dumps({"results": [{"unique_id": SEED, "status": "error", "message": message,
                                       "adapter_response": {}}]})
    return 'mkdir -p "$DBT_TARGET_PATH" && cat > "$DBT_TARGET_PATH/run_results.json" <<\'EOF\'\n' + results + "\nEOF"


def seed_load(box, script, extra=(), command=("dbt", "seed", "--select", "seed_fx_rates_eur"), project_dir="", env=None):
    target = copy_of(box) / project_dir / "target"
    return run(box, ["--seed-load=trino", *extra], command=command,
               env={"FAKE_SCRIPT": script, "DBT_TARGET_PATH": str(target), **(env or {})})


def test_a_seed_load_loads_in_a_copy_that_holds_the_seed_load_macro(box):
    write(box["project"], {"seeds/seed_fx_rates_eur.csv": "id\n1\n2\n", "target/run_results.json": '{"results":[]}'})

    code, msg, out = seed_load(box, fake_dbt_seed_loading({"status": "success"}))

    assert code == 0, out + msg
    assert msg == ""
    macro = (copy_of(box) / "macros" / "continuo_seed_load.sql").read_text()
    assert "{% materialization seed, adapter='trino' %}" in macro
    assert "(continuo seed load)" in macro
    assert (box["out"] / "write_json").read_text().strip() == "true"
    assert (box["out"] / "relation").read_text().strip() == "unset", "a seed load alone adds no full refresh macro"
    assert not (copy_of(box) / "macros" / "continuo_full_refresh.sql").exists()
    assert not (box["project"] / "macros").exists(), "the image's project is never changed"


def test_a_seed_loaded_without_the_macro_is_refused(box):
    # dbt loaded the seed with dbt-trino's own load: the macro is not where
    # this dbt reads macros.
    code, msg, out = seed_load(box, fake_dbt_seed_loading({"status": "success"}, macros="elsewhere"))

    assert code == REFUSED_EXIT, out
    assert msg.startswith("seed_load_macro_unused: dbt loaded the seed " + SEED + " without continuo's seed load"
                          " macro"), msg


def test_a_seed_load_whose_dbt_wrote_no_run_results_is_refused(box):
    write(box["project"], {"target/run_results.json": json.dumps({"results": []})})

    code, msg, out = seed_load(box, "true")

    assert code == REFUSED_EXIT, out
    assert msg.startswith("seed_load_macro_unused: dbt wrote no run_results.json in "), msg


def test_run_results_it_cannot_read_are_refused_as_an_unused_macro(box):
    code, msg, out = seed_load(box, 'mkdir -p "$DBT_TARGET_PATH" && echo "{not json" > "$DBT_TARGET_PATH/run_results.json"')

    assert code == REFUSED_EXIT, out
    assert msg.startswith("seed_load_macro_unused: dbt's run results cannot be read ("), msg


def test_a_load_whose_catalog_cannot_replace_a_table_names_it(box):
    message = ('TrinoUserError(type=USER_ERROR, name=NOT_SUPPORTED, message="This connector does not support replacing'
               ' tables", query_id=20261203_1)')

    code, msg, out = seed_load(box, fake_dbt_failing(message), env={"FAKE_EXIT": "1"})

    assert code == REFUSED_EXIT, out
    assert msg.startswith("seed_table_replace_unsupported: the catalog of " + SEED + " cannot replace a table"), msg


def test_a_load_the_macro_refused_names_the_macros_reason(box):
    message = ('Database Error in seed seed_fx_rates_eur (seeds/seed_fx_rates_eur.csv)\n  TrinoUserError(type=USER_ERROR,'
               ' name=GENERIC_USER_ERROR, message="continuo seed load: a value of "code" is longer than 3 characters, the'
               ' length of its varchar(3) column", query_id=20261203_2)')

    code, msg, out = seed_load(box, fake_dbt_failing(message), env={"FAKE_EXIT": "1"})

    assert code == REFUSED_EXIT, out
    assert msg == ('seed_load_refused: a value of "code" is longer than 3 characters, the length of its varchar(3)'
                   ' column'), msg


def test_a_load_that_failed_for_another_reason_keeps_dbts_exit_status(box):
    code, msg, out = seed_load(box, fake_dbt_failing("Database Error: connection refused"), env={"FAKE_EXIT": "1"})

    assert code == 1, out
    assert msg == "", "a failed load names no reason, so the task is retried like any failed load"


@pytest.mark.parametrize("definition", [
    "{% materialization seed, adapter='trino' %}{% endmaterialization %}",
    "{%- materialization seed, supported_languages=['sql'], adapter=\"trino\" -%}{% endmaterialization %}",
], ids=["adapter first", "adapter among other arguments"])
def test_a_project_with_its_own_trino_seed_materialization_stops_before_dbt(box, definition):
    write(box["project"], {"macros/loads/seed.sql": definition + "\n"})

    code, msg, out = seed_load(box, fake_dbt_seed_loading({"status": "success"}))

    assert code == REFUSED_EXIT, out
    assert msg == ("seed_load_macro_conflict: the project already defines a seed materialization for the trino adapter"
                   " (macros/loads/seed.sql), so continuo cannot add its seed load macro, which loads the seed without"
                   " dropping its table; remove it from the project: continuo loads every seed on Trino with its own")
    assert not ran(box)


def test_a_project_macro_named_like_one_of_the_seed_load_macros_stops_before_dbt(box):
    write(box["project"], {"macros/cast.sql": "{% macro continuo_trino_seed_load_cast(column, type) %}{% endmacro %}\n"})

    code, msg, out = seed_load(box, fake_dbt_seed_loading({"status": "success"}))

    assert code == REFUSED_EXIT, out
    assert msg.startswith("seed_load_macro_conflict: the project already defines a macro named"
                          " continuo_trino_seed_load_cast (macros/cast.sql)"), msg
    assert not ran(box)


def test_a_default_seed_materialization_is_no_conflict(box):
    # dbt prefers a materialization for the adapter over one for every adapter,
    # so the macro's takes the project's place.
    write(box["project"], {"macros/seed.sql": "{% materialization seed, default %}{% endmaterialization %}\n",
                           "macros/old.sql": "{# {% materialization seed, adapter='trino' %} #}\n"})

    code, msg, out = seed_load(box, fake_dbt_seed_loading({"status": "success"}))

    assert code == 0, out + msg


@pytest.mark.parametrize("project_file, named", [
    ('name: finance\nmacro-paths: ["{{ env_var(\'MACROS\') }}"]\n', "{{ env_var('MACROS') }}"),
    ('name: finance\nmacro-paths: ["../shared"]\n', "../shared"),
    ('name: finance\nmacro-paths: ["/opt/macros"]\n', "/opt/macros"),
], ids=["Jinja", "outside the copy", "absolute"])
def test_a_macro_path_dbt_may_not_read_as_written_stops_the_seed_load_before_dbt(box, project_file, named):
    write(box["project"], {"dbt_project.yml": project_file})

    code, msg, out = seed_load(box, fake_dbt_seed_loading({"status": "success"}))

    assert code == REFUSED_EXIT, out
    assert msg.startswith("seed_load_refused: macro-paths names " + named), msg
    assert not ran(box)


def test_a_dbt_project_yml_it_cannot_read_refuses_the_seed_load_before_dbt(box):
    write(box["project"], {"dbt_project.yml": "name: [finance\n"})

    code, msg, out = seed_load(box, fake_dbt_seed_loading({"status": "success"}))

    assert code == REFUSED_EXIT, out
    assert msg.startswith("seed_load_refused: "), msg
    assert "dbt_project.yml" in msg and "cannot be read" in msg
    assert not ran(box)


def test_a_dbt_project_dir_inside_the_project_is_pointed_at_the_copy(box):
    write(box["project"], {"dbt/dbt_project.yml": "name: finance\nprofile: default\n"})

    code, msg, out = seed_load(box, "cd \"$DBT_PROJECT_DIR\" && " + fake_dbt_seed_loading({"status": "success"}),
                               project_dir="dbt", env={"DBT_PROJECT_DIR": str(box["project"] / "dbt")})

    assert code == 0, out + msg
    assert (box["out"] / "project_dir").read_text().strip() == str(copy_of(box) / "dbt")
    assert (copy_of(box) / "dbt" / "macros" / "continuo_seed_load.sql").is_file()


@pytest.mark.parametrize("where, says", [
    ("outside", "names a project outside the image's working directory"),
    ("missing", "names no directory"),
    ("image/project/../../outside", "names a project outside the image's working directory"),
], ids=["outside the project", "no directory", "climbs out through .."])
def test_a_dbt_project_dir_dbt_would_load_without_the_macro_stops_the_seed_load(box, where, says):
    (box["tmp"] / "outside").mkdir()
    project_dir = str(box["tmp"]) + "/" + where

    code, msg, out = seed_load(box, fake_dbt_seed_loading({"status": "success"}), env={"DBT_PROJECT_DIR": project_dir})

    assert code == REFUSED_EXIT, out
    assert msg.startswith("seed_load_refused: DBT_PROJECT_DIR (" + project_dir + ") " + says), msg
    assert not ran(box)


def test_a_full_refresh_whose_dbt_project_dir_is_outside_is_refused_before_dbt(box):
    # dbt would load the seed without the full refresh macro, a condition no
    # retry clears.
    (box["tmp"] / "outside").mkdir()

    code, msg, out = run(box, ["--full-refresh=analytics.seed_fx_rates_eur"],
                         env={"DBT_PROJECT_DIR": str(box["tmp"] / "outside")})

    assert code == REFUSED_EXIT, out
    assert msg.startswith("seed_load_refused: DBT_PROJECT_DIR ("), msg
    assert "names a project outside the image's working directory" in msg
    assert not ran(box)


def test_a_macro_path_outside_the_project_but_inside_the_copy_is_kept(box):
    # dbt loads the dbt/ project, whose macros live beside it in shared/: both
    # are inside the image's working directory, which the copy holds.
    write(box["project"], {"dbt/dbt_project.yml": 'name: finance\nmacro-paths: ["../shared"]\n'})

    code, msg, out = seed_load(box, "cd dbt && " + fake_dbt_seed_loading({"status": "success"}, macros="../shared"),
                               extra=["--project-dir=dbt"], project_dir="dbt",
                               command=("dbt", "seed", "--project-dir", "dbt"))

    assert code == 0, out + msg
    assert (copy_of(box) / "shared" / "continuo_seed_load.sql").is_file()


def test_a_workdir_inside_the_project_stops_before_the_copy(box):
    # A project directory of / holds every workdir: copying it would copy the
    # copy into itself.
    box["work"] = box["project"] / "work"

    code, msg, out = seed_load(box, "true")

    assert code == REFUSED_EXIT, out
    assert msg.startswith("seed_load_refused: the workdir " + str(box["work"]) + " is inside the image's working"
                          " directory"), msg
    assert not ran(box)
    assert not box["work"].exists()

    box["termination"].unlink()
    code, msg, out = run(box, [])
    assert code == 1, out
    assert msg == ""
    assert not ran(box)


def test_a_full_refresh_on_trino_adds_both_macros_and_checks_both(box):
    created = fake_dbt_seed_loading({"status": "success", "relation_name": '"w"."analytics"."seed_fx_rates_eur"',
                                     "adapter_response": {"code": "CREATE"}})
    target = copy_of(box) / "target"
    options = ["--full-refresh=analytics.seed_fx_rates_eur", "--seed-load=trino"]

    code, msg, out = run(box, options, env={"FAKE_SCRIPT": created, "DBT_TARGET_PATH": str(target)})

    assert code == 0, out + msg
    assert (copy_of(box) / "macros" / "continuo_full_refresh.sql").is_file()
    assert (copy_of(box) / "macros" / "continuo_seed_load.sql").is_file()
    assert (box["out"] / "relation").read_text().strip() == "analytics.seed_fx_rates_eur"

    shutil.rmtree(box["work"])
    inserted = fake_dbt_seed_loading({"status": "success", "relation_name": '"w"."analytics"."seed_fx_rates_eur"',
                                      "adapter_response": {"code": "INSERT"}})
    code, msg, out = run(box, options, env={"FAKE_SCRIPT": inserted, "DBT_TARGET_PATH": str(target)})
    assert code == REFUSED_EXIT, out
    assert msg.startswith("seed_full_refresh_kept_table: dbt kept the table of analytics.seed_fx_rates_eur"), msg


def test_an_existing_file_of_the_seed_load_macros_name_is_kept(box):
    write(box["project"], {"macros/continuo_seed_load.sql": "-- the team's own\n"})

    code, msg, out = seed_load(box, fake_dbt_seed_loading({"status": "success"}))

    assert code == 0, out + msg
    assert (copy_of(box) / "macros" / "continuo_seed_load.sql").read_text() == "-- the team's own\n"
    assert "materialization seed" in (copy_of(box) / "macros" / "continuo_seed_load_1.sql").read_text()


def test_a_seed_load_with_a_project_dir_writes_the_macro_into_that_project(box):
    write(box["project"], {"dbt/dbt_project.yml": "name: finance\nprofile: default\n"})

    code, msg, out = seed_load(box, "cd dbt && " + fake_dbt_seed_loading({"status": "success"}),
                               extra=["--project-dir=dbt"], project_dir="dbt",
                               command=("dbt", "seed", "--project-dir", "dbt"))

    assert code == 0, out + msg
    assert (copy_of(box) / "dbt" / "macros" / "continuo_seed_load.sql").is_file()


# ── arguments ────────────────────────────────────────────────────────────────


@pytest.mark.parametrize("options", [["--a-step-of-a-newer-continuo"], ["--full-refresh"], ["--full=analytics.fx"],
                                     ["--seed-load=duckdb"], ["--project-dir=dbt"]],
                         ids=["unknown option", "option without its value", "an abbreviation of an option",
                              "a seed load for an engine it does not know", "a project dir with no macro to add"])
def test_arguments_it_does_not_understand_are_a_usage_error(box, options):
    code, msg, out = run(box, options)

    assert code == USAGE_EXIT, out
    assert msg.startswith("continuo-dbt does not understand its arguments ("), msg
    assert not ran(box)


def test_an_option_value_that_starts_with_a_dash_is_read_as_the_value(box):
    write(box["project"], {"-dbt/dbt_project.yml": "name: finance\nprofile: default\n"})

    code, msg, out = full_refresh(box, "cd ./-dbt && " + fake_dbt_loading("CREATE"), extra=["--project-dir=-dbt"],
                                  project_dir="-dbt")

    assert code == 0, out + msg
    assert (copy_of(box) / "-dbt" / "macros" / "continuo_full_refresh.sql").is_file()


def test_no_command_after_the_separator_is_a_usage_error(box):
    code, msg, out = run(box, [], command=())

    assert code == USAGE_EXIT, out
    assert msg.startswith("continuo-dbt does not understand its arguments ("), msg


def test_without_a_workdir_the_command_runs_in_the_project_and_nothing_is_copied(box):
    code, msg, out = run(box, [], command=("dbt", "compile"), workdir=False)

    assert code == 0, out
    assert msg == ""
    assert (box["out"] / "cwd").read_text().strip() == str(box["project"])
    assert not box["work"].exists()


@pytest.mark.parametrize("options", [["--overlay=/shared/overlay"], ["--full-refresh=analytics.fx"], ["--seed-load=trino"]],
                         ids=["an overlay", "a full refresh", "a seed load"])
def test_a_step_that_writes_into_the_project_needs_a_workdir(box, options):
    code, msg, out = run(box, options, workdir=False)

    assert code == USAGE_EXIT, out
    assert "without --workdir" in msg
    assert not ran(box)


# ── the compiled code archive ────────────────────────────────────────────────


@pytest.mark.integration
def test_the_compile_container_writes_each_nodes_compiled_code_as_dbt_wrote_it(tmp_path):
    """The compile Job's compile container as it runs: continuo-dbt, with no
    --workdir, runs `dbt compile` in the image's project with its target path in
    DBT_TARGET_PATH, then writes the archive of the manifest dbt wrote. Every
    model of the project is a member <unique_id>.sql, each holding exactly the
    file dbt wrote for the node under the target's compiled/ folder, and a seed
    has none."""
    assert PROGRAM and os.path.isfile(PROGRAM), "continuo-dbt is not on PATH and CONTINUO_DBT names no file"
    project_dir = "/app/projects/service-1"
    target = tmp_path / "compile-target"
    archive = target / "compiled-code.tar"
    compiled = subprocess.run(
        [PROGRAM, "--manifest=" + str(target / "manifest.json"), "--compiled-code=" + str(archive),
         "--", "dbt", "compile", "--profiles-dir", "."],
        cwd=project_dir, capture_output=True, text=True,
        env={**os.environ, "DBT_TARGET_PATH": str(target), "CONTINUO_DBT_TERMINATION_LOG": str(tmp_path / "termination-log")},
    )
    assert compiled.returncode == 0, f"continuo-dbt failed:\n{compiled.stdout}\n{compiled.stderr}"
    manifest = json.loads((target / "manifest.json").read_text())

    with tarfile.open(archive, mode="r:") as tf:
        members = {m.name: tf.extractfile(m).read() for m in tf.getmembers()}
    models = {uid: node for uid, node in manifest["nodes"].items() if node["resource_type"] == "model"}
    assert models, "service-1 has no model to compile"
    for uid, node in models.items():
        assert uid + ".sql" in members, f"no compiled code member for {uid}"
        dbt_wrote = (target / "compiled" / node["package_name"] / node["original_file_path"]).read_bytes()
        assert members[uid + ".sql"] == dbt_wrote, f"the member of {uid} differs from the file dbt wrote for it"
    assert not [n for n in members if n.startswith("seed.")], "a seed has no compiled code"
    assert stat.S_IMODE(os.stat(archive).st_mode) == 0o644, "the stage-out step reads it as another user"


def test_the_program_is_executable_by_everyone():
    mode = os.stat(PROGRAM).st_mode
    assert mode & stat.S_IXOTH and mode & stat.S_IROTH, oct(mode)

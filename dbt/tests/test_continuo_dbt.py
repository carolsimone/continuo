"""Pins what continuo-dbt, the program of continuo's dbt base image, does around
one dbt command of a team's image, with a fake command in place of dbt.

execution-controller runs it as the one plain command of a team container:
the full refresh of a seed whose +full_refresh: false keeps its table, and the
seed build of a fix's release check, which lays the fix's overlay over the
project. test_full_refresh_macro.py runs the full refresh against a real dbt
and Postgres.

The tests run the continuo-dbt on PATH (the dbt base image installs it at
/usr/local/bin/continuo-dbt), or the file CONTINUO_DBT names:

  docker exec dbt-compile-and-load uv run --with pytest pytest tests/test_continuo_dbt.py -v
"""
import json
import os
import shutil
import signal
import stat
import subprocess
import sys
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


def start(box, options, command=("dbt", "seed", "--select", "seed_fx_rates_eur"), env=None, python=None):
    """Starts continuo-dbt in the image's project with options, then -- and command."""
    argv = [PROGRAM, "--workdir=" + str(box["work"]), *options, "--", *command]
    if python:
        argv = [*python, *argv]
    full_env = dict(os.environ, PATH=str(box["bin"]) + os.pathsep + os.environ["PATH"], FAKE_OUT=str(box["out"]),
                    CONTINUO_DBT_TERMINATION_LOG=str(box["termination"]))
    full_env.pop("DBT_TARGET_PATH", None)
    full_env.update(env or {})
    return subprocess.Popen(argv, cwd=str(box["project"]), env=full_env, stdout=subprocess.PIPE,
                            stderr=subprocess.STDOUT, text=True)


def run(box, options, command=("dbt", "seed", "--select", "seed_fx_rates_eur"), env=None, python=None):
    """Runs continuo-dbt to its end: (exit status, termination message, output)."""
    p = start(box, options, command, env, python)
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


def full_refresh(box, script, extra=(), command=("dbt", "seed", "--select", "seed_fx_rates_eur"), python=None,
                 project_dir=""):
    target = copy_of(box) / project_dir / "target"
    options = ["--full-refresh=Analytics.Seed_Fx_Rates_EUR", *extra]
    return run(box, options, command=command, env={"FAKE_SCRIPT": script, "DBT_TARGET_PATH": str(target)},
               python=python)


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


def test_a_dbt_project_yml_it_cannot_read_stops_before_dbt(box):
    # PyYAML tells invalid YAML; the program's own reader, used without it, only
    # looks for macro-paths. The test's interpreter, which has PyYAML, runs it.
    pytest.importorskip("yaml")
    write(box["project"], {"dbt_project.yml": "name: [finance\n"})

    code, msg, out = full_refresh(box, fake_dbt_loading("CREATE"), python=[sys.executable])

    assert code == 1, out
    assert "dbt_project.yml" in out and "cannot be read" in out
    assert msg == ""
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
def test_the_macro_paths_are_read_without_pyyaml(box, project_file):
    # The python3 on an image's PATH need not be dbt's own interpreter, so the
    # program may run without PyYAML; python3 -S leaves out site-packages, PyYAML
    # with them.
    write(box["project"], {"dbt_project.yml": project_file})
    python = [sys.executable, "-S"]

    code, msg, out = full_refresh(box, fake_dbt_loading("CREATE", macros="custom_macros"), python=python)

    assert code == 0, out + msg
    assert "PyYAML is not importable" in out
    assert (copy_of(box) / "custom_macros" / "continuo_full_refresh.sql").is_file()

    shutil.rmtree(box["work"])
    write(box["project"], {"shared/mine.sql": "{% macro should_full_refresh() %}{{ return(false) }}{% endmacro %}\n"})
    code, msg, out = full_refresh(box, "true", python=python)
    assert code == REFUSED_EXIT, out
    assert msg.startswith("seed_full_refresh_macro_conflict: the project already defines a macro named "
                          "should_full_refresh (shared/mine.sql)"), msg


# ── arguments ────────────────────────────────────────────────────────────────


@pytest.mark.parametrize("options", [["--a-step-of-a-newer-continuo"], ["--full-refresh"], ["--full=analytics.fx"]],
                         ids=["unknown option", "option without its value", "an abbreviation of an option"])
def test_arguments_it_does_not_understand_name_the_outdated_base_image(box, options):
    code, msg, out = run(box, options)

    assert code == USAGE_EXIT, out
    assert msg.startswith("dbt_base_image_outdated: continuo-dbt does not understand its arguments ("), msg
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
    assert msg.startswith("dbt_base_image_outdated: "), msg


def test_the_program_is_executable_by_everyone():
    mode = os.stat(PROGRAM).st_mode
    assert mode & stat.S_IXOTH and mode & stat.S_IROTH, oct(mode)

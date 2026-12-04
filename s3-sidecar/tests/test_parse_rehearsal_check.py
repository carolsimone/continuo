"""Unit tests for parse_rehearsal_check.main.

The log lines are the ones dbt-core 1.12 writes to its file log at debug level
(dbt/tests/test_parse_rehearsal.py pins them against a real dbt).
"""
import pytest

import parse_rehearsal_check

CLEAN_HIT = (
    "\x1b[0m13:57:29.324205 [debug] [MainThread]: Partial parsing enabled: 0 files deleted, 0 files added, 0 files changed.\n"
    "\x1b[0m13:57:29.324449 [debug] [MainThread]: Nothing changed, skipping partial parsing.\n"
    "\x1b[0m13:57:29.324552 [debug] [MainThread]: Partial parsing enabled, no changes found, skipping parsing\n"
)
REPARSED = (
    "\x1b[0m13:57:30.274822 [debug] [MainThread]: Partial parsing enabled: 0 files deleted, 0 files added, 1 files changed.\n"
    "\x1b[0m13:57:30.276334 [info ] [MainThread]: Unable to do partial parsing because change detected to override macro. Starting full parse.\n"
)
DISABLED = "\x1b[0m13:57:31.702378 [debug] [MainThread]: Partial parsing not enabled\n"
NO_MARKER = "\x1b[0m13:57:31.702378 [debug] [MainThread]: Running with dbt=1.12.0-b1\n"


def _run(tmp_path, monkeypatch, *, cache=True, log=None, context="prod"):
    cache_path = tmp_path / "parse-prod" / "partial_parse.msgpack"
    if cache:
        cache_path.parent.mkdir()
        cache_path.write_bytes(b"msgpack")
    log_path = tmp_path / "parse-prod-rehearsal-log" / "dbt.log"
    if log is not None:
        log_path.parent.mkdir()
        log_path.write_text(log)
    monkeypatch.setenv("PARSE_CONTEXT", context)
    monkeypatch.setenv("PARSE_CACHE_PATH", str(cache_path))
    monkeypatch.setenv("PARSE_REHEARSAL_LOG", str(log_path))
    return parse_rehearsal_check.main()


def test_a_clean_partial_parse_hit_passes(tmp_path, monkeypatch):
    assert _run(tmp_path, monkeypatch, log=CLEAN_HIT) == 0


def test_a_missing_cache_fails_46_naming_the_target_path(tmp_path, monkeypatch, caplog):
    assert _run(tmp_path, monkeypatch, cache=False, log=CLEAN_HIT) == 46
    assert "completed without writing partial_parse.msgpack in " + str(tmp_path / "parse-prod") in caplog.text
    assert "DBT_TARGET_PATH" in caplog.text
    assert "--target-path" in caplog.text


def test_a_rehearsal_that_reparsed_fails_42_with_the_reason_dbt_gave(tmp_path, monkeypatch, caplog):
    assert _run(tmp_path, monkeypatch, log=REPARSED, context="candidate") == 42
    assert "continuo parse-rehearsal FAILED (candidate)" in caplog.text
    assert "the project re-parses under run-pod conditions" in caplog.text
    assert "Unable to do partial parsing because change detected to override macro" in caplog.text


def test_a_project_with_partial_parsing_disabled_fails_43(tmp_path, monkeypatch, caplog):
    assert _run(tmp_path, monkeypatch, log=DISABLED) == 43
    assert "partial parsing is DISABLED in this project" in caplog.text


# Disabled is told apart from a re-parse even when both lines show, as the two
# conditions are distinct and the disabled one is the one to fix first.
def test_disabled_wins_over_a_reparse(tmp_path, monkeypatch):
    assert _run(tmp_path, monkeypatch, log=DISABLED + REPARSED) == 43


def test_a_rehearsal_with_no_clean_hit_fails_45(tmp_path, monkeypatch, caplog):
    assert _run(tmp_path, monkeypatch, log=NO_MARKER) == 45
    assert "did not report a clean partial-parse hit" in caplog.text


def test_a_rehearsal_that_wrote_no_log_fails_47_naming_the_log_path(tmp_path, monkeypatch, caplog):
    assert _run(tmp_path, monkeypatch, log=None) == 47
    assert str(tmp_path / "parse-prod-rehearsal-log" / "dbt.log") in caplog.text
    assert "--log-path" in caplog.text


@pytest.mark.parametrize("missing", ["PARSE_CONTEXT", "PARSE_CACHE_PATH", "PARSE_REHEARSAL_LOG"])
def test_a_missing_setting_exits_2(tmp_path, monkeypatch, missing):
    monkeypatch.setenv("PARSE_CONTEXT", "prod")
    monkeypatch.setenv("PARSE_CACHE_PATH", str(tmp_path / "c"))
    monkeypatch.setenv("PARSE_REHEARSAL_LOG", str(tmp_path / "l"))
    monkeypatch.delenv(missing)
    with pytest.raises(SystemExit) as e:
        parse_rehearsal_check.main()
    assert e.value.code == 2


# A parse command run under a umask stricter than 022 leaves dbt's files
# readable only to the team image's user; the check, which runs as another
# user, says so rather than that dbt wrote nothing.
def test_an_unreadable_log_names_the_permission(tmp_path, monkeypatch, caplog):
    import builtins
    real_open = builtins.open
    log_path = str(tmp_path / "parse-prod-rehearsal-log" / "dbt.log")

    def deny(path, *args, **kwargs):
        if str(path) == log_path:
            raise PermissionError(13, "Permission denied", str(path))
        return real_open(path, *args, **kwargs)

    monkeypatch.setattr(builtins, "open", deny)
    assert _run(tmp_path, monkeypatch, log=CLEAN_HIT) == 47
    assert "cannot read the rehearsal's debug log at " + log_path in caplog.text
    assert "umask" in caplog.text


def test_an_unreadable_cache_names_the_permission(tmp_path, monkeypatch, caplog):
    cache = str(tmp_path / "parse-prod" / "partial_parse.msgpack")
    monkeypatch.setattr(parse_rehearsal_check.os, "access", lambda path, mode: path != cache)
    assert _run(tmp_path, monkeypatch, log=CLEAN_HIT) == 46
    assert "cannot read the parse cache at " + cache in caplog.text
    assert "umask" in caplog.text

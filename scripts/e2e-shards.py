#!/usr/bin/env python3
"""Splits the e2e suite into shards of about equal running time.

Four subcommands:

  durations  Reads `go test -v` or `go test -json` output (a GitHub Actions log
             is fine: its step and time prefix is ignored) on stdin and prints
             a JSON object mapping each top-level test to its seconds. Subtests
             are left out, since a shard runs a top-level test with all of them.
             Each --add file, a JSON object of the same shape such as the one
             `time` writes, is merged in when it exists.

  time       Runs a command, with its output passed through, and writes
             {"<name>": <seconds it took>} to the --out file, whether the
             command passed or failed. Exits with the command's status. The
             e2e job times the work its first shard runs besides tests this
             way, so the durations file records it the way it records tests.

  plan       Reads the suite's test names (the output of `go test -list '.*'`,
             one name per line; any line that is not a test name is ignored)
             and a durations file, and prints a GitHub Actions matrix:
             {"include": [{"shard": 1, "of": N, "run": "^(TestA|TestB)$",
             "tests": 2, "seconds": 123}, ...]}. Every listed test is in
             exactly one shard, and every shard holds at least one test. A
             test the durations file does not know weighs the median of the
             known ones. Shards are filled longest test first, each test going
             to the shard with the least time so far (the fewest tests on a
             tie), so the plan is the same for the same input. The first shard
             starts with --reserve-first seconds of other work, or with the
             seconds the durations file records under --reserve-first-from.

  refresh    Reads the suite's test names, the committed durations file
             (--durations) and the durations a later run recorded (--fresh),
             and decides whether the committed file needs those times. It
             writes to --out the file a refresh would commit: the fresh time
             of every listed test, the committed time of a listed test the
             run did not record, and the first shard's other work
             (--reserve-first-from) from the run, else from the committed
             file; a test no longer listed is left out. It plans the shards
             with the committed file and measures them with the refreshed
             times, the way the run will take them. It prints a JSON verdict:
             {"refresh": bool, "margin": M, "shards": N, "current": {...},
             "refreshed": {...}}, where current is the committed plan and
             refreshed the plan of the refreshed file, each with every
             shard's "seconds" and "tests", its "slowest" and "fastest" shard
             and their "spread" (slowest over fastest, minus one). refresh is
             true when the committed plan's spread is above --margin and the
             refreshed plan's slowest shard is at least 5% (MIN_GAIN) shorter
             than the committed plan's. A spread is null when the fastest shard takes no time
             and the slowest some. --body writes a Markdown summary of the
             two plans.

durations, plan and refresh print only their JSON result on stdout, and time
only the command's own output; diagnostics go to stderr.
"""

import argparse
import json
import logging
import math
import re
import statistics
import subprocess
import sys
import time

log = logging.getLogger("e2e-shards")

# A top-level test result line of `go test -v`. A subtest's name holds a "/",
# which \w+ does not match, so subtests are never taken.
RESULT_LINE = re.compile(r"--- (?:PASS|FAIL|SKIP): (Test\w+) \(([0-9.]+)s\)")
TEST_NAME = re.compile(r"^Test\w*$")
# The weight of a test when the durations file knows no test at all.
DEFAULT_SECONDS = 60.0
# The share of the slowest shard a refresh must save to be proposed. Shards
# that cannot be balanced (five equal tests in two shards) stay apart whatever
# the times, and a smaller gain is run-to-run noise.
MIN_GAIN = 0.05


def parse_durations(lines):
    """Returns {test: seconds} for each top-level test result found in lines."""
    durations = {}
    for line in lines:
        line = line.rstrip("\n")
        if line.startswith("{"):
            try:
                event = json.loads(line)
            except json.JSONDecodeError:
                event = None
            if isinstance(event, dict):
                test = event.get("Test", "")
                if (
                    event.get("Action") in ("pass", "fail", "skip")
                    and TEST_NAME.match(test)
                    and "Elapsed" in event
                ):
                    durations[test] = float(event["Elapsed"])
                continue
        match = RESULT_LINE.search(line)
        if match:
            durations[match.group(1)] = float(match.group(2))
    return durations


def merge_durations(durations, paths):
    """Returns durations with the entries of each existing JSON file in paths added."""
    merged = dict(durations)
    for path in paths:
        try:
            with open(path, encoding="utf-8") as f:
                extra = json.load(f)
        except FileNotFoundError:
            log.info("%s does not exist; nothing added from it", path)
            continue
        merged.update({k: float(v) for k, v in extra.items()})
    return merged


def time_command(name, out, command):
    """Runs command, writes {name: seconds} to out, and returns its exit status."""
    start = time.monotonic()
    try:
        rc = subprocess.call(command)
    except OSError as err:
        log.error("cannot run %s: %s", command[0], err)
        rc = 127
    seconds = round(time.monotonic() - start, 2)
    with open(out, "w", encoding="utf-8") as f:
        json.dump({name: seconds}, f)
    log.info("%s took %.0fs and exited %d", name, seconds, rc)
    return rc


def parse_test_list(lines):
    """Returns the test names in lines, in order, each once."""
    seen = []
    for line in lines:
        name = line.strip()
        if TEST_NAME.match(name) and name not in seen:
            seen.append(name)
    return seen


def plan(tests, durations, shards, reserve_first=0.0):
    """Assigns every test to one shard and returns the shards in order.

    Each shard is {"tests": [names in suite order], "seconds": float}. The
    first shard starts with reserve_first seconds of other work.
    """
    if shards < 1:
        raise ValueError("the number of shards must be at least 1")
    if not tests:
        raise ValueError("the test list is empty")
    known = [durations[t] for t in tests if t in durations]
    fallback = statistics.median(known) if known else DEFAULT_SECONDS
    unknown = [t for t in tests if t not in durations]
    if unknown:
        log.warning(
            "%d tests have no recorded duration and weigh %.0fs each: %s",
            len(unknown),
            fallback,
            ", ".join(unknown),
        )
    gone = sorted(set(durations) - set(tests))
    if gone:
        log.info("%d recorded tests are no longer in the suite: %s", len(gone), ", ".join(gone))

    weight = {t: durations.get(t, fallback) for t in tests}
    count = min(shards, len(tests))
    loads = [0.0] * count
    loads[0] = float(reserve_first)
    members = [[] for _ in range(count)]
    for test in sorted(tests, key=lambda t: (-weight[t], t)):
        target = min(range(count), key=lambda i: (loads[i], len(members[i]), i))
        members[target].append(test)
        loads[target] += weight[test]

    # Every shard runs at least one test: a shard with none would build a whole
    # stack and pass having run nothing. Filling by time leaves a shard empty
    # when the first shard's reserved time outweighs the tests. Each empty
    # shard takes the lightest test of the shard with the most tests, which
    # holds at least two, since there are no more shards than tests.
    for empty in [i for i in range(count) if not members[i]]:
        donor = max(range(count), key=lambda i: (len(members[i]), loads[i], -i))
        moved = min(members[donor], key=lambda t: (weight[t], t))
        members[donor].remove(moved)
        loads[donor] -= weight[moved]
        members[empty].append(moved)
        loads[empty] += weight[moved]

    order = {t: i for i, t in enumerate(tests)}
    return [
        {"tests": sorted(m, key=order.get), "seconds": round(loads[i], 1)}
        for i, m in enumerate(members)
    ]


def run_pattern(tests):
    """Returns the `go test -run` pattern that matches exactly these tests."""
    return "^(" + "|".join(tests) + ")$"


def matrix(shards):
    """Returns the GitHub Actions matrix for the shards."""
    include = []
    for i, shard in enumerate(shards, start=1):
        include.append(
            {
                "shard": i,
                "of": len(shards),
                "run": run_pattern(shard["tests"]),
                "tests": len(shard["tests"]),
                "seconds": shard["seconds"],
            }
        )
    return {"include": include}


def check_cover(tests, shards):
    """Raises if a shard has no test, or a test is in no shard's pattern or in more than one."""
    for i, shard in enumerate(shards, start=1):
        if not shard["tests"]:
            raise AssertionError(f"shard {i} has no test")
    patterns = [re.compile(run_pattern(s["tests"])) for s in shards]
    for test in tests:
        hits = sum(1 for p in patterns if p.fullmatch(test))
        if hits != 1:
            raise AssertionError(f"{test} matches {hits} shard patterns, not 1")


def read_test_list(path):
    """Returns the test names in the file at path, or raises ValueError."""
    try:
        with open(path, encoding="utf-8") as f:
            return parse_test_list(f)
    except OSError as err:
        raise ValueError(f"cannot read {path}: {err.strerror}") from None


def read_durations(path):
    """Returns the {test: seconds} object of the JSON file at path, or raises ValueError."""
    try:
        with open(path, encoding="utf-8") as f:
            data = json.load(f)
    except OSError as err:
        raise ValueError(f"cannot read {path}: {err.strerror}") from None
    except json.JSONDecodeError as err:
        raise ValueError(f"{path} is not JSON: {err}") from None
    if not isinstance(data, dict):
        raise ValueError(f"{path} holds no JSON object of test times")
    try:
        return {k: float(v) for k, v in data.items()}
    except (TypeError, ValueError):
        raise ValueError(f"{path} holds a time that is not a number") from None


def refreshed_durations(tests, committed, fresh, reserve_name=None):
    """Returns the durations file a refresh commits: a fresh time where the run
    recorded one, else the committed time, for every listed test and the
    reserve; a test no longer listed is left out."""
    keep = list(tests) + ([reserve_name] if reserve_name else [])
    merged = {}
    for name in keep:
        if name in fresh:
            merged[name] = fresh[name]
        elif name in committed:
            merged[name] = committed[name]
    return dict(sorted(merged.items()))


def split_reserve(durations, reserve_name):
    """Returns (the durations without the reserve, the reserve's seconds or 0)."""
    rest = dict(durations)
    reserve = rest.pop(reserve_name, 0.0) if reserve_name else 0.0
    return rest, reserve


def measure(shards, tests, durations, reserve):
    """Returns how long each shard runs when its tests take the times in
    durations (a test with none weighs their median) and the first shard
    also runs reserve seconds."""
    known = [durations[t] for t in tests if t in durations]
    fallback = statistics.median(known) if known else DEFAULT_SECONDS
    seconds = [sum(durations.get(t, fallback) for t in s["tests"]) for s in shards]
    seconds[0] += reserve
    return [round(x, 1) for x in seconds]


def spread_of(seconds):
    """Returns how much longer the slowest shard runs than the fastest, as a fraction."""
    slowest, fastest = max(seconds), min(seconds)
    if fastest <= 0:
        return math.inf if slowest > 0 else 0.0
    return slowest / fastest - 1


def summary(shards, seconds):
    """Returns the verdict's description of one plan."""
    return {
        "seconds": seconds,
        "tests": [len(s["tests"]) for s in shards],
        "slowest": max(seconds),
        "fastest": min(seconds),
        "spread": spread_of(seconds),
    }


def jsonable(verdict):
    """Returns the verdict with an infinite spread written as null, since
    standard JSON has no infinity."""
    out = dict(verdict)
    for key in ("current", "refreshed"):
        plan_summary = dict(out[key])
        if math.isinf(plan_summary["spread"]):
            plan_summary["spread"] = None
        out[key] = plan_summary
    return out


def refresh(tests, committed, fresh, shards, margin, reserve_name=None):
    """Returns (the verdict, the refreshed durations file)."""
    if margin < 0:
        raise ValueError("the margin must not be negative")
    if not tests:
        raise ValueError("the test list is empty")
    if not any(t in fresh for t in tests):
        raise ValueError("the run recorded no time for any listed test")
    merged = refreshed_durations(tests, committed, fresh, reserve_name)
    new_times, new_reserve = split_reserve(merged, reserve_name)
    committed_times, committed_reserve = split_reserve(committed, reserve_name)

    # Both plans are measured with the new times: that is how long their
    # shards run now.
    current_plan = plan(tests, committed_times, shards, committed_reserve)
    refreshed_plan = plan(tests, new_times, shards, new_reserve)
    current = summary(current_plan, measure(current_plan, tests, new_times, new_reserve))
    refreshed = summary(refreshed_plan, measure(refreshed_plan, tests, new_times, new_reserve))
    verdict = {
        "refresh": current["spread"] > margin
        and refreshed["slowest"] <= current["slowest"] * (1 - MIN_GAIN),
        "margin": margin,
        "shards": len(current_plan),
        "current": current,
        "refreshed": refreshed,
    }
    return verdict, merged


def percent(fraction):
    """Returns a fraction as a whole percentage, such as 131%."""
    return "infinitely" if math.isinf(fraction) else f"{fraction * 100:.0f}%"


def shard_cell(tests, seconds):
    """Returns a table cell such as "3 tests, 10.0 min"."""
    return f"{tests} test{'' if tests == 1 else 's'}, {seconds / 60:.1f} min"


def body(verdict):
    """Returns the Markdown summary of a verdict's two plans."""
    current, refreshed = verdict["current"], verdict["refreshed"]
    if verdict["refresh"]:
        lead = (
            f"With the times of the latest run, the shards `tests/e2e/durations.json` plans run "
            f"{percent(current['spread'])} apart, slowest against fastest: more than the "
            f"{percent(verdict['margin'])} margin. The refreshed times plan a slowest shard of "
            f"{refreshed['slowest'] / 60:.1f} min instead of {current['slowest'] / 60:.1f} min."
        )
    else:
        lead = (
            f"With the times of the latest run, the shards `tests/e2e/durations.json` plans run "
            f"{percent(current['spread'])} apart, slowest against fastest (margin "
            f"{percent(verdict['margin'])}), and refreshed times would plan a slowest shard of "
            f"{refreshed['slowest'] / 60:.1f} min against {current['slowest'] / 60:.1f} min: "
            f"no refresh is needed."
        )
    rows = ["| Shard | Now | After the refresh |", "|---|---|---|"]
    for i in range(verdict["shards"]):
        rows.append(
            f"| {i + 1} | {shard_cell(current['tests'][i], current['seconds'][i])} "
            f"| {shard_cell(refreshed['tests'][i], refreshed['seconds'][i])} |"
        )
    return lead + "\n\n" + "\n".join(rows) + "\n"


def main(argv):
    logging.basicConfig(stream=sys.stderr, level=logging.INFO, format="%(name)s: %(levelname)s: %(message)s")
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="subcommand", required=True)
    d = sub.add_parser("durations", help="read go test output on stdin, print {test: seconds}")
    d.add_argument(
        "--add",
        action="append",
        default=[],
        help="JSON file of {name: seconds} to merge in when it exists (repeatable)",
    )
    t = sub.add_parser("time", help="run a command and write {name: seconds} to a file")
    t.add_argument("--name", required=True, help="the name to record the seconds under")
    t.add_argument("--out", required=True, help="the JSON file to write")
    t.add_argument("cmd", nargs=argparse.REMAINDER, help="-- then the command and its arguments")
    # The inputs plan and refresh share.
    planning = argparse.ArgumentParser(add_help=False)
    planning.add_argument("--tests", required=True, help="file with the output of go test -list '.*'")
    planning.add_argument("--durations", required=True, help="the committed JSON file of {test: seconds}")
    planning.add_argument("--shards", required=True, type=int, help="how many shards to make")
    p = sub.add_parser("plan", parents=[planning], help="print a GitHub Actions matrix of shards")
    reserve = p.add_mutually_exclusive_group()
    reserve.add_argument(
        "--reserve-first",
        type=float,
        default=0.0,
        help="seconds of other work the first shard runs besides its tests",
    )
    reserve.add_argument(
        "--reserve-first-from",
        metavar="NAME",
        help="the name the durations file records the first shard's other work under",
    )
    r = sub.add_parser("refresh", parents=[planning], help="decide whether a run's times should replace the committed ones")
    r.add_argument("--fresh", required=True, help="the JSON file of {test: seconds} a later run recorded")
    r.add_argument("--reserve-first-from", metavar="NAME", help="the name the first shard's other work is recorded under")
    r.add_argument("--margin", type=float, required=True, help="the spread above which the times are refreshed, such as 0.2")
    r.add_argument("--out", required=True, help="the refreshed JSON file to write")
    r.add_argument("--body", help="a Markdown file to write the summary to")
    args = parser.parse_args(argv)

    if args.subcommand == "refresh":
        try:
            tests = read_test_list(args.tests)
            committed = read_durations(args.durations)
            fresh = read_durations(args.fresh)
            verdict, merged = refresh(tests, committed, fresh, args.shards, args.margin, args.reserve_first_from)
        except ValueError as err:
            log.error("%s", err)
            return 2
        with open(args.out, "w", encoding="utf-8") as f:
            json.dump(merged, f, indent=2)
            f.write("\n")
        if args.body:
            with open(args.body, "w", encoding="utf-8") as f:
                f.write(body(verdict))
        log.info(
            "the committed plan's shards run %s apart, the refreshed plan's %s; refresh: %s",
            percent(verdict["current"]["spread"]),
            percent(verdict["refreshed"]["spread"]),
            verdict["refresh"],
        )
        print(json.dumps(jsonable(verdict), allow_nan=False))
        return 0

    if args.subcommand == "durations":
        durations = merge_durations(parse_durations(sys.stdin), args.add)
        if not durations:
            log.error("no top-level test result found on stdin, and nothing to add")
            return 1
        print(json.dumps(dict(sorted(durations.items())), indent=2))
        return 0

    if args.subcommand == "time":
        cmd = args.cmd[1:] if args.cmd[:1] == ["--"] else args.cmd
        if not cmd:
            log.error("time needs a command after --")
            return 2
        return time_command(args.name, args.out, cmd)

    try:
        tests = read_test_list(args.tests)
        durations = read_durations(args.durations)
    except ValueError as err:
        log.error("%s", err)
        return 2
    reserve_first = args.reserve_first
    if args.reserve_first_from:
        if args.reserve_first_from in durations:
            durations, reserve_first = split_reserve(durations, args.reserve_first_from)
        else:
            log.warning("the durations file records no %s; the first shard reserves no time", args.reserve_first_from)
    try:
        shards = plan(tests, durations, args.shards, reserve_first)
    except ValueError as err:
        log.error("%s", err)
        return 2
    check_cover(tests, shards)
    for i, shard in enumerate(shards, start=1):
        log.info("shard %d: %d tests, about %.0f min", i, len(shard["tests"]), shard["seconds"] / 60)
    print(json.dumps(matrix(shards), separators=(",", ":")))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

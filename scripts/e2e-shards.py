#!/usr/bin/env python3
"""Splits the e2e suite into shards of about equal running time.

Three subcommands:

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

durations and plan print only their JSON result on stdout, and time only the
command's own output; diagnostics go to stderr.
"""

import argparse
import json
import logging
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
    p = sub.add_parser("plan", help="print a GitHub Actions matrix of shards")
    p.add_argument("--tests", required=True, help="file with the output of go test -list '.*'")
    p.add_argument("--durations", required=True, help="JSON file of {test: seconds}")
    p.add_argument("--shards", required=True, type=int, help="how many shards to make")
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
    args = parser.parse_args(argv)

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

    with open(args.tests, encoding="utf-8") as f:
        tests = parse_test_list(f)
    with open(args.durations, encoding="utf-8") as f:
        durations = {k: float(v) for k, v in json.load(f).items()}
    reserve_first = args.reserve_first
    if args.reserve_first_from:
        if args.reserve_first_from in durations:
            reserve_first = durations.pop(args.reserve_first_from)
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

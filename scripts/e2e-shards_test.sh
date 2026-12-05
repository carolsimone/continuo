#!/usr/bin/env bash
# Runs scripts/e2e-shards.py: durations reads top-level test times from go test
# output and merges recorded ones, time records how long a command took, and
# plan puts every test in exactly one shard, balances the shards, weighs a test
# with no recorded time as the median, reserves the first shard's other work,
# and refuses input it cannot plan.
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"; S="${HERE}/e2e-shards.py"
fail=0
pass(){ echo "ok - $1"; }
miss(){ echo "NOT OK - $1"; fail=1; }

tmp="$(mktemp -d "${TMPDIR:-/tmp}/e2e-shards_test.XXXXXX")"
trap 'rm -rf "${tmp}"' EXIT

# durations: a GitHub Actions log line keeps its step and time prefix, a
# subtest is left out, and go test -json events are read as well.
cat > "${tmp}/log.txt" <<'LOG'
ci	Start ui + deploy + e2e	2026-12-04T19:13:42.1Z --- PASS: TestA (158.78s)
ci	Start ui + deploy + e2e	2026-12-04T19:13:42.1Z --- FAIL: TestB (12.50s)
ci	Start ui + deploy + e2e	2026-12-04T19:13:42.1Z     --- PASS: TestB/a_subtest (3.00s)
=== RUN   TestC
--- SKIP: TestC (0.00s)
{"Action":"pass","Test":"TestD","Elapsed":7.5}
{"Action":"pass","Test":"TestD/sub","Elapsed":1}
{"Action":"output","Test":"TestE","Output":"--- PASS: TestE (2.00s)\n"}
LOG
got="$(python3 "$S" durations < "${tmp}/log.txt" 2>/dev/null)"
want='{"TestA": 158.78, "TestB": 12.5, "TestC": 0.0, "TestD": 7.5}'
norm="$(python3 -I -c 'import json,sys; print(json.dumps(json.loads(sys.stdin.read()), sort_keys=True))' <<<"$got" 2>&1)"
if [ "$norm" = "$want" ]; then pass "durations reads top-level results only"; else miss "durations reads top-level results only (got '$norm')"; fi

if ! python3 "$S" durations < /dev/null >/dev/null 2>&1; then pass "durations refuses input with no result"; else miss "durations refuses input with no result"; fi

# durations --add merges each file that exists and skips one that does not.
echo '{"container-tests": 110.5}' > "${tmp}/extra.json"
got="$(python3 "$S" durations --add "${tmp}/extra.json" --add "${tmp}/missing.json" < "${tmp}/log.txt" 2>/dev/null \
  | python3 -I -c 'import json,sys; d=json.load(sys.stdin); print(d.get("container-tests"), d.get("TestA"))' 2>&1)"
if [ "$got" = "110.5 158.78" ]; then pass "durations merges an added file and skips a missing one"; else miss "durations merges an added file and skips a missing one (got '$got')"; fi
if python3 "$S" durations --add "${tmp}/extra.json" < /dev/null >/dev/null 2>&1; then pass "durations passes on an added file alone"; else miss "durations passes on an added file alone"; fi

# time: the command's output passes through, its status is the exit status,
# and the seconds land in the file under the name, even when it fails.
out="$(python3 "$S" time --name work --out "${tmp}/t.json" -- bash -c 'echo hello; sleep 1; exit 3' 2>/dev/null)"; rc=$?
rec="$(python3 -I -c 'import json,sys; d=json.load(open(sys.argv[1])); print(list(d), d["work"] >= 1)' "${tmp}/t.json" 2>&1)"
if [ "$rc" -eq 3 ] && [ "$out" = "hello" ] && [ "$rec" = "['work'] True" ]; then pass "time records a failing command and passes its status on"; else miss "time records a failing command and passes its status on (exit $rc, out '$out', record '$rec')"; fi
python3 "$S" time --name work --out "${tmp}/t2.json" -- true >/dev/null 2>&1; rc=$?
if [ "$rc" -eq 0 ] && [ -s "${tmp}/t2.json" ]; then pass "time passes a passing command"; else miss "time passes a passing command (exit $rc)"; fi
python3 "$S" time --name work --out "${tmp}/t3.json" -- >/dev/null 2>&1; rc=$?
if [ "$rc" -eq 2 ]; then pass "time refuses no command"; else miss "time refuses no command (exit $rc)"; fi

# plan: five tests listed the way go test -list prints them.
printf 'TestA\nTestB\nTestC\nTestD\nTestNew\nok  \tgithub.com/x/e2e\t0.4s\n' > "${tmp}/list.txt"
echo '{"TestA": 100, "TestB": 60, "TestC": 40, "TestD": 20, "TestGone": 5}' > "${tmp}/dur.json"

out="$(python3 "$S" plan --tests "${tmp}/list.txt" --durations "${tmp}/dur.json" --shards 2 2>"${tmp}/err.txt")"; rc=$?

# Every listed test matches exactly one shard's -run pattern.
cover="$(python3 -I -c '
import json, re, sys
m = json.loads(sys.argv[1])["include"]
tests = ["TestA", "TestB", "TestC", "TestD", "TestNew"]
bad = [t for t in tests if sum(bool(re.fullmatch(s["run"], t)) for s in m) != 1]
extra = [t for t in ["TestAB", "TestGone", "TestA/sub"] if any(re.fullmatch(s["run"], t) for s in m)]
print("ok" if not bad and not extra else "bad=%s extra=%s" % (bad, extra))
' "$out" 2>&1)"
if [ "$rc" -eq 0 ] && [ "$cover" = "ok" ]; then pass "plan puts every test in exactly one shard"; else miss "plan puts every test in exactly one shard (exit $rc, $cover)"; fi

# Longest first, each to the lightest shard. TestNew weighs the median of the
# listed tests' times (50), and TestGone, no longer listed, counts for nothing:
# TestA(100) -> 1, TestB(60) -> 2, TestNew(50) -> 2, TestC(40) -> 1,
# TestD(20) -> 2. Each shard keeps the suite's order.
shape="$(python3 -I -c '
import json, sys
for s in json.loads(sys.argv[1])["include"]:
    print(s["shard"], s["of"], s["tests"], s["seconds"], s["run"])
' "$out" 2>&1)"
want=$'1 2 2 140.0 ^(TestA|TestC)$\n2 2 3 130.0 ^(TestB|TestD|TestNew)$'
if [ "$shape" = "$want" ]; then pass "plan balances longest first"; else miss "plan balances longest first (got '$shape')"; fi

if grep -q "TestNew" "${tmp}/err.txt" && grep -q "50s" "${tmp}/err.txt"; then pass "plan warns about a test with no recorded time"; else miss "plan warns about a test with no recorded time ($(cat "${tmp}/err.txt"))"; fi

again="$(python3 "$S" plan --tests "${tmp}/list.txt" --durations "${tmp}/dur.json" --shards 2 2>/dev/null)"
if [ "$again" = "$out" ]; then pass "plan is the same for the same input"; else miss "plan is the same for the same input"; fi

# --reserve-first loads shard 1 before any test. A reserve larger than all the
# tests would leave shard 1 with none, so it takes the lightest test, TestD,
# from shard 2, and every other test goes to shard 2.
res="$(python3 "$S" plan --tests "${tmp}/list.txt" --durations "${tmp}/dur.json" --shards 2 --reserve-first 1000 2>/dev/null \
  | python3 -I -c 'import json,sys; m=json.load(sys.stdin)["include"]; print(m[0]["run"], m[1]["run"])' 2>&1)"
if [ "$res" = '^(TestD)$ ^(TestA|TestB|TestC|TestNew)$' ]; then pass "plan counts the first shard's reserved time and leaves it no empty"; else miss "plan counts the first shard's reserved time and leaves it no empty (got '$res')"; fi

# --reserve-first-from reads the reserve from the durations file, under a name
# that is no test: the same plan as --reserve-first with that value, and the
# name is never a test of any shard.
echo '{"TestA": 100, "TestB": 60, "TestC": 40, "TestD": 20, "container-tests": 1000}' > "${tmp}/dur-res.json"
from="$(python3 "$S" plan --tests "${tmp}/list.txt" --durations "${tmp}/dur-res.json" --shards 2 --reserve-first-from container-tests 2>/dev/null)"
direct="$(python3 "$S" plan --tests "${tmp}/list.txt" --durations "${tmp}/dur.json" --shards 2 --reserve-first 1000 2>/dev/null)"
if [ -n "$from" ] && [ "$from" = "$direct" ] && ! grep -q container-tests <<<"$from"; then pass "plan reserves the time the durations file records"; else miss "plan reserves the time the durations file records (got '$from', want '$direct')"; fi
python3 "$S" plan --tests "${tmp}/list.txt" --durations "${tmp}/dur.json" --shards 2 --reserve-first-from container-tests >/dev/null 2>"${tmp}/err2.txt"; rc=$?
if [ "$rc" -eq 0 ] && grep -q "records no container-tests" "${tmp}/err2.txt"; then pass "plan warns when the durations file records no reserve"; else miss "plan warns when the durations file records no reserve (exit $rc)"; fi

# Tests that all weigh nothing spread one per shard instead of all landing in
# shard 1, so no shard builds a stack to run no test.
printf 'TestP\nTestQ\nTestR\nTestS\n' > "${tmp}/zero-list.txt"
echo '{"TestP": 0, "TestQ": 0, "TestR": 0, "TestS": 0}' > "${tmp}/zero.json"
z="$(python3 "$S" plan --tests "${tmp}/zero-list.txt" --durations "${tmp}/zero.json" --shards 4 2>/dev/null \
  | python3 -I -c 'import json,sys; print(" ".join(s["run"] for s in json.load(sys.stdin)["include"]))' 2>&1)"
if [ "$z" = '^(TestP)$ ^(TestQ)$ ^(TestR)$ ^(TestS)$' ]; then pass "plan spreads tests that weigh nothing"; else miss "plan spreads tests that weigh nothing (got '$z')"; fi

# No plan, whatever the reserve and the weights, has a shard with no test.
empty="$(python3 -I - "$S" <<'PY' 2>&1
import importlib.util, itertools, sys
spec = importlib.util.spec_from_file_location("shards", sys.argv[1])
m = importlib.util.module_from_spec(spec); spec.loader.exec_module(m)
bad = []
for n_tests, weights, reserve in itertools.product(range(1, 8), ([0], [0, 5], [1, 100], [7]), (0, 50, 10_000)):
    tests = [f"Test{i}" for i in range(n_tests)]
    dur = {t: weights[i % len(weights)] for i, t in enumerate(tests)}
    for shards in range(1, n_tests + 3):
        plan = m.plan(tests, dur, shards, reserve)
        if any(not s["tests"] for s in plan) or sorted(t for s in plan for t in s["tests"]) != sorted(tests):
            bad.append((n_tests, weights, reserve, shards))
print("ok" if not bad else f"bad: {bad[:3]}")
PY
)"
if [ "$empty" = "ok" ]; then pass "plan never leaves a shard empty or drops a test"; else miss "plan never leaves a shard empty or drops a test ($empty)"; fi

# More shards than tests: one shard per test, none empty.
n="$(python3 "$S" plan --tests "${tmp}/list.txt" --durations "${tmp}/dur.json" --shards 9 2>/dev/null \
  | python3 -I -c 'import json,sys; m=json.load(sys.stdin)["include"]; print(len(m), min(s["tests"] for s in m), m[0]["of"])' 2>&1)"
if [ "$n" = "5 1 5" ]; then pass "plan makes no empty shard"; else miss "plan makes no empty shard (got '$n')"; fi

: > "${tmp}/empty.txt"
python3 "$S" plan --tests "${tmp}/empty.txt" --durations "${tmp}/dur.json" --shards 2 >/dev/null 2>&1; rc=$?
if [ "$rc" -eq 2 ]; then pass "plan refuses an empty test list"; else miss "plan refuses an empty test list (exit $rc)"; fi

python3 "$S" plan --tests "${tmp}/list.txt" --durations "${tmp}/dur.json" --shards 0 >/dev/null 2>&1; rc=$?
if [ "$rc" -eq 2 ]; then pass "plan refuses zero shards"; else miss "plan refuses zero shards (exit $rc)"; fi

echo '{}' > "${tmp}/none.json"
w="$(python3 "$S" plan --tests "${tmp}/list.txt" --durations "${tmp}/none.json" --shards 1 2>/dev/null \
  | python3 -I -c 'import json,sys; print(json.load(sys.stdin)["include"][0]["seconds"])' 2>&1)"
if [ "$w" = "300.0" ]; then pass "plan weighs every test 60s when no time is recorded"; else miss "plan weighs every test 60s when no time is recorded (got '$w')"; fi

exit "$fail"

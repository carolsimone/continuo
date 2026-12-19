"""Checks a render of deploy/continuo-worker, the chart of the worker alone.

  assert-worker-chart.py WORKER_RENDER MAIN_RENDER
  assert-worker-chart.py --labels RENDER
  assert-worker-chart.py --file-folder LIMIT RENDER

WORKER_RENDER is `helm template` of continuo-worker, MAIN_RENDER of continuo,
both with the same worker settings (the worker block, the images, the
warehouse engine, the Job ServiceAccount, the Job network's destinations and
the metrics scrapers; lint-worker-chart.sh renders them). It fails, naming
what differs, unless:

- continuo-worker renders the worker's objects alone: the Deployment, Service,
  ServiceAccount, Role and RoleBinding worker, its identity, registration,
  policy, settings and config objects, the Job ServiceAccount, the two
  NetworkPolicies of the Job network and, when the main render has them, the
  metrics scrape NetworkPolicy and the admission policy and its binding, and
  nothing of the control plane;
- each of those objects is the one the chart continuo renders for its own
  worker, but for what the two charts set apart on purpose: the worker's
  connection (EXECUTION_CONTROLLER_ADDR), the ConfigMap the worker reads its
  settings from (whose keys hold the values of the chart continuo's shared
  ConfigMap), the chart's labels, the Job network policy's rule for the chart
  continuo's bundled Postgres, the components the scrape NetworkPolicy admits
  scrapers to (the worker alone in continuo-worker), the admission policy's
  exemption of the chart continuo's setup Jobs, and the setting its message
  names for the Job ServiceAccount (execution.jobServiceAccount,
  worker.jobServiceAccount).

With --labels it checks one render alone: every label and selector value is
a string, as Kubernetes requires, also for a release whose name YAML reads as
a number or a boolean (123, true).

With --file-folder it checks one render alone: the worker's file folder, the
emptyDir worker-files, has the size limit LIMIT, and the worker gets LIMIT as
WORKER_FILE_DIR_SIZE_LIMIT, the limit it measures the folder against.

test-assert-worker-chart.py runs check(), label_problems() and
file_folder_problems() on hand-made renders.
"""
import argparse
import copy
import difflib
import json
import logging
import sys

import yaml

logger = logging.getLogger("assert-worker-chart")

SETTINGS_KEYS = (
    "WAREHOUSE_ENGINE",
    "LOG_LEVEL",
    "METRICS_PORT",
    "JOB_TTL_SECONDS",
    "CONTINUO_DBT_IMAGE",
    "JOB_SERVICE_ACCOUNT",
    "CONTINUO_VERSION",
)
# The worker's objects both charts render, by kind and name, for a release
# named continuo.
SHARED = {
    ("Deployment", "worker"),
    ("Service", "worker"),
    ("ServiceAccount", "worker"),
    ("Role", "worker"),
    ("RoleBinding", "worker"),
    ("Secret", "continuo-worker-identity"),
    ("ConfigMap", "continuo-worker-policy"),
    ("ConfigMap", "continuo-worker-settings"),
    ("ServiceAccount", "continuo-job"),
    ("NetworkPolicy", "continuo-allow-worker-files"),
    ("NetworkPolicy", "continuo-job-egress"),
}
# The objects both charts render only with some settings.
SHARED_WHEN_RENDERED = {
    ("NetworkPolicy", "continuo-allow-metrics-scrape"),
}
# The objects continuo-worker renders and the chart continuo does not.
OWN = {("Secret", "continuo-worker-registration"), ("ConfigMap", "continuo-worker-config")}
SCRAPE = ("NetworkPolicy", "continuo-allow-metrics-scrape")


def key(doc):
    return (doc["kind"], doc["metadata"]["name"])


def strip_meta(doc):
    doc = copy.deepcopy(doc)
    meta = doc["metadata"]
    for drop in ("labels", "namespace"):
        meta.pop(drop, None)
    tmpl = doc.get("spec", {}).get("template") if isinstance(doc.get("spec"), dict) else None
    if tmpl:
        (tmpl.get("metadata", {}).get("annotations") or {}).pop("checksum/config", None)
    return doc


def without_chart_differences(k, worker, main):
    """The two charts' renders of object k, less what they set apart on purpose."""
    w, m = strip_meta(worker), strip_meta(main)
    if k == ("Deployment", "worker"):
        for d in (w, m):
            c = d["spec"]["template"]["spec"]["containers"][0]
            c["env"] = [e for e in c["env"] if e["name"] != "EXECUTION_CONTROLLER_ADDR"]
            c.pop("envFrom", None)
    if k == ("NetworkPolicy", "continuo-job-egress"):
        m["spec"]["egress"] = [r for r in m["spec"]["egress"]
                               if not any((p.get("podSelector") or {}).get("matchLabels", {}).get("app.kubernetes.io/name") == "postgresql"
                                          for p in r.get("to", []))]
    if k == SCRAPE:
        for d in (w, m):
            for expr in d["spec"]["podSelector"].get("matchExpressions", []):
                expr["values"] = ["<the chart's components>"]
    if k[0] == "ValidatingAdmissionPolicy":
        m["spec"].pop("matchConditions", None)
        for v in m["spec"]["validations"]:
            if "messageExpression" in v:
                v["messageExpression"] = v["messageExpression"].replace("(execution.jobServiceAccount)", "(worker.jobServiceAccount)")
    return w, m


def check(worker_docs, main_docs):
    """Returns the problems of a continuo-worker render held to a continuo
    render with the same worker settings, each a sentence; none when it holds."""
    worker = {key(d): d for d in worker_docs}
    main = {key(d): d for d in main_docs}
    problems = []

    shared = set(SHARED)
    shared |= {k for k in main if k in SHARED_WHEN_RENDERED or k[0] in ("ValidatingAdmissionPolicy", "ValidatingAdmissionPolicyBinding")}
    want = shared | OWN
    got = set(worker)
    if got != want:
        problems.append(f"continuo-worker renders {sorted(got - want)} beyond the worker's objects, "
                        f"and lacks {sorted(want - got)}")

    for k in sorted(shared & got):
        if k not in main:
            problems.append(f"the chart continuo renders no {k}")
            continue
        w, m = without_chart_differences(k, worker[k], main[k])
        if w != m:
            diff = difflib.unified_diff(json.dumps(m, indent=1, sort_keys=True).splitlines(),
                                        json.dumps(w, indent=1, sort_keys=True).splitlines(),
                                        "continuo", "continuo-worker", lineterm="", n=2)
            problems.append(f"{k} differs between the two charts:\n" + "\n".join(diff))

    if SCRAPE in worker:
        values = [e.get("values") for e in worker[SCRAPE]["spec"]["podSelector"].get("matchExpressions", [])]
        if values != [["worker"]]:
            problems.append(f"continuo-worker's scrape NetworkPolicy admits scrapers to {values}, not to the worker alone")

    cm = (worker.get(("ConfigMap", "continuo-worker-config")) or {}).get("data") or {}
    main_cm = (main.get(("ConfigMap", "continuo-config")) or {}).get("data") or {}
    for name in SETTINGS_KEYS:
        if cm.get(name) != main_cm.get(name):
            problems.append(f"{name} is {cm.get(name)!r} in continuo-worker's ConfigMap and {main_cm.get(name)!r} in continuo's")
    if set(cm) != set(SETTINGS_KEYS):
        problems.append(f"continuo-worker's ConfigMap holds {sorted(cm)}, not {sorted(SETTINGS_KEYS)}")
    dep = worker.get(("Deployment", "worker"))
    if dep:
        c = dep["spec"]["template"]["spec"]["containers"][0]
        if c.get("envFrom") != [{"configMapRef": {"name": "continuo-worker-config"}}]:
            problems.append(f"the worker reads {c.get('envFrom')}, not continuo-worker-config")
    return problems


def label_problems(docs):
    """Returns, for each label or selector value of the render that is not a
    string, a sentence that names the object, the path and the value."""
    problems = []

    def walk(x, where, path):
        if isinstance(x, dict):
            for k, v in x.items():
                at = f"{path}.{k}" if path else str(k)
                if k in ("labels", "matchLabels") and isinstance(v, dict):
                    for label, value in v.items():
                        if not isinstance(value, str):
                            problems.append(f"{where} {at}.{label} is {value!r}, not a string")
                walk(v, where, at)
        elif isinstance(x, list):
            for i, v in enumerate(x):
                walk(v, where, f"{path}[{i}]")

    for d in docs:
        walk(d, f"{d['kind']}/{d['metadata']['name']}", "")
    return problems


def file_folder_problems(docs, limit):
    """Returns a sentence for each way the worker of the render is not held to
    limit, the size limit of its file folder: the emptyDir worker-files has it
    as its sizeLimit, and the worker gets it as WORKER_FILE_DIR_SIZE_LIMIT, the
    limit it measures the folder against."""
    worker = next((d for d in docs if d["kind"] == "Deployment" and d["metadata"]["name"] == "worker"), None)
    if worker is None:
        return ["the render has no Deployment worker"]
    spec = worker["spec"]["template"]["spec"]
    problems = []
    folder = next((v for v in spec.get("volumes", []) if v["name"] == "worker-files"), {})
    size = folder.get("emptyDir", {}).get("sizeLimit")
    if str(size) != limit:
        problems.append(f"the worker's file folder has the size limit {size}, not {limit}")
    env = {e["name"]: e.get("value") for e in spec["containers"][0].get("env", [])}
    got = env.get("WORKER_FILE_DIR_SIZE_LIMIT")
    if got != limit:
        problems.append(f"the worker gets WORKER_FILE_DIR_SIZE_LIMIT {got}, not {limit}, the size limit of its file folder")
    return problems


def load(path):
    with open(path) as f:
        return [d for d in yaml.safe_load_all(f) if d]


def main():
    logging.basicConfig(stream=sys.stderr, level=logging.INFO, format="%(message)s")
    if sys.argv[1:2] == ["--labels"] and len(sys.argv) == 3:
        problems = label_problems(load(sys.argv[2]))
        if problems:
            logger.error("FAIL: %s:\n%s", sys.argv[2], "\n".join("- " + p for p in problems))
            sys.exit(1)
        logger.info("every label and selector value of %s is a string", sys.argv[2])
        return
    if sys.argv[1:2] == ["--file-folder"] and len(sys.argv) == 4:
        problems = file_folder_problems(load(sys.argv[3]), sys.argv[2])
        if problems:
            logger.error("FAIL: %s:\n%s", sys.argv[3], "\n".join("- " + p for p in problems))
            sys.exit(1)
        logger.info("the worker of %s measures its file folder against the folder's size limit, %s", sys.argv[3], sys.argv[2])
        return
    p = argparse.ArgumentParser()
    p.add_argument("worker")
    p.add_argument("main")
    a = p.parse_args()
    worker_docs = load(a.worker)
    problems = check(worker_docs, load(a.main))
    if problems:
        logger.error("FAIL: deploy/continuo-worker:\n%s", "\n".join("- " + p for p in problems))
        sys.exit(1)
    logger.info("continuo-worker renders the worker's %d objects, each as continuo renders its own", len(worker_docs))


if __name__ == "__main__":
    main()

"""Checks a render of deploy/continuo-worker, the chart of the worker alone.

  assert-worker-chart.py WORKER_RENDER MAIN_RENDER

WORKER_RENDER is `helm template` of continuo-worker, MAIN_RENDER of continuo,
both with the same worker settings (the worker block, the images, the
warehouse engine, the Job ServiceAccount and the Job network's destinations;
lint-worker-chart.sh renders them). It fails, naming what differs, unless:

- continuo-worker renders the worker's objects alone: the Deployment, Service,
  ServiceAccount, Role and RoleBinding worker, its identity, registration,
  policy, settings and config objects, the Job ServiceAccount, the two
  NetworkPolicies of the Job network and, when the main render has them, the
  admission policy and its binding, and nothing of the control plane;
- each of those objects is the one the chart continuo renders for its own
  worker, but for what the two charts set apart on purpose: the worker's
  connection (EXECUTION_CONTROLLER_ADDR), the ConfigMap the worker reads its
  settings from (whose keys hold the values of the chart continuo's shared
  ConfigMap), the chart's labels, the Job network policy's rule for the chart
  continuo's bundled Postgres, the admission policy's exemption of the chart
  continuo's setup Jobs, and the setting its message names for the Job
  ServiceAccount (execution.jobServiceAccount, worker.jobServiceAccount).
"""

import argparse
import copy
import difflib
import json
import sys

import yaml

SETTINGS_KEYS = (
    "WAREHOUSE_ENGINE",
    "LOG_LEVEL",
    "METRICS_PORT",
    "JOB_TTL_SECONDS",
    "CONTINUO_DBT_IMAGE",
    "JOB_SERVICE_ACCOUNT",
    "CONTINUO_VERSION",
)


def load(path):
    with open(path) as f:
        return [d for d in yaml.safe_load_all(f) if d]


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


def main():
    p = argparse.ArgumentParser()
    p.add_argument("worker")
    p.add_argument("main")
    a = p.parse_args()
    worker = {key(d): d for d in load(a.worker)}
    main_docs = {key(d): d for d in load(a.main)}
    problems = []

    shared = {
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
    for k in list(main_docs):
        if k[0] in ("ValidatingAdmissionPolicy", "ValidatingAdmissionPolicyBinding"):
            shared.add(k)
    own = {("Secret", "continuo-worker-registration"), ("ConfigMap", "continuo-worker-config")}
    want = shared | own
    got = set(worker)
    if got != want:
        problems.append(f"continuo-worker renders {sorted(got - want)} beyond the worker's objects, "
                        f"and lacks {sorted(want - got)}")

    for k in sorted(shared & got):
        if k not in main_docs:
            problems.append(f"the chart continuo renders no {k}")
            continue
        w, m = strip_meta(worker[k]), strip_meta(main_docs[k])
        if k == ("Deployment", "worker"):
            for d in (w, m):
                c = d["spec"]["template"]["spec"]["containers"][0]
                c["env"] = [e for e in c["env"] if e["name"] != "EXECUTION_CONTROLLER_ADDR"]
                c.pop("envFrom", None)
        if k == ("NetworkPolicy", "continuo-job-egress"):
            m["spec"]["egress"] = [r for r in m["spec"]["egress"]
                                   if not any((p.get("podSelector") or {}).get("matchLabels", {}).get("app.kubernetes.io/name") == "postgresql"
                                              for p in r.get("to", []))]
        if k[0] == "ValidatingAdmissionPolicy":
            m["spec"].pop("matchConditions", None)
            for v in m["spec"]["validations"]:
                if "messageExpression" in v:
                    v["messageExpression"] = v["messageExpression"].replace("(execution.jobServiceAccount)", "(worker.jobServiceAccount)")
        if w != m:
            diff = difflib.unified_diff(json.dumps(m, indent=1, sort_keys=True).splitlines(),
                                        json.dumps(w, indent=1, sort_keys=True).splitlines(),
                                        "continuo", "continuo-worker", lineterm="", n=2)
            problems.append(f"{k} differs between the two charts:\n" + "\n".join(diff))

    cm = worker.get(("ConfigMap", "continuo-worker-config"), {}).get("data", {})
    main_cm = next((d for d in main_docs.values() if d["kind"] == "ConfigMap" and d["metadata"]["name"] == "continuo-config"), {})
    for name in SETTINGS_KEYS:
        if cm.get(name) != (main_cm.get("data") or {}).get(name):
            problems.append(f"{name} is {cm.get(name)!r} in continuo-worker's ConfigMap and "
                            f"{(main_cm.get('data') or {}).get(name)!r} in continuo's")
    if set(cm) != set(SETTINGS_KEYS):
        problems.append(f"continuo-worker's ConfigMap holds {sorted(cm)}, not {sorted(SETTINGS_KEYS)}")
    dep = worker.get(("Deployment", "worker"))
    if dep:
        c = dep["spec"]["template"]["spec"]["containers"][0]
        if c.get("envFrom") != [{"configMapRef": {"name": "continuo-worker-config"}}]:
            problems.append(f"the worker reads {c.get('envFrom')}, not continuo-worker-config")

    if problems:
        print("FAIL: deploy/continuo-worker:\n" + "\n".join("- " + p for p in problems))
        sys.exit(1)
    print(f"continuo-worker renders the worker's {len(got)} objects, each as continuo renders its own")


main()

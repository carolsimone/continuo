"""A component that holds no Role reaches no Kubernetes API.

execution-controller holds no Kubernetes access: the worker is the only part
of continuo that talks to Kubernetes. The chart must render the component's
ServiceAccount with automountServiceAccountToken false, its pod must not mount
a token itself, and no Role, ClusterRole, RoleBinding or ClusterRoleBinding
may name it or bind its ServiceAccount.

Usage: assert-component-holds-no-kubernetes-access.py <rendered-manifest.yaml> <component>
"""
import logging
import pathlib
import sys

import yaml

logger = logging.getLogger("assert-component-holds-no-kubernetes-access")


def main() -> int:
    logging.basicConfig(stream=sys.stderr, level=logging.INFO, format="%(message)s")
    if len(sys.argv) != 3:
        logger.error("usage: assert-component-holds-no-kubernetes-access.py <rendered-manifest.yaml> <component>")
        return 2
    rendered, name = sys.argv[1], sys.argv[2]
    docs = [d for d in yaml.safe_load_all(pathlib.Path(rendered).read_text()) if d]
    failures = []

    accounts = [d for d in docs if d.get("kind") == "ServiceAccount" and d["metadata"]["name"] == name]
    if len(accounts) != 1:
        failures.append(f"want one ServiceAccount {name}, found {len(accounts)}")
    elif accounts[0].get("automountServiceAccountToken") is not False:
        failures.append(f"ServiceAccount {name} must set automountServiceAccountToken: false")

    deployments = [d for d in docs if d.get("kind") == "Deployment" and d["metadata"]["name"] == name]
    if len(deployments) != 1:
        failures.append(f"want one Deployment {name}, found {len(deployments)}")
    else:
        pod = deployments[0]["spec"]["template"]["spec"]
        if pod.get("serviceAccountName") != name:
            failures.append(f"Deployment {name} runs as {pod.get('serviceAccountName')!r}, not its own ServiceAccount {name}")
        if pod.get("automountServiceAccountToken") is True:
            failures.append(f"Deployment {name} mounts a Kubernetes token")

    for doc in docs:
        kind = doc.get("kind")
        if kind in ("Role", "ClusterRole") and doc["metadata"]["name"] == name:
            failures.append(f"{kind} {name} is rendered")
        if kind in ("RoleBinding", "ClusterRoleBinding"):
            for subject in doc.get("subjects") or []:
                if subject.get("kind") == "ServiceAccount" and subject.get("name") == name:
                    failures.append(f"{kind} {doc['metadata']['name']} binds the ServiceAccount {name}")

    for failure in failures:
        logger.error("FAIL: %s", failure)
    if failures:
        return 1
    logger.info("%s holds no Kubernetes access in %s", name, rendered)
    return 0


if __name__ == "__main__":
    sys.exit(main())

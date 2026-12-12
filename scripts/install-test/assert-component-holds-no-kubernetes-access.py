"""A component that holds no Role reaches no Kubernetes API.

execution-controller holds no Kubernetes access: the worker is the only part
of continuo that talks to Kubernetes. The chart must render the component's
ServiceAccount with automountServiceAccountToken false, its pod must not mount
a token itself, neither by automount nor in a projected volume, and no Role, ClusterRole, RoleBinding or ClusterRoleBinding
may name it or bind its ServiceAccount.

Usage: assert-component-holds-no-kubernetes-access.py <rendered-manifest.yaml> <component>
"""
import logging
import pathlib
import sys

import yaml

logger = logging.getLogger("assert-component-holds-no-kubernetes-access")


def name_of(doc):
    """The name a manifest document carries, empty when it names none."""
    return (doc.get("metadata") or {}).get("name", "")


def problems(docs, name):
    """Every way the rendered documents give the component name Kubernetes access."""
    found = []
    accounts = [d for d in docs if d.get("kind") == "ServiceAccount" and name_of(d) == name]
    if len(accounts) != 1:
        found.append(f"want one ServiceAccount {name}, found {len(accounts)}")
    elif accounts[0].get("automountServiceAccountToken") is not False:
        found.append(f"ServiceAccount {name} must set automountServiceAccountToken: false")

    deployments = [d for d in docs if d.get("kind") == "Deployment" and name_of(d) == name]
    if len(deployments) != 1:
        found.append(f"want one Deployment {name}, found {len(deployments)}")
    else:
        pod = ((deployments[0].get("spec") or {}).get("template") or {}).get("spec") or {}
        if pod.get("serviceAccountName") != name:
            found.append(f"Deployment {name} runs as {pod.get('serviceAccountName')!r}, not its own ServiceAccount {name}")
        if pod.get("automountServiceAccountToken") is True:
            found.append(f"Deployment {name} mounts a Kubernetes token")
        for volume in pod.get("volumes") or []:
            sources = (volume.get("projected") or {}).get("sources") or []
            if any("serviceAccountToken" in source for source in sources):
                found.append(f"Deployment {name} mounts a Kubernetes token in its projected volume {volume.get('name')}")

    for doc in docs:
        kind = doc.get("kind")
        if kind in ("Role", "ClusterRole") and name_of(doc) == name:
            found.append(f"{kind} {name} is rendered")
        if kind in ("RoleBinding", "ClusterRoleBinding"):
            for subject in doc.get("subjects") or []:
                if subject.get("kind") == "ServiceAccount" and subject.get("name") == name:
                    found.append(f"{kind} {name_of(doc)} binds the ServiceAccount {name}")
    return found


def main() -> int:
    logging.basicConfig(stream=sys.stderr, level=logging.INFO, format="%(message)s")
    if len(sys.argv) != 3:
        logger.error("usage: assert-component-holds-no-kubernetes-access.py <rendered-manifest.yaml> <component>")
        return 2
    rendered, name = sys.argv[1], sys.argv[2]
    docs = [d for d in yaml.safe_load_all(pathlib.Path(rendered).read_text()) if d]
    found = problems(docs, name)
    for problem in found:
        logger.error("FAIL: %s", problem)
    if found:
        return 1
    logger.info("%s holds no Kubernetes access in %s", name, rendered)
    return 0


if __name__ == "__main__":
    sys.exit(main())

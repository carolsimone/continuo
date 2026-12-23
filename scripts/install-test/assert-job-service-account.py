"""The Job ServiceAccount holds no Kubernetes permission and mounts no token for
the Kubernetes API.

Every Job pod runs under one ServiceAccount, which the worker names in each
Job it creates: the one the shared ConfigMap names in JOB_SERVICE_ACCOUNT.
The chart must render that ServiceAccount with automountServiceAccountToken
false, and no RoleBinding or ClusterRoleBinding may name it, so a Job pod
running a team's code has no token for the Kubernetes API and no permission to
use one with.

Usage: assert-job-service-account.py <rendered-manifest.yaml> <name> [<pull secret>...]
The pull secrets, when given, are the imagePullSecrets the ServiceAccount must
carry, in order; with none given it must carry none.
"""
import logging
import pathlib
import sys

import yaml

logger = logging.getLogger("assert-job-service-account")


def main() -> int:
    logging.basicConfig(stream=sys.stderr, level=logging.INFO, format="%(message)s")
    if len(sys.argv) < 3:
        logger.error("usage: assert-job-service-account.py <rendered-manifest.yaml> <name> [<pull secret>...]")
        return 2
    rendered, name, want_pulls = sys.argv[1], sys.argv[2], sys.argv[3:]
    docs = [d for d in yaml.safe_load_all(pathlib.Path(rendered).read_text()) if d]
    failures = []

    accounts = [d for d in docs if d.get("kind") == "ServiceAccount" and d["metadata"]["name"] == name]
    if len(accounts) != 1:
        failures.append(f"want one ServiceAccount {name}, found {len(accounts)}")
    else:
        account = accounts[0]
        if account.get("automountServiceAccountToken") is not False:
            failures.append(f"ServiceAccount {name} must set automountServiceAccountToken: false")
        # The names are compared, never logged: code scanning reads anything
        # taken from imagePullSecrets as a secret.
        got_pulls = [ref["name"] for ref in account.get("imagePullSecrets") or []]
        if got_pulls != want_pulls:
            failures.append(f"ServiceAccount {name} carries {len(got_pulls)} imagePullSecrets, not the {len(want_pulls)} "
                            f"given in order (see its render in {rendered})")

    for binding in (d for d in docs if d.get("kind") in ("RoleBinding", "ClusterRoleBinding")):
        for subject in binding.get("subjects") or []:
            if subject.get("kind") == "ServiceAccount" and subject.get("name") == name:
                failures.append(f"{binding['kind']} {binding['metadata']['name']} binds the Job ServiceAccount {name}")

    named = [
        d["data"].get("JOB_SERVICE_ACCOUNT")
        for d in docs
        if d.get("kind") == "ConfigMap" and "JOB_SERVICE_ACCOUNT" in (d.get("data") or {})
    ]
    if named != [name]:
        failures.append(f"want one ConfigMap naming JOB_SERVICE_ACCOUNT={name}, found {named}")

    for failure in failures:
        logger.error("FAIL: %s", failure)
    if failures:
        return 1
    logger.info("ok: Job ServiceAccount %s holds no permission and mounts no token for the Kubernetes API", name)
    return 0


if __name__ == "__main__":
    sys.exit(main())

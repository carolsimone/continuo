"""Optional Helm/Kubernetes E2E for the component templates in an isolated namespace.

Requires helm, kubectl, a current test cluster, and the image built from
fixtures/component-controls: a Go TCP echo on 50060 on alpine without Python, as
the shipped Go component images are, so the chart's probes must work without it.
Pass its image reference as the only argument. No full continuo dependency
stack is started.
"""
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import uuid

ROOT = Path(__file__).resolve().parents[2]
NAMESPACE = "chart-controls-" + uuid.uuid4().hex[:8]


def run(*args):
    result = subprocess.run(args, check=True, text=True, capture_output=True)
    return result.stdout


def main():
    if len(sys.argv) != 2:
        raise SystemExit("usage: test-component-controls-live.py <tcp-echo-image>")
    with tempfile.TemporaryDirectory(prefix="component-controls-") as directory:
        chart = Path(directory)
        source = ROOT / "deploy/continuo"
        for name in ["Chart.yaml", "values.yaml", "values.schema.json"]:
            shutil.copy(source / name, chart / name)
        shutil.copytree(source / "files", chart / "files")
        # The library chart continuo-lib, which Chart.yaml names and whose
        # helpers the component templates include.
        shutil.copytree(source / "charts", chart / "charts")
        (chart / "templates").mkdir()
        # Keep the production component templates and their shared ConfigMap.
        # Datastore provisioning and controllers are outside this regression.
        for name in ["_helpers.tpl", "deployment.yaml", "service.yaml", "rbac.yaml", "configmap.yaml"]:
            shutil.copy(source / "templates" / name, chart / "templates" / name)
        run("kubectl", "create", "namespace", NAMESPACE)
        try:
            component = {"name": "control-worker", "enabled": True, "replicas": 0,
                       "image": sys.argv[1], "grpcPort": 50060,
                       "rbac": {"enabled": True, "rules": []}}

            def upgrade():
                run("helm", "upgrade", "--install", "component-controls", str(chart),
                    "--namespace", NAMESPACE, "--set-json", "components=" + json.dumps([component]))

            upgrade()
            deployment = json.loads(run("kubectl", "get", "deployment/control-worker",
                                        "-n", NAMESPACE, "-o", "json"))
            assert deployment["spec"]["replicas"] == 0
            pods = json.loads(run("kubectl", "get", "pods", "-n", NAMESPACE, "-o", "json"))
            assert not pods["items"]
            print("replicas=0: Kubernetes stores zero replicas and creates no Pods", flush=True)

            component["replicas"] = 1
            upgrade()
            run("kubectl", "rollout", "status", "deployment/control-worker", "-n", NAMESPACE, "--timeout=90s")
            endpoint = json.loads(run("kubectl", "get", "service/control-worker",
                                     "-n", NAMESPACE, "-o", "json"))
            assert [(p["name"], p["port"]) for p in endpoint["spec"]["ports"]] == [("grpc", 50060)]
            python = subprocess.run(["kubectl", "exec", "deployment/control-worker", "-n", NAMESPACE,
                                     "--", "sh", "-c", "command -v python3 || command -v python"],
                                    text=True, capture_output=True)
            assert python.returncode != 0, ("fixture image carries Python", python.stdout)
            run("kubectl", "exec", "deployment/control-worker", "-n", NAMESPACE, "--",
                "/echo", "-dial", "control-worker:50060")
            print("grpcPort only: Service routes TCP traffic to the ready workload", flush=True)

            component["enabled"] = False
            upgrade()
            for kind in ["deployment", "service", "serviceaccount", "role", "rolebinding"]:
                result = run("kubectl", "get", kind, "control-worker", "-n", NAMESPACE,
                             "--ignore-not-found", "-o", "name")
                assert not result.strip(), (kind, result)
            print("enabled=false: Helm upgrade removes Deployment, Service and RBAC", flush=True)
        finally:
            run("kubectl", "delete", "namespace", NAMESPACE, "--wait=false")


if __name__ == "__main__":
    main()

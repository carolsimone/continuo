"""Exercise assert-worker-chart.py's check of a continuo-worker render held to
the chart continuo's render of its own worker, on hand-made renders: one that
holds, and one for each way it can fail, each failure naming what differs."""
import copy
import importlib.util
import pathlib
import unittest

HERE = pathlib.Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location("assert_worker_chart", HERE / "assert-worker-chart.py")
checker = importlib.util.module_from_spec(spec)
spec.loader.exec_module(checker)

SETTINGS = {name: f"value-of-{name}" for name in checker.SETTINGS_KEYS}


def obj(kind, name, **body):
    return {"kind": kind, "metadata": {"name": name, "labels": {"helm.sh/chart": "x"}}, **body}


def deployment(env_from, addr):
    return obj("Deployment", "worker", spec={"template": {"metadata": {"annotations": {"checksum/config": "x"}}, "spec": {"containers": [{
        "name": "worker", "envFrom": [{"configMapRef": {"name": env_from}}],
        "env": [{"name": "EXECUTION_CONTROLLER_ADDR", "value": addr}, {"name": "WORKER_ID", "value": "worker"}]}]}}})


def egress(*rules):
    return obj("NetworkPolicy", "continuo-job-egress", spec={"egress": list(rules)})


DNS = {"to": [{"namespaceSelector": {}}]}
POSTGRES = {"to": [{"podSelector": {"matchLabels": {"app.kubernetes.io/name": "postgresql"}}}]}


def scrape(components):
    return obj("NetworkPolicy", "continuo-allow-metrics-scrape", spec={"podSelector": {
        "matchExpressions": [{"key": "app.kubernetes.io/name", "operator": "In", "values": components}]}})


def renders():
    """A continuo-worker render and a continuo render that hold to each other."""
    common = [obj(k, n) for k, n in checker.SHARED
              if (k, n) not in {("Deployment", "worker"), ("NetworkPolicy", "continuo-job-egress")}]
    worker = common + [deployment("continuo-worker-config", "workers.example.com:443"), egress(DNS), scrape(["worker"]),
                       obj("Secret", "continuo-worker-registration"), obj("ConfigMap", "continuo-worker-config", data=dict(SETTINGS))]
    main = copy.deepcopy(common) + [deployment("continuo-config", "execution-controller:50057"), egress(DNS, POSTGRES),
                                    scrape(["run-controller", "worker"]), obj("ConfigMap", "continuo-config", data=dict(SETTINGS, OTHER="x")),
                                    obj("Deployment", "run-controller")]
    return worker, main


def find(docs, kind, name):
    return next(d for d in docs if d["kind"] == kind and d["metadata"]["name"] == name)


class CheckTest(unittest.TestCase):
    def test_renders_of_the_same_worker_hold(self):
        worker, main = renders()
        self.assertEqual(checker.check(worker, main), [])

    def test_an_object_of_the_control_plane_fails_naming_it(self):
        worker, main = renders()
        worker.append(obj("Deployment", "run-controller"))
        problems = checker.check(worker, main)
        self.assertTrue(any("beyond the worker's objects" in p and "run-controller" in p for p in problems), problems)

    def test_a_missing_object_fails_naming_it(self):
        worker, main = renders()
        worker = [d for d in worker if d["metadata"]["name"] != "continuo-worker-settings"]
        problems = checker.check(worker, main)
        self.assertTrue(any("lacks" in p and "continuo-worker-settings" in p for p in problems), problems)

    def test_a_role_that_differs_fails_with_its_difference(self):
        worker, main = renders()
        find(worker, "Role", "worker")["rules"] = [{"verbs": ["get", "list"]}]
        problems = checker.check(worker, main)
        self.assertTrue(any("('Role', 'worker') differs" in p and '"list"' in p for p in problems), problems)

    def test_an_admission_policy_the_main_render_has_is_required(self):
        worker, main = renders()
        main.append(obj("ValidatingAdmissionPolicy", "continuo-worker-jobs.acme", spec={"validations": []}))
        problems = checker.check(worker, main)
        self.assertTrue(any("lacks" in p and "ValidatingAdmissionPolicy" in p for p in problems), problems)

    def test_a_scrape_policy_for_other_components_fails(self):
        worker, main = renders()
        find(worker, "NetworkPolicy", "continuo-allow-metrics-scrape")["spec"]["podSelector"]["matchExpressions"][0]["values"] = ["worker", "ui"]
        problems = checker.check(worker, main)
        self.assertTrue(any("not to the worker alone" in p for p in problems), problems)

    def test_a_setting_that_differs_from_the_shared_configmap_fails_naming_it(self):
        worker, main = renders()
        find(worker, "ConfigMap", "continuo-worker-config")["data"]["LOG_LEVEL"] = "DEBUG"
        problems = checker.check(worker, main)
        self.assertTrue(any(p.startswith("LOG_LEVEL is 'DEBUG'") for p in problems), problems)

    def test_a_worker_that_reads_another_configmap_fails(self):
        worker, main = renders()
        find(worker, "Deployment", "worker")["spec"]["template"]["spec"]["containers"][0]["envFrom"] = [{"configMapRef": {"name": "x"}}]
        problems = checker.check(worker, main)
        self.assertTrue(any("not continuo-worker-config" in p for p in problems), problems)


class LabelsTest(unittest.TestCase):
    def test_string_labels_hold(self):
        worker, _ = renders()
        self.assertEqual(checker.label_problems(worker), [])

    def test_a_number_or_a_boolean_fails_naming_the_label(self):
        doc = obj("NetworkPolicy", "123-job-egress", spec={"podSelector": {"matchLabels": {"app.kubernetes.io/instance": 123}}})
        doc["metadata"]["labels"]["app.kubernetes.io/part-of"] = True
        problems = checker.label_problems([doc])
        self.assertIn("NetworkPolicy/123-job-egress spec.podSelector.matchLabels.app.kubernetes.io/instance is 123, not a string", problems)
        self.assertIn("NetworkPolicy/123-job-egress metadata.labels.app.kubernetes.io/part-of is True, not a string", problems)



def worker_with_folder(env_limit, size_limit):
    """A render whose worker gets env_limit as WORKER_FILE_DIR_SIZE_LIMIT and
    whose file folder's emptyDir has size_limit."""
    env = [{"name": "WORKER_FILE_DIR", "value": "/worker-files"}]
    if env_limit is not None:
        env.append({"name": "WORKER_FILE_DIR_SIZE_LIMIT", "value": env_limit})
    return [obj("Deployment", "worker", spec={"template": {"spec": {
        "containers": [{"name": "worker", "env": env}],
        "volumes": [{"name": "tmp", "emptyDir": {"sizeLimit": "64Mi"}}, {"name": "worker-files", "emptyDir": {"sizeLimit": size_limit}}]}}})]


class FileFolderTest(unittest.TestCase):
    def test_the_limit_the_worker_gets_and_the_folders_size_limit_hold(self):
        self.assertEqual(checker.file_folder_problems(worker_with_folder("9Gi", "9Gi"), "9Gi"), [])

    def test_a_limit_other_than_the_folders_fails_naming_both(self):
        problems = checker.file_folder_problems(worker_with_folder("6Gi", "9Gi"), "9Gi")
        self.assertIn("the worker gets WORKER_FILE_DIR_SIZE_LIMIT 6Gi, not 9Gi, the size limit of its file folder", problems)

    def test_a_folder_of_another_size_fails_naming_it(self):
        problems = checker.file_folder_problems(worker_with_folder("6Gi", "6Gi"), "9Gi")
        self.assertIn("the worker's file folder has the size limit 6Gi, not 9Gi", problems)

    def test_a_worker_without_the_limit_fails(self):
        problems = checker.file_folder_problems(worker_with_folder(None, "9Gi"), "9Gi")
        self.assertIn("the worker gets WORKER_FILE_DIR_SIZE_LIMIT None, not 9Gi, the size limit of its file folder", problems)

    def test_a_worker_without_its_file_folder_fails(self):
        docs = worker_with_folder("9Gi", "9Gi")
        docs[0]["spec"]["template"]["spec"]["volumes"] = [{"name": "tmp", "emptyDir": {"sizeLimit": "64Mi"}}]
        problems = checker.file_folder_problems(docs, "9Gi")
        self.assertIn("the worker's file folder has the size limit None, not 9Gi", problems)

    def test_a_render_without_the_worker_fails_naming_it(self):
        self.assertEqual(checker.file_folder_problems([obj("Deployment", "run-controller")], "9Gi"), ["the render has no Deployment worker"])


def worker_with_ports(files=8099, telemetry=8101, metrics=9464, **changes):
    """A render of the worker's Deployment and Service with these ports, less
    or other than changes says: env, container and service each map a name to
    another value, None leaving it out."""
    def changed(what, values):
        return {k: v for k, v in {**values, **changes.get(what, {})}.items() if v is not None}
    env = changed("env", {"WORKER_FILE_PORT": str(files), "WORKER_FILE_URL": f"http://worker.acme.svc:{files}",
                          "WORKER_TELEMETRY_PORT": str(telemetry), "WORKER_TELEMETRY_URL": f"http://worker.acme.svc:{telemetry}"})
    container = changed("container", {"http": 8097, "metrics": metrics, "files": files, "telemetry": telemetry})
    service = changed("service", {"files": files, "telemetry": telemetry})
    svc = obj("Service", "worker", spec={"ports": [{"name": n, "port": p, "targetPort": p} for n, p in service.items()]})
    svc["metadata"]["namespace"] = "acme"
    return [svc, obj("Deployment", "worker", spec={"template": {"spec": {"containers": [{
        "name": "worker", "env": [{"name": k, "value": v} for k, v in env.items()],
        "ports": [{"name": n, "containerPort": p} for n, p in container.items()]}]}}})]


class JobPortsTest(unittest.TestCase):
    def test_a_worker_whose_two_ports_its_jobs_reach_holds(self):
        self.assertEqual(checker.job_port_problems(worker_with_ports()), [])

    def test_a_service_without_the_telemetry_port_fails(self):
        problems = checker.job_port_problems(worker_with_ports(service={"telemetry": None}))
        self.assertEqual(problems, ["the Service worker sends its port telemetry as (port, target) None, not to the telemetry port 8101"])

    def test_a_container_port_other_than_the_one_the_worker_listens_on_fails(self):
        problems = checker.job_port_problems(worker_with_ports(env={"WORKER_TELEMETRY_PORT": "8102", "WORKER_TELEMETRY_URL": "http://worker.acme.svc:8102"}))
        self.assertEqual(problems, ["the worker gets WORKER_TELEMETRY_PORT 8102 for its telemetry port, and its container port telemetry is 8101"])

    def test_a_url_with_another_port_fails(self):
        problems = checker.job_port_problems(worker_with_ports(env={"WORKER_TELEMETRY_URL": "http://worker.acme.svc:8099"}))
        self.assertEqual(problems, ["the worker gets WORKER_TELEMETRY_URL http://worker.acme.svc:8099 for its telemetry port, not http://worker.acme.svc:8101"])

    def test_a_telemetry_port_on_the_metrics_port_fails(self):
        self.assertEqual(checker.job_port_problems(worker_with_ports(metrics=8101)), ["the worker's ports metrics and telemetry are both 8101"])

    def test_a_render_without_the_worker_fails(self):
        self.assertEqual(checker.job_port_problems([obj("Deployment", "run-controller")]), ["the render has no Deployment worker or no Service worker"])


def worker_with_export(endpoint="http://collector:4318", secret="otel-headers", **changes):
    """A render whose worker exports node telemetry to endpoint with the headers of
    secret, other than changes says: env, mount and volume each map a key to
    another value, None leaving it out; may_read lists the Secrets its Role names."""
    def changed(what, values):
        return {k: v for k, v in {**values, **changes.get(what, {})}.items() if v is not None}
    env = changed("env", {"WORKER_NODE_TELEMETRY_EXPORT_ENDPOINT": endpoint, "WORKER_NODE_TELEMETRY_EXPORT_HEADERS_DIR": "/headers"})
    mount = changed("mount", {"name": "h", "mountPath": "/headers", "readOnly": True})
    return [obj("Role", "worker", rules=[{"apiGroups": [""], "resources": ["secrets"], "resourceNames": changes.get("may_read", ["identity"]), "verbs": ["get"]}]),
            obj("Deployment", "worker", spec={"template": {"spec": {
                "containers": [{"name": "worker", "env": [{"name": k, "value": v} for k, v in env.items()], "volumeMounts": [mount]}],
                "volumes": [{"name": "h", "secret": changed("volume", {"secretName": secret})}]}}})]


class ExportTest(unittest.TestCase):
    def problems(self, docs, endpoint="http://collector:4318", secret="otel-headers"):
        return checker.export_problems(docs, endpoint, secret)

    def test_an_address_and_the_mounted_secret_hold(self):
        self.assertEqual(self.problems(worker_with_export()), [])

    def test_another_address_fails(self):
        self.assertEqual(self.problems(worker_with_export(endpoint="http://other:4318")),
                         ["the worker gets WORKER_NODE_TELEMETRY_EXPORT_ENDPOINT http://other:4318, not http://collector:4318"])

    def test_a_folder_nothing_is_mounted_at_fails(self):
        self.assertEqual(self.problems(worker_with_export(mount={"mountPath": "/elsewhere"})),
                         ["the worker reads the headers in /headers, where no volume is mounted"])

    def test_a_folder_the_worker_can_write_fails(self):
        self.assertEqual(self.problems(worker_with_export(mount={"readOnly": None})), ["the folder of the headers is not mounted read-only"])

    def test_another_secret_or_one_that_may_be_missing_fails(self):
        want = "the folder of the headers holds the Secret {}, not otel-headers, which the pod needs to start"
        self.assertEqual(self.problems(worker_with_export(secret="mine")), [want.format("{'secretName': 'mine'}")])
        self.assertEqual(self.problems(worker_with_export(volume={"optional": True})), [want.format("{'secretName': 'otel-headers', 'optional': True}")])

    def test_a_role_that_names_the_secret_fails(self):
        self.assertEqual(self.problems(worker_with_export(may_read=["identity", "otel-headers"])),
                         ["the Role worker names the Secret otel-headers, which the kubelet mounts: the worker needs no permission to read it"])

    def test_an_export_that_is_off_has_neither_setting(self):
        off = worker_with_export(env={"WORKER_NODE_TELEMETRY_EXPORT_ENDPOINT": None, "WORKER_NODE_TELEMETRY_EXPORT_HEADERS_DIR": None})
        self.assertEqual(self.problems(off, "", ""), [])
        self.assertEqual(self.problems(worker_with_export(), "", ""),
                         ["the worker gets WORKER_NODE_TELEMETRY_EXPORT_ENDPOINT http://collector:4318, not None",
                          "the worker gets WORKER_NODE_TELEMETRY_EXPORT_HEADERS_DIR /headers, and there is no Secret with headers"])

    def test_a_render_without_the_worker_fails(self):
        self.assertEqual(self.problems([obj("Deployment", "run-controller")]), ["the render has no Deployment worker or no Role worker"])


if __name__ == "__main__":
    unittest.main()

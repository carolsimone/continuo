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


if __name__ == "__main__":
    unittest.main()

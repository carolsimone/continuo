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


if __name__ == "__main__":
    unittest.main()

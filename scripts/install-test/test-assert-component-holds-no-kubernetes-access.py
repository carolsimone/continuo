"""Exercise assert-component-holds-no-kubernetes-access.py's refusals."""
import importlib.util
import pathlib
import unittest

HERE = pathlib.Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location("holds_no_access", HERE / "assert-component-holds-no-kubernetes-access.py")
holds_no_access = importlib.util.module_from_spec(spec)
spec.loader.exec_module(holds_no_access)


def account(automount=False):
    return {"kind": "ServiceAccount", "metadata": {"name": "execution-controller"}, "automountServiceAccountToken": automount}


def deployment(account_name="execution-controller", automount=None):
    pod = {"serviceAccountName": account_name}
    if automount is not None:
        pod["automountServiceAccountToken"] = automount
    return {"kind": "Deployment", "metadata": {"name": "execution-controller"}, "spec": {"template": {"spec": pod}}}


class HoldsNoKubernetesAccessTest(unittest.TestCase):
    def test_a_component_with_no_token_and_no_role_passes(self):
        self.assertEqual(holds_no_access.problems([account(), deployment()], "execution-controller"), [])

    def test_a_mounted_token_fails_naming_it(self):
        self.assertEqual(holds_no_access.problems([account(automount=None), deployment(automount=True)], "execution-controller"), [
            "ServiceAccount execution-controller must set automountServiceAccountToken: false",
            "Deployment execution-controller mounts a Kubernetes token",
        ])

    def test_a_role_and_its_binding_fail_naming_them(self):
        role = {"kind": "Role", "metadata": {"name": "execution-controller"}}
        binding = {"kind": "RoleBinding", "metadata": {"name": "jobs"},
                   "subjects": [{"kind": "ServiceAccount", "name": "execution-controller"}]}
        self.assertEqual(holds_no_access.problems([account(), deployment(), role, binding], "execution-controller"), [
            "Role execution-controller is rendered",
            "RoleBinding jobs binds the ServiceAccount execution-controller",
        ])

    def test_a_pod_under_another_account_and_a_missing_account_fail(self):
        self.assertEqual(holds_no_access.problems([deployment(account_name="default")], "execution-controller"), [
            "want one ServiceAccount execution-controller, found 0",
            "Deployment execution-controller runs as 'default', not its own ServiceAccount execution-controller",
        ])

    def test_a_projected_token_fails_naming_its_volume(self):
        d = deployment(automount=False)
        d["spec"]["template"]["spec"]["volumes"] = [
            {"name": "config", "configMap": {"name": "continuo-config"}},
            {"name": "kube-api", "projected": {"sources": [{"configMap": {"name": "ca"}},
                                                           {"serviceAccountToken": {"path": "token"}}]}},
        ]
        self.assertEqual(holds_no_access.problems([account(), d], "execution-controller"), [
            "Deployment execution-controller mounts a Kubernetes token in its projected volume kube-api",
        ])

    def test_a_missing_deployment_fails_naming_it(self):
        self.assertEqual(holds_no_access.problems([account()], "execution-controller"), [
            "want one Deployment execution-controller, found 0",
        ])

    def test_a_document_with_no_metadata_is_read_without_failing(self):
        self.assertEqual(holds_no_access.problems([{"kind": "List"}, account(), deployment()], "execution-controller"), [])


if __name__ == "__main__":
    unittest.main()

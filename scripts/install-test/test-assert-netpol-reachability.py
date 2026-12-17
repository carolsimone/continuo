"""Exercise assert-netpol-reachability.py's model of what a Job pod may reach:
the Job network policy the chart installs for the pods of the worker's Jobs
and check Jobs (networkPolicy.jobs)."""
import importlib.util
import pathlib
import unittest

HERE = pathlib.Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location("assert_netpol_reachability", HERE / "assert-netpol-reachability.py")
checker = importlib.util.module_from_spec(spec)
spec.loader.exec_module(checker)

INSTANCE, NAME = "app.kubernetes.io/instance", "app.kubernetes.io/name"


def workload(name, env=None):
    container = {"name": name}
    if env is not None:
        container["env"] = [{"name": k, "value": v} for k, v in env.items()]
    return {"kind": "Deployment", "metadata": {"name": name},
            "spec": {"template": {"metadata": {"labels": {INSTANCE: "continuo", NAME: name}}, "spec": {"containers": [container]}}}}


def policy(name, selector_key, egress):
    return {"kind": "NetworkPolicy", "metadata": {"name": name, "namespace": "continuo"},
            "spec": {"podSelector": {"matchExpressions": [{"key": selector_key, "operator": "Exists"}]},
                     "policyTypes": ["Egress"], "egress": egress}}


DNS = {"to": [{"namespaceSelector": {}}, {"ipBlock": {"cidr": "169.254.0.0/16"}}],
       "ports": [{"protocol": "UDP", "port": 53}, {"protocol": "TCP", "port": 53}]}
FILES = {"to": [{"podSelector": {"matchLabels": {INSTANCE: "continuo", NAME: "worker"}}}], "ports": [{"protocol": "TCP", "port": 8099}]}
POSTGRES = {"to": [{"podSelector": {"matchLabels": {INSTANCE: "continuo", NAME: "postgresql"}}}],
            "ports": [{"protocol": "TCP", "port": 5432}]}


def https(*cut):
    block = {"cidr": "0.0.0.0/0", "except": ["0.0.0.0/8", "127.0.0.0/8", "169.254.0.0/16", "100.100.100.200/32",
                                             "168.63.129.16/32", *cut]}
    return {"to": [{"ipBlock": block}], "ports": [{"protocol": "TCP", "port": 443}]}


def render(job_egress, check_egress=None, network_policy="on"):
    """A render of a worker, the bundled Postgres and Redis, and the Job
    network policy's two documents, as the chart writes them."""
    docs = [
        workload("worker", {"WORKER_JOB_NETWORK_POLICY": network_policy, "WORKER_FILE_PORT": "8099", "HTTP_PORT": "8097"}),
        workload("postgresql"), workload("redis"), workload("ui"),
        {"kind": "ConfigMap", "metadata": {"name": "continuo-config"}, "data": {"METRICS_PORT": "9464"}},
    ]
    if job_egress is not None:
        docs.append(policy("continuo-job-egress", "continuo.dev/worker", job_egress))
        docs.append(policy("continuo-check-job-egress", "continuo.dev/worker-check",
                           job_egress if check_egress is None else check_egress))
    return docs


def failures(docs, values=None):
    facts = checker.Facts(docs, "continuo", [], values or {})
    return checker.job_failures(facts, checker.probe_pods(facts), [checker.Address(a) for a in checker.probe_addresses(facts)])


WIDE = {"networkPolicy": {"jobs": {"destinations": [{"cidr": "0.0.0.0/0", "ports": [443]}],
                                   "apiServerAddresses": ["172.18.0.2/32"]}}}


class JobPodsTest(unittest.TestCase):
    def test_the_policy_the_chart_writes_passes(self):
        self.assertEqual(failures(render([DNS, FILES, POSTGRES])), [])

    def test_a_wide_range_with_the_api_server_cut_out_passes(self):
        self.assertEqual(failures(render([DNS, FILES, POSTGRES, https("172.18.0.2/32")]), WIDE), [])

    def test_a_wide_range_that_keeps_the_api_servers_address_fails(self):
        got = failures(render([DNS, FILES, POSTGRES, https()]), WIDE)
        self.assertTrue(any("-> 172.18.0.2:443 is allowed, want refused" in f for f in got), got)

    def test_a_job_pod_that_reaches_the_workers_status_port_fails(self):
        status = {"to": [{"podSelector": {"matchLabels": {INSTANCE: "continuo", NAME: "worker"}}}]}
        got = failures(render([DNS, FILES, POSTGRES, status]))
        self.assertTrue(any("-> worker:8097 is allowed, want refused" in f for f in got), got)

    def test_a_check_job_under_other_rules_than_every_job_fails(self):
        got = failures(render([DNS, FILES, POSTGRES], check_egress=[DNS, FILES]))
        self.assertTrue(any("runs under other egress rules" in f for f in got), got)

    def test_a_policy_on_while_the_worker_is_told_off_fails(self):
        got = failures(render([DNS, FILES, POSTGRES], network_policy="off"))
        self.assertTrue(any("WORKER_JOB_NETWORK_POLICY is off" in f for f in got), got)

    def test_no_policy_while_the_worker_is_told_on_fails(self):
        got = failures(render(None))
        self.assertTrue(any("no egress policy selects" in f and "WORKER_JOB_NETWORK_POLICY is on" in f for f in got), got)

    def test_no_policy_while_the_worker_is_told_off_passes(self):
        self.assertEqual(failures(render(None, network_policy="off")), [])

    def test_a_destination_the_policy_leaves_out_fails(self):
        values = {"networkPolicy": {"jobs": {"destinations": [{"podLabels": {"app": "warehouse"}, "ports": [5432]}]}}}
        got = failures(render([DNS, FILES, POSTGRES]), values)
        self.assertTrue(any("is refused, want allowed" in f and "app=warehouse" in f for f in got), got)


# The IPv6 ranges the chart cuts out of a wide IPv6 destination: those no Job
# pod may reach that the API server takes in an except list (it refuses an
# IPv4-mapped range, which a connection never leaves a pod as).
IPV6_CUT = ["::/128", "::1/128", "fe80::/10", "fd00:ec2::/32", "fd20:ce::254/128", "64:ff9b::/104",
            "64:ff9b::7f00:0/104", "64:ff9b::a9fe:0/112", "64:ff9b::6464:64c8/128", "64:ff9b::a83f:8110/128"]
WIDE_BOTH = {"networkPolicy": {"jobs": {"destinations": [{"cidr": "0.0.0.0/0", "ports": [443]},
                                                         {"cidr": "::/0", "ports": [443]}]}}}


def https6(cut):
    return {"to": [{"ipBlock": {"cidr": "::/0", "except": cut}}], "ports": [{"protocol": "TCP", "port": 443}]}


class WideIPv6Test(unittest.TestCase):
    def test_a_wide_ipv6_range_cut_as_the_chart_cuts_it_passes(self):
        self.assertEqual(failures(render([DNS, FILES, POSTGRES, https(), https6(IPV6_CUT)]), WIDE_BOTH), [])

    def test_an_ipv4_mapped_address_is_judged_as_the_ipv4_address_it_stands_for(self):
        # ::ffff:169.254.169.254 leaves the pod as IPv4 to 169.254.169.254,
        # which the IPv4 range's cut refuses, whatever the IPv6 range admits.
        got = failures(render([DNS, FILES, POSTGRES, https(), https6(IPV6_CUT)]), WIDE_BOTH)
        self.assertFalse(any("::ffff:" in f for f in got), got)

    def test_a_wide_ipv6_range_that_keeps_a_nat64_form_fails(self):
        cut = [c for c in IPV6_CUT if c != "64:ff9b::7f00:0/104"]
        got = failures(render([DNS, FILES, POSTGRES, https(), https6(cut)]), WIDE_BOTH)
        self.assertTrue(any("-> 64:ff9b::7f00:1:443 is allowed, want refused" in f for f in got), got)


class IPBlockTest(unittest.TestCase):
    """The checks the API server makes of each ipBlock, which a render must
    pass before any cluster sees it."""

    def ipblock(self, cidr, *excepts):
        rule = {"to": [{"ipBlock": {"cidr": cidr, "except": list(excepts)}}], "ports": [{"protocol": "TCP", "port": 443}]}
        return checker.ipblock_failures(render([DNS, FILES, POSTGRES, rule]))

    def test_the_blocks_the_chart_writes_pass(self):
        docs = render([DNS, FILES, POSTGRES, https("172.18.0.2/32"), https6(IPV6_CUT)])
        self.assertEqual(checker.ipblock_failures(docs), [])

    def test_an_ipv4_mapped_except_fails(self):
        got = self.ipblock("::/0", "::1/128", "::ffff:0:0/96")
        self.assertTrue(any('"::ffff:0:0/96"' in f and "IPv4-mapped" in f for f in got), got)

    def test_an_ipv4_mapped_cidr_fails(self):
        got = self.ipblock("::ffff:10.0.0.0/104")
        self.assertTrue(any("IPv4-mapped" in f for f in got), got)

    def test_an_except_outside_its_cidr_fails(self):
        got = self.ipblock("10.0.0.0/8", "192.168.0.0/16")
        self.assertTrue(any('"192.168.0.0/16"' in f and "strict subset" in f for f in got), got)

    def test_an_except_as_wide_as_its_cidr_fails(self):
        got = self.ipblock("10.0.0.0/8", "10.0.0.0/8")
        self.assertTrue(any("strict subset" in f for f in got), got)

    def test_an_except_of_the_other_family_fails(self):
        got = self.ipblock("::/0", "10.0.0.0/8")
        self.assertTrue(any("strict subset" in f for f in got), got)


if __name__ == "__main__":
    unittest.main()

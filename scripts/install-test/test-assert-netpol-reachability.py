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
FILES = {"to": [{"podSelector": {"matchLabels": {INSTANCE: "continuo", NAME: "worker"}}}], "ports": [{"protocol": "TCP", "port": 8099}, {"protocol": "TCP", "port": 8101}]}
POSTGRES = {"to": [{"podSelector": {"matchLabels": {INSTANCE: "continuo", NAME: "postgresql"}}}],
            "ports": [{"protocol": "TCP", "port": 5432}]}


def https(*cut):
    block = {"cidr": "0.0.0.0/0", "except": ["0.0.0.0/8", "127.0.0.0/8", "169.254.0.0/16", "100.100.100.200/32",
                                             "168.63.129.16/32", *cut]}
    return {"to": [{"ipBlock": block}], "ports": [{"protocol": "TCP", "port": 443}]}


def render(job_egress, check_egress=None, network_policy="on"):
    """A render of a worker, the bundled Postgres and Redis, and the Job
    network policy, as the chart writes it: one document that selects every
    pod with the Job network label. With check_egress, the policy is two
    documents instead, one per ownership label: job_egress for the pods of
    the worker's Jobs (continuo.dev/worker), check_egress for those of its
    check Jobs (continuo.dev/worker-check)."""
    docs = [
        workload("worker", {"WORKER_JOB_NETWORK_POLICY": network_policy, "WORKER_FILE_PORT": "8099",
                            "WORKER_TELEMETRY_PORT": "8101", "HTTP_PORT": "8097"}),
        workload("postgresql"), workload("redis"), workload("ui"),
        {"kind": "ConfigMap", "metadata": {"name": "continuo-config"}, "data": {"METRICS_PORT": "9464"}},
    ]
    if job_egress is not None and check_egress is None:
        docs.append(policy("continuo-job-egress", "continuo.dev/job-network", job_egress))
    elif job_egress is not None:
        docs.append(policy("continuo-job-egress", "continuo.dev/worker", job_egress))
        docs.append(policy("continuo-check-job-egress", "continuo.dev/worker-check", check_egress))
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

    def test_a_job_pod_that_cannot_reach_the_workers_telemetry_port_fails(self):
        files_alone = {**FILES, "ports": [{"protocol": "TCP", "port": 8099}]}
        got = failures(render([DNS, files_alone, POSTGRES]))
        self.assertTrue(any("-> worker:8101 is refused, want allowed" in f for f in got), got)

    def test_a_worker_that_admits_no_job_pod_to_its_telemetry_port_fails(self):
        admits = policy("continuo-allow-worker-files", "app.kubernetes.io/name", [])
        admits["spec"] = {"podSelector": {"matchLabels": {INSTANCE: "continuo", NAME: "worker"}}, "policyTypes": ["Ingress"],
                          "ingress": [{"from": [{"podSelector": {"matchExpressions": [
                              {"key": "continuo.dev/job-network", "operator": "Exists"}]}}], "ports": [{"port": 8099}]}]}
        got = failures(render([DNS, FILES, POSTGRES]) + [admits])
        self.assertTrue(any("-> worker:8101 is refused, want admitted" in f and "telemetry port" in f for f in got), got)
        self.assertFalse(any("-> worker:8099" in f for f in got), got)

    def test_a_job_pod_that_reaches_the_workers_status_port_fails(self):
        status = {"to": [{"podSelector": {"matchLabels": {INSTANCE: "continuo", NAME: "worker"}}}]}
        got = failures(render([DNS, FILES, POSTGRES, status]))
        self.assertTrue(any("-> worker:8097 is allowed, want refused" in f for f in got), got)

    def test_a_check_job_under_a_policy_of_its_own_with_other_rules_fails(self):
        got = failures(render([DNS, FILES, POSTGRES], check_egress=[DNS, FILES]))
        self.assertTrue(any("runs under other egress policies" in f for f in got), got)

    def test_a_check_job_under_a_policy_of_its_own_with_the_same_rules_fails(self):
        # Deleting the work Jobs' policy alone would leave the network policy
        # check passing while every Job's egress is open.
        got = failures(render([DNS, FILES, POSTGRES], check_egress=[DNS, FILES, POSTGRES]))
        self.assertTrue(any("runs under other egress policies" in f for f in got), got)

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


# The IPv6 ranges no Job pod may reach that an except list may hold: every
# one but the IPv4-mapped range, which the API server takes in no except list
# and which a connection never leaves a pod as.
IPV6_CUT = ["::/128", "::1/128", "fe80::/10", "fd00:ec2::/32", "fd20:ce::254/128", "64:ff9b::/104",
            "64:ff9b::7f00:0/104", "64:ff9b::a9fe:0/112", "64:ff9b::6464:64c8/128", "64:ff9b::a83f:8110/128"]
WIDE_BOTH = {"networkPolicy": {"jobs": {"destinations": [{"cidr": "0.0.0.0/0", "ports": [443]},
                                                         {"cidr": "::/0", "ports": [443]}]}}}
WIDE_BOTH_API = {"networkPolicy": {"jobs": {**WIDE_BOTH["networkPolicy"]["jobs"], "apiServerAddresses": ["172.18.0.2/32"]}}}


def https6(cut):
    return {"to": [{"ipBlock": {"cidr": "::/0", "except": cut}}], "ports": [{"protocol": "TCP", "port": 443}]}


class WideIPv6Test(unittest.TestCase):
    def test_a_wide_ipv6_range_with_every_range_no_job_pod_may_reach_cut_passes(self):
        # Among the probes, ::ffff:169.254.169.254 leaves the pod as IPv4, to
        # 169.254.169.254, which the IPv4 range's cut refuses, though the IPv6
        # range cuts no IPv4-mapped address.
        self.assertEqual(failures(render([DNS, FILES, POSTGRES, https(), https6(IPV6_CUT)]), WIDE_BOTH), [])

    def test_an_ipv4_mapped_address_goes_where_its_ipv4_address_goes(self):
        # An IPv4 range that keeps link-local admits 169.254.169.254, and so
        # ::ffff:169.254.169.254, whatever the IPv6 range cuts.
        keeps = {"to": [{"ipBlock": {"cidr": "0.0.0.0/0", "except": ["0.0.0.0/8", "127.0.0.0/8", "100.100.100.200/32",
                                                                    "168.63.129.16/32"]}}],
                 "ports": [{"protocol": "TCP", "port": 443}]}
        got = failures(render([DNS, FILES, POSTGRES, keeps, https6(IPV6_CUT)]), WIDE_BOTH)
        self.assertTrue(any("-> ::ffff:169.254.169.254:443 is allowed, want refused" in f for f in got), got)

    def test_a_wide_ipv6_range_that_keeps_the_nat64_form_of_an_api_server_address_fails(self):
        got = failures(render([DNS, FILES, POSTGRES, https("172.18.0.2/32"), https6(IPV6_CUT)]), WIDE_BOTH_API)
        self.assertTrue(any("-> 64:ff9b::ac12:2:443 is allowed, want refused" in f for f in got), got)

    def test_a_wide_ipv6_range_with_the_nat64_form_of_an_api_server_address_cut_passes(self):
        cut = IPV6_CUT + ["64:ff9b::ac12:2/128"]
        self.assertEqual(failures(render([DNS, FILES, POSTGRES, https("172.18.0.2/32"), https6(cut)]), WIDE_BOTH_API), [])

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

    def test_blocks_the_api_server_takes_pass(self):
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

    def test_a_cidr_with_bits_past_its_prefix_length_fails(self):
        got = self.ipblock("10.0.0.1/8")
        self.assertTrue(any('"10.0.0.1/8"' in f and "host bits set" in f for f in got), got)

    def test_an_except_with_bits_past_its_prefix_length_fails(self):
        got = self.ipblock("10.0.0.0/8", "10.0.0.1/24")
        self.assertTrue(any('"10.0.0.1/24"' in f and "host bits set" in f for f in got), got)

    def test_an_address_with_no_prefix_length_fails(self):
        got = self.ipblock("10.0.0.0")
        self.assertTrue(any('"10.0.0.0"' in f and "no prefix length" in f for f in got), got)

    def test_a_netmask_for_a_prefix_length_fails(self):
        got = self.ipblock("10.0.0.0/255.0.0.0")
        self.assertTrue(any('"10.0.0.0/255.0.0.0"' in f and "whole number" in f for f in got), got)

    def test_an_ipv6_zone_fails(self):
        got = self.ipblock("::/0", "fe80::1%eth0/128")
        self.assertTrue(any('"fe80::1%eth0/128"' in f and "zone" in f for f in got), got)

    def test_a_prefix_length_with_a_leading_zero_fails(self):
        got = self.ipblock("10.0.0.0/08")
        self.assertTrue(any('"10.0.0.0/08"' in f and "leading zero" in f for f in got), got)

    def test_an_except_of_the_other_family_fails(self):
        got = self.ipblock("::/0", "10.0.0.0/8")
        self.assertTrue(any("strict subset" in f for f in got), got)


if __name__ == "__main__":
    unittest.main()

"""Run the actual hook scripts with an in-memory PBS event and server."""
import json
import runpy
import tempfile
import sys
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

HOOKS = Path(__file__).resolve().parents[2] / "config" / "pbs" / "hooks"
HYBRID = "hybrid-worker03"
NORMAL = "pbs-next-master"


class Rejected(Exception):
    """PBS stops hook execution when event.reject() is called."""


def job(kind):
    return SimpleNamespace(schedselect=f"1:ncpus=1:workload_type={kind}")


class HookTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.cfg = Path(tmp.name) / "test.json"
        self.policy = json.loads((HOOKS / "hybrid.json").read_text())
        self.policy["k8s_enabled_vnodes"] = [HYBRID]
        self.event = SimpleNamespace(accept=Mock(), reject=Mock(side_effect=Rejected))
        self.server = Mock(spec=["vnode", "job"])
        self.pbs = SimpleNamespace(
            hook_config_filename=str(self.cfg),
            event=lambda: self.event,
            server=lambda: self.server,
            logmsg=Mock(),
            LOG_WARNING=1,
        )

    def run_hook(self, script):
        self.cfg.write_text(json.dumps(self.policy))
        with patch.dict(sys.modules, {"pbs": self.pbs}):
            runpy.run_path(str(HOOKS / script))


class GuardTest(HookTest):
    def check(self, incoming, peer=None, host=HYBRID, reject=False):
        self.event.job = job(incoming)
        self.event.job.id = "2.master"
        self.event.job.exec_vnode = f"({host}:ncpus=1)"
        self.server.vnode.return_value = SimpleNamespace(
            jobs="1.master/0" if peer else ""
        )
        self.server.job.return_value = peer

        if reject:
            with self.assertRaises(Rejected):
                self.run_hook("workload_guard.py")
            self.event.accept.assert_not_called()
            self.event.reject.assert_called_once()
            self.assertIn("Conflicting or unknown workload", self.event.reject.call_args.args[0])
        else:
            self.run_hook("workload_guard.py")
            self.event.accept.assert_called_once()
            self.event.reject.assert_not_called()

        if host == HYBRID and peer:
            self.server.job.assert_called_once_with("1.master")

    def test_cordon_denies_even_if_scheduler_is_stale(self):
        self.policy["k8s_enabled_vnodes"] = []
        self.event.job = job("k8s")
        self.event.job.id = "3.master"
        self.event.job.exec_vnode = f"(k8s-worker01:ncpus=1)+({HYBRID}:ncpus=1)"
        with self.assertRaises(Rejected):
            self.run_hook("workload_guard.py")
        self.assertIn("disabled", self.event.reject.call_args.args[0])
        self.event.accept.assert_not_called()

    def test_pbs_still_allowed_on_cordon(self):
        self.policy["k8s_enabled_vnodes"] = []
        self.check("pbs", job("pbs"))

    def test_dedicated_unaffected(self):
        self.policy["k8s_enabled_vnodes"] = []
        self.check("k8s", host="k8s-worker01")

    def test_idle_accepts_pbs(self):
        self.check("pbs")

    def test_pbs_can_share(self):
        self.check("pbs", job("pbs"))

    def test_k8s_can_share(self):
        self.check("k8s", job("k8s"))

    def test_pbs_blocks_k8s(self):
        self.check("k8s", job("pbs"), reject=True)

    def test_k8s_blocks_pbs(self):
        self.check("pbs", job("k8s"), reject=True)

    def test_missing_peer_blocks_k8s(self):
        self.server.job.side_effect = lambda _: None
        self.check("k8s", job("k8s"), reject=True)

    def test_normal_node_skips_peer_lookup(self):
        self.check("pbs", host=NORMAL)
        self.server.vnode.assert_not_called()
        self.server.job.assert_not_called()


class SyncTest(HookTest):
    def sync(self, *jobs, host=HYBRID):
        self.pbs.get_local_nodename = lambda: host
        resources = {"workload_type": "pbs" if host == NORMAL else "old"}
        self.event.vnode_list = {host: SimpleNamespace(resources_available=resources)}
        self.event.job_list = {f"{i}.master": item for i, item in enumerate(jobs)}
        self.run_hook("workload_sync.py")
        self.event.accept.assert_called_once()
        return resources["workload_type"]

    def test_cordon_idle_pbs_only(self):
        self.policy["k8s_enabled_vnodes"] = []
        self.assertEqual(self.sync(), "pbs")

    def test_cordon_with_k8s_job_blocks_new_work(self):
        self.policy["k8s_enabled_vnodes"] = []
        self.assertEqual(self.sync(job("k8s")), "blocked")

    def test_missing_policy(self):
        del self.policy["k8s_enabled_vnodes"]
        self.assertEqual(self.sync(), "pbs")

    def test_malformed_policy(self):
        self.policy["k8s_enabled_vnodes"] = HYBRID
        self.assertEqual(self.sync(), "pbs")

    def test_idle_allows_both(self):
        self.assertEqual(self.sync(), "pbs,k8s")

    def test_two_pbs_jobs(self):
        self.assertEqual(self.sync(job("pbs"), job("pbs")), "pbs")

    def test_two_k8s_jobs(self):
        self.assertEqual(self.sync(job("k8s"), job("k8s")), "k8s")

    def test_mixed_jobs_block(self):
        self.assertEqual(self.sync(job("pbs"), job("k8s")), "blocked")

    def test_missing_type_blocks(self):
        self.assertEqual(self.sync(SimpleNamespace(schedselect="1:ncpus=1")), "blocked")

    def test_normal_node_is_unchanged(self):
        self.assertEqual(self.sync(host=NORMAL), "pbs")

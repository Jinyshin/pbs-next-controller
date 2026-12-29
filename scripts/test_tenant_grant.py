"""Offline administrator adapter tests; never touch a real Kubernetes API."""
import copy
import io
import importlib.machinery
import importlib.util
import unittest
from pathlib import Path
from unittest.mock import patch

loader = importlib.machinery.SourceFileLoader("grant", str(Path(__file__).with_name("pbs-next-user")))
spec = importlib.util.spec_from_loader(loader.name, loader)
app = importlib.util.module_from_spec(spec)
loader.exec_module(app)


class Grant(unittest.TestCase):
    def setUp(self):
        self.user = "alice"
        self.data = dict(user=self.user, uid="2001", gid="2001", namespaceUID="uid-alice", state="enabled")
        self.current = None
        self.requests = []

    def get(self, kind, name, ns=None):
        self.assertEqual((kind, name, ns), ("configmap", self.user, app.AUTHZ))
        return copy.deepcopy(self.current)

    def kube(self, *args, obj=None):
        self.requests.append(args)
        if args[0] == "create":
            self.current = copy.deepcopy(obj)
            self.current["metadata"]["resourceVersion"] = "1"
        elif args[0] == "patch":
            import json
            ops = json.loads(args[-1])
            self.assertEqual(ops[0]["value"], self.current["metadata"]["resourceVersion"])
            self.current["data"][ops[-1]["path"].split("/")[-1]] = ops[-1]["value"]
        else:
            self.fail("unexpected request")
        return copy.deepcopy(self.current)

    def test_preview_add_and_idempotence(self):
        with patch.object(app, "get", self.get), patch.object(app, "kube", self.kube), patch.object(app, "grant_data", return_value=self.data):
            app.perform("add", self.user, True)
            self.assertIsNone(self.current)
            app.perform("add", self.user)
            app.perform("add", self.user)
            app.perform("check", self.user)
            self.assertEqual(len(self.requests), 1)
            self.assertEqual(self.current["data"], self.data)

    def test_drain_and_drift(self):
        with patch.object(app, "get", self.get), patch.object(app, "kube", self.kube), patch.object(app, "grant_data", return_value=self.data):
            app.perform("add", self.user)
            app.perform("disable", self.user)
            self.assertEqual(self.current["data"]["state"], "draining")
            with self.assertRaises(app.Stop):
                app.perform("add", self.user)
            self.current["data"]["namespaceUID"] = "replaced"
            with self.assertRaises(app.Stop):
                app.perform("check", self.user)
            self.assertEqual(len(self.requests), 2)

    def test_ha_attestation(self):
        h = "pbs-next-master,pbs-next-second"
        with patch.object(app, "get", self.get), patch.object(app, "kube", self.kube), patch.object(app, "grant_data", return_value=self.data), patch.object(app, "check_local_trust") as native:
            with self.assertRaises(app.Stop):
                app.perform("add", self.user, ha_hosts=h)
            self.assertFalse(self.requests)
            app.perform("add", self.user)
            app.perform("add", self.user, True, h, True)
            self.assertNotIn("haHosts", self.current["data"])
            app.perform("add", self.user, False, h, True)
            self.assertEqual(self.current["data"]["haHosts"], h)
            app.perform("add", self.user, False, h, True)
            app.perform("check", self.user, ha_hosts=h)
            self.assertEqual(len(self.requests), 2)
            native.side_effect = app.Stop("denied")
            with self.assertRaises(app.Stop):
                app.perform("check", self.user, ha_hosts=h)

    def test_ha_new_grant(self):
        h = "pbs-next-master,pbs-next-second"
        with patch.object(app, "get", self.get), patch.object(app, "kube", self.kube), patch.object(app, "grant_data", return_value=self.data), patch.object(app, "check_local_trust"):
            app.perform("add", self.user, False, h, True)
            self.assertEqual(self.current["data"]["haHosts"], h)
            with self.assertRaises(app.Stop):
                app.perform("add", self.user, False, "pbs-next-master,other", True)
            self.assertEqual(len(self.requests), 1)

    def test_flatuid_grant(self):
        h = "master,second"
        with patch.object(app, "get", self.get), patch.object(app, "kube", self.kube), patch.object(app, "grant_data", return_value=self.data), patch.object(app, "check_flatuid") as live, patch.object(app, "check_local_trust") as native:
            live.side_effect = app.Stop("unset")
            with self.assertRaises(app.Stop):
                app.perform("add", self.user, flat_hosts=h)
            self.assertFalse(self.requests)
            live.side_effect = None
            app.perform("add", self.user, True, flat_hosts=h)
            self.assertFalse(self.requests)
            app.perform("add", self.user, flat_hosts=h)
            app.perform("check", self.user, flat_hosts=h)
            self.assertNotIn("haHosts", self.current["data"])
            self.assertEqual(self.current["data"]["flatuidHosts"], h)
            with self.assertRaises(app.Stop):
                app.perform("add", self.user, False, h, True)
            self.assertEqual(len(self.requests), 1)
            native.assert_not_called()

    def test_flatuid_live(self):
        import json
        with patch.object(app.subprocess, "run") as cmd:
            server = dict(server_host="master", server_state="Active")
            for value in [True, "True", False, None, "yes", 1]:
                server["flatuid"] = value
                cmd.return_value.stdout = json.dumps({"Server": {"pbs": server}})
                if value is True or value == "True":
                    app.check_flatuid("master,second")
                else:
                    with self.assertRaises(app.Stop):
                        app.check_flatuid("master,second")

    def test_no_admin_grant_without_site_rbac(self):
        with patch.object(app, "get", self.get), patch.object(app, "kube", self.kube), patch.object(app, "grant_data", side_effect=app.Stop("missing role")):
            with self.assertRaises(app.Stop):
                app.perform("add", self.user)
            self.assertFalse(self.requests)


class Provision(unittest.TestCase):
    def setUp(self):
        self.db = {}
        self.calls = []
        for name, fn in (("get", self.get), ("kube", self.create)):
            mock = patch.object(app, name, fn)
            mock.start()
            self.addCleanup(mock.stop)
        for name, val in (("identity", ("2001", "2001")), ("check_flatuid", None),
                          ("check_local_trust", None)):
            mock = patch.object(app, name, return_value=val)
            setattr(self, name, mock.start())
            self.addCleanup(mock.stop)

    def get(self, kind, name, ns=None):
        return copy.deepcopy(self.db.get((kind, name, ns)))

    def create(self, *args, obj=None):
        self.assertEqual(args, ("create", "-f", "-"))
        meta = obj["metadata"]
        key = (obj["kind"].lower(), meta["name"], meta.get("namespace"))
        self.assertNotIn(key, self.db)
        if key[0] == "namespace":
            meta["uid"] = "ns-id"
            obj["status"] = dict(phase="Active")
        self.calls.append(key[0])
        self.db[key] = copy.deepcopy(obj)
        return obj

    def event(self, **opts):
        args = dict(user="alice", uid="2001", gid="2001", subject="alice", namespace_uid=None,
                    preview=False, hosts=None, verified=False, flat="master,second")
        app.provision(**dict(args, **opts))

    @patch.object(app.socket, "gethostname", return_value="master")
    def test_inventory(self, _):
        nodes = "master,second,worker01"
        lines = ["%s alice 2001 2001" % h for h in nodes.split(",")]
        for report in (lines[:-1], lines + [lines[1]], lines + ["bad alice 2001 2001"],
                       lines[:2]+["worker01 bob 2001 2001"], lines[:2]+["worker01 alice 2002 2001"],
                       lines[:2]+["worker01 alice 2001 2002"], [], ["broken"]):
            with patch.object(app.sys, "stdin", io.StringIO("\n".join(report))), self.assertRaises(app.Stop):
                self.event(nodes=nodes)
            self.assertFalse(self.calls)
        for invalid in ("master,worker01", "master,second,master", "master,second,"):
            with patch.object(app.sys, "stdin", io.StringIO("")), self.assertRaises(app.Stop):
                self.event(nodes=invalid)
        with patch.object(app.sys, "stdin", io.StringIO("\n".join(reversed(lines)))):
            self.event(nodes=nodes, preview=True)
        self.assertFalse(self.calls)
        with patch.object(app.sys, "stdin", io.StringIO("\n".join(lines))):
            self.event(nodes=nodes)
        self.assertEqual(self.calls[-1], "configmap")

    @patch.object(app.os, "geteuid", return_value=1000)
    @patch.object(app.socket, "gethostname", return_value="master")
    def test_collect(self, *_):
        from types import SimpleNamespace
        def answer(cmd, **kwargs):
            host = "master" if cmd[0].endswith("python3") else cmd[-2]
            if host != "master":
                self.assertIn("-oStrictHostKeyChecking=yes", cmd)
                self.assertIn("-oBatchMode=yes", cmd)
            return SimpleNamespace(returncode=0, stdout=host+" alice 2001 2001")
        with patch.object(app.subprocess, "run", side_effect=answer), patch("sys.stdout", new_callable=io.StringIO) as out:
            app.collect("alice", "master,second")
            self.assertEqual(out.getvalue(), "master alice 2001 2001\nsecond alice 2001 2001\n")
        for reply in (SimpleNamespace(returncode=1), SimpleNamespace(returncode=0, stdout="other alice 2001 2001")):
            with patch.object(app.subprocess, "run", return_value=reply), self.assertRaises(app.Stop):
                app.collect("alice", "master,second")

    def test_fresh_then_replay(self):
        self.event(preview=True)
        self.assertFalse(self.calls)
        self.event()
        self.assertEqual(self.calls, ["namespace", "role", "rolebinding", "role", "rolebinding", "configmap"])
        self.event(namespace_uid="ns-id")
        self.assertEqual(len(self.calls), 6)
        with self.assertRaises(app.Stop):
            self.event()
        self.db["configmap", "alice", app.AUTHZ]["data"]["state"] = "draining"
        with self.assertRaises(app.Stop):
            self.event(namespace_uid="ns-id")

    def test_distinct_primary_group(self):
        self.identity.return_value = ("2001", "3001")
        self.event(gid="3001")
        labels = self.db["namespace", "pbs-next-alice", None]["metadata"]["labels"]
        self.assertEqual(labels["pbs-next.io/identity"], "enforced")
        self.assertEqual(labels["pbs-next.io/uid"], "2001")
        self.assertEqual(labels["pbs-next.io/gid"], "3001")
        self.assertEqual(labels["pod-security.kubernetes.io/enforce"], "restricted")

    def test_missing_or_changed_labels_do_not_repair_existing_namespace(self):
        self.event()
        self.calls.clear()
        labels = self.db["namespace", "pbs-next-alice", None]["metadata"]["labels"]
        for key in ("pbs-next.io/identity", "pbs-next.io/uid", "pbs-next.io/gid"):
            original = labels.pop(key)
            with self.assertRaises(app.Stop):
                self.event(namespace_uid="ns-id")
            labels[key] = "9999"
            with self.assertRaises(app.Stop):
                self.event(namespace_uid="ns-id", preview=True)
            labels[key] = original
        self.assertFalse(self.calls)

    def test_label_changed_before_grant(self):
        def drift(pair):
            if self.calls:
                self.db["namespace", "pbs-next-alice", None]["metadata"]["labels"]["pbs-next.io/uid"] = "3002"
        self.check_flatuid.side_effect = drift
        with self.assertRaises(app.Stop):
            self.event()
        self.assertNotIn("configmap", self.calls)

    def test_existing_native(self):
        self.event()
        del self.db["configmap", "alice", app.AUTHZ]
        self.calls.clear()
        self.event(namespace_uid="ns-id", hosts="master,second", flat=None, verified=True)
        self.assertEqual(self.calls, ["configmap"])
        self.assertTrue(self.check_local_trust.called)

    def test_refuse_drift(self):
        self.event()
        self.calls.clear()
        with self.assertRaises(app.Stop):
            self.event(namespace_uid="other")
        self.db["role", "workload-user", "pbs-next-alice"]["rules"] = []
        with self.assertRaises(app.Stop):
            self.event(namespace_uid="ns-id")
        self.assertFalse(self.calls)

    def test_no_implicit_approval(self):
        for change in (dict(subject="bob"), dict(uid="2002"), dict(gid="0"),
                       dict(flat=None), dict(flat=None, hosts="master,second")):
            with self.assertRaises(app.Stop):
                self.event(**change)
        self.check_flatuid.side_effect = app.Stop("unset")
        with self.assertRaises(app.Stop):
            self.event()
        self.assertFalse(self.calls)

    def test_lost_policy_no_grant(self):
        self.check_flatuid.side_effect = [None, app.Stop("unset")]
        with self.assertRaises(app.Stop):
            self.event()
        self.assertNotIn("configmap", self.calls)


if __name__ == "__main__":
    unittest.main()

"""Offline administrator adapter tests; never touch a real Kubernetes API."""
import copy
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

    def test_no_admin_grant_without_site_rbac(self):
        with patch.object(app, "get", self.get), patch.object(app, "kube", self.kube), patch.object(app, "grant_data", side_effect=app.Stop("missing role")):
            with self.assertRaises(app.Stop):
                app.perform("add", self.user)
            self.assertFalse(self.requests)


if __name__ == "__main__":
    unittest.main()

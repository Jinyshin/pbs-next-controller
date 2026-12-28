"""Offline tests. No real .rhosts, NSS, root credential or remote service changes."""
import importlib.machinery
import importlib.util
import os
from pathlib import Path
import tempfile
import types
import unittest
from unittest.mock import patch

loader = importlib.machinery.SourceFileLoader("trust", str(Path(__file__).with_name("pbs-next-host-trust")))
spec = importlib.util.spec_from_loader(loader.name, loader)
app = importlib.util.module_from_spec(spec)
loader.exec_module(app)
HOSTS = ("pbs-next-master", "pbs-next-second")


class Trust(unittest.TestCase):
    def test_host_pair(self):
        self.assertEqual(app.host_pair("PBS-NEXT-SECOND.,pbs-next-master"), HOSTS)
        for invalid in ("host,host", "host,localhost", "host,192.0.2.10",
                        "host,+", "host,other,third", "host,*.example"):
            with self.assertRaises(app.Stop):
                app.host_pair(invalid)

    def test_exact_append(self):
        original = b"# User setting\nhost-third alice\npbs-next-second alice"
        self.assertEqual(app.append_plan(original, HOSTS, "alice"), b"\npbs-next-master alice\n")
        self.assertEqual(app.append_plan(original + b"\npbs-next-master alice\n", HOSTS, "alice"), b"")
        self.assertEqual(app.append_plan(b"", HOSTS, "alice"),
                         b"pbs-next-master alice\npbs-next-second alice\n")
        self.assertEqual(app.append_plan(b"pbs-next-master\n", HOSTS, "alice"),
                         b"pbs-next-second alice\n")

    def test_complex_policy_rejected(self):
        for raw in (b"+\n", b"-pbs-next-master alice\n", b"@netgroup\n",
                    b"pbs-next-master +\n", b"a b c\n", b"x\x00", b"\xff", b"x"*65537):
            with self.assertRaises(app.Stop):
                app.append_plan(raw, HOSTS, "alice")

    def mutate(self, home):
        account = types.SimpleNamespace(pw_name="alice", pw_uid=os.getuid(),
                                        pw_gid=os.getgid(), pw_dir=str(home))
        ids = (os.getuid(),)*3, (os.getgid(),)*3
        # Use ONLY the test process's own credentials; all drop calls mocked.
        old_umask = os.umask(0o077)
        try:
            with patch.object(app.os, "initgroups"), patch.object(app.os, "setresuid"), patch.object(app.os, "setresgid"), patch.object(app.os, "getresuid", return_value=ids[0]), patch.object(app.os, "getresgid", return_value=ids[1]):
                app.mutate_as_user(account, HOSTS)
        finally:
            os.umask(old_umask)

    def test_new_idempotent_and_existing_backup(self):
        with tempfile.TemporaryDirectory() as d:
            home = Path(d)
            f = home/".rhosts"
            self.mutate(home)
            self.assertEqual(f.stat().st_mode & 0o777, 0o600)
            self.assertEqual(f.read_bytes(), b"pbs-next-master alice\npbs-next-second alice\n")
            self.mutate(home)
            self.assertEqual(list(home.glob(".rhosts.pbs-next-backup.*")), [])
            old = b"other alice\npbs-next-second alice"
            f.write_bytes(old)
            self.mutate(home)
            self.assertEqual(f.read_bytes(), old+b"\npbs-next-master alice\n")
            backup, = home.glob(".rhosts.pbs-next-backup.*")
            self.assertEqual(backup.read_bytes(), old)
            self.assertEqual(backup.stat().st_mode & 0o777, 0o600)

    def test_no_symlink_hardlink_group_write_fifo(self):
        with tempfile.TemporaryDirectory() as d:
            home = Path(d)
            f = home/".rhosts"
            other = home/"other"
            other.write_text("unrelated")
            f.symlink_to(other)
            with self.assertRaises(OSError):
                self.mutate(home)
            f.unlink()
            os.link(other, f)
            with self.assertRaises(app.Stop):
                self.mutate(home)
            f.unlink()
            f.write_text("old alice\n")
            f.chmod(0o666)
            with self.assertRaises(app.Stop):
                self.mutate(home)
            f.unlink()
            os.mkfifo(f)
            with self.assertRaises(app.Stop):
                self.mutate(home)
            self.assertEqual(other.read_text(), "unrelated")


if __name__ == "__main__":
    unittest.main()

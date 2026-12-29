"""Run on the lab master as rocky after sudo -v. No persistent API writes."""
import copy
import json
import pwd
import subprocess
import sys
from pathlib import Path

root = Path(__file__).resolve().parents[1]
ns = "pbs-next-pbsworks"
user = "pbsworks"
base = ["sudo", "-n", "/usr/local/bin/k3s", "kubectl", "--request-timeout=20s"]
actor = ["--as=" + user, "--as-group=system:authenticated"]
policy = root / "config/admission/tenant-identity.yaml"


def need(ok, msg):
    if not ok:
        raise SystemExit("STOP " + msg)


def read(*args):
    return json.loads(subprocess.check_output(base + list(args) + ["-o", "json"]))


def check():
    grant = read("get", "configmap", user, "-n", "pbs-tenant-authz")["data"]
    meta = read("get", "namespace", ns)["metadata"]
    account = pwd.getpwnam(user)
    need(grant["namespaceUID"] == meta["uid"] and grant["state"] == "enabled"
         and grant["user"] == user and grant["uid"] == str(account.pw_uid) == "1001"
         and grant["gid"] == str(account.pw_gid) == "1001", "grant or NSS mismatch")
    need(meta["labels"].get("pod-security.kubernetes.io/enforce") == "restricted", "PSA")
    for verb in ("patch", "update"):
        r = subprocess.run(base + actor + ["auth", "can-i", verb, "namespace/" + ns],
                           text=True, stdout=subprocess.PIPE)
        need(r.returncode == 1 and r.stdout.strip() == "no", "namespace permission " + verb)
    for node in ("worker01", "worker02"):
        need(read("get", "node", node)["status"]["features"]["supplementalGroupsPolicy"]
             is True, "Strict unsupported on " + node)
    subprocess.run(base + ["apply", "--dry-run=server", "-f", str(policy)], check=True)
    return meta


def probe():
    pod = read("create", "--dry-run=client", "-f", str(root / "examples/user-interactive.yaml"))
    pod["metadata"] = {"name": "pbs-identity-check", "namespace": ns}
    for case in ("correct", "missing", "uid", "gid", "container", "init", "fs", "extra", "merge"):
        obj = copy.deepcopy(pod)
        spec = obj["spec"]
        sc = spec["securityContext"]
        sc.update(runAsUser=1001, runAsGroup=1001)
        if case == "missing":
            del sc["runAsUser"], sc["runAsGroup"]
        elif case == "uid":
            sc["runAsUser"] = 12345
        elif case == "gid":
            sc["runAsGroup"] = 12345
        elif case == "container":
            spec["containers"][0]["securityContext"]["runAsUser"] = 12345
        elif case == "init":
            init = copy.deepcopy(spec["containers"][0])
            init["name"] = "init"
            init["securityContext"]["runAsGroup"] = 12345
            spec["initContainers"] = [init]
        elif case == "fs":
            sc["fsGroup"] = 12345
        elif case == "extra":
            sc["supplementalGroups"] = [12345]
        elif case == "merge":
            sc["supplementalGroupsPolicy"] = "Merge"
        result = subprocess.run(base + actor + ["create", "--dry-run=server", "-f", "-", "-o", "json"],
                                input=json.dumps(obj), text=True, capture_output=True)
        if case in ("correct", "missing"):
            need(result.returncode == 0, result.stderr)
            out = json.loads(result.stdout)["spec"]
            context = out["securityContext"]
            need(context.get("runAsUser") == context.get("runAsGroup") == 1001 and
                 context.get("supplementalGroupsPolicy") == "Strict" and
                 {"name": "pbs-next.io/allocation"} in out.get("schedulingGates", []), case)
        else:
            need(result.returncode != 0 and "PBS identity" in result.stderr,
                 case + " expected identity denial, got " + (result.stderr or "accepted"))
        print("PASS", case)


if __name__ == "__main__":
    need(sys.argv[1:] in (["check"], ["verify"]), "use check or verify")
    metadata = check()
    if sys.argv[1] == "verify":
        probe()
    else:
        need(not read("get", "ns", "-l", "pbs-next.io/identity=enforced")["items"],
             "existing opt-in found")
        print("PASS preflight only. No policy installed. Namespace version", metadata["resourceVersion"])

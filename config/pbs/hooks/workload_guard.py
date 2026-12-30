"""PBS runjob hook. Check assigned peers even when scheduler data is stale."""
import json
import re

import pbs


def workload(job):
    # Only schedselect includes queue defaults on both Server and MoM.
    kinds = []
    for chunk in str(job.schedselect).split("+"):
        values = [field.split("=", 1)[1] for field in chunk.split(":")
                  if field.startswith("workload_type=")]
        if values not in (["pbs"], ["k8s"]):
            return None
        kinds.extend(values)
    return kinds[0] if len(set(kinds)) == 1 else None


def check(event):
    with open(pbs.hook_config_filename) as config:
        policy = json.load(config)
        hosts = set(policy["hybrid_vnodes"])
        allowed = policy.get("k8s_enabled_vnodes")
        # Missing or malformed permissions never open a hybrid host to Kubernetes.
        if not isinstance(allowed, list) or not all(isinstance(v, str) and v in hosts for v in allowed):
            allowed = []
    job = event.job
    targets = set(re.findall(r"(?:^|[+(])([^:()+]+)", str(job.exec_vnode)))
    if not targets or not job.exec_vnode or not hosts:
        return "Missing placement or hybrid configuration"
    server = pbs.server()
    for host in targets & hosts:
        kind = workload(job)
        if not kind:
            return "Missing or ambiguous workload_type on " + host
        if kind == "k8s" and host not in allowed:
            return "Kubernetes scheduling disabled on " + host
        vnode = server.vnode(host)
        peers = {entry.strip().split("/")[0] for entry in
                 str(vnode.jobs or "").split(",") if entry.strip()}
        for peer in peers - {str(job.id)}:
            other = server.job(peer)
            if not other or workload(other) != kind:
                return "Conflicting or unknown workload on %s (peer %s)" % (host, peer)
    return None


event = pbs.event()
try:
    reason = check(event)
except Exception as error:
    reason = "Cannot verify hybrid placement: " + str(error)
if reason:
    pbs.logmsg(pbs.LOG_WARNING, "workload_guard %s: %s" % (event.job.id, reason))
    event.reject(reason)
event.accept()

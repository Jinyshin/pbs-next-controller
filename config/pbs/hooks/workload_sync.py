"""PBS exechost_periodic hook. Advertise only compatible workloads."""
import json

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


event = pbs.event()
host = pbs.get_local_nodename()
with open(pbs.hook_config_filename) as config:
    hosts = set(json.load(config)["hybrid_vnodes"])
if host in hosts:
    value = "blocked"
    try:
        kinds = {workload(job) for job in event.job_list.values()}
        if not kinds:
            value = "pbs,k8s"
        elif kinds in ({"pbs"}, {"k8s"}):
            value = kinds.pop()
    except Exception as error:
        pbs.logmsg(pbs.LOG_WARNING, "workload_sync: " + str(error))
    event.vnode_list[host].resources_available["workload_type"] = value
event.accept()

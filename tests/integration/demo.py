"""Run one explicitly selected Phase 1 demo on a dedicated, idle PBS Master."""

import argparse
from contextlib import contextmanager
import json
import os
from pathlib import Path
import secrets
import signal
import subprocess
import sys
import time


# Defer interrupts across mutations until the returned ID or changed value is recorded.
cancelled = False
cleaning = False
poll_deadline = None


def log(*values):
    print(time.strftime("%Y-%m-%dT%H:%M:%S%z"), *values, flush=True)


def require(ok, message):
    if not ok:
        raise RuntimeError(message)


def check_cancelled():
    if cancelled and not cleaning:
        raise KeyboardInterrupt


@contextmanager
def cleanup():
    global cleaning
    cleaning = True
    try:
        yield
    finally:
        cleaning = False


def run(*args):
    check_cancelled()
    timeout = 45
    if poll_deadline is not None:
        timeout = min(timeout, poll_deadline - time.monotonic())
        require(timeout > 0, "polling deadline reached")
    result = subprocess.run(args, text=True, capture_output=True, timeout=timeout,
                            start_new_session=True)
    if result.returncode:
        raise RuntimeError(f"{args[0]} exited {result.returncode}: {result.stderr.strip()}")
    return result.stdout


def cli(*args):
    return json.loads(run(options.binary, *args))


def snapshot():
    nodes = {n["name"]: n for n in cli("nodes", "list")}
    log("nodes", {k: (n["availableK8sCpu"], n["assignedK8sCpu"]) for k, n in nodes.items()})
    return nodes


def wait(description, check):
    global poll_deadline
    poll_deadline = time.monotonic() + options.wait_seconds
    try:
        while time.monotonic() < poll_deadline:
            check_cancelled()
            if check():
                return
            time.sleep(max(0, min(3, poll_deadline - time.monotonic())))
        raise TimeoutError(f"timeout waiting for {description}; see last observations above")
    finally:
        poll_deadline = None


def jobs_demo():
    submitted = []
    deletion_requested = set()
    verified_release = False
    run_id = secrets.token_hex(4)

    def submit(suffix):
        name = f"next-{run_id}-{suffix}"
        log("submit", name, "expected owner", options.owner)
        job_id = cli("jobs", "submit", "--name", name, "--queue", "workq",
                     "--k8s-cpu", "6", "--sleep-seconds", "900",
                     "--walltime-seconds", "1200")["jobId"]
        submitted.append(job_id)
        log("created", job_id)
        return job_id

    def delete(job_id):
        result = cli("jobs", "delete", "--id", job_id)
        log("delete", result)
        deletion_requested.add(job_id)

    def allocation(job_id):
        value = cli("jobs", "allocation", "--id", job_id)
        log("allocation", value)
        return value

    def on_worker02(job_id):
        result = allocation(job_id)
        nodes = snapshot()
        return (result.get("pbsState") == "R" and result.get("status") == "allocated"
                and result.get("vnode") == "k8s-worker02" and result.get("worker") == "worker02"
                and result.get("ncpus") == 1 and result.get("k8sCpu") == 6
                and nodes["k8s-worker02"]["assignedK8sCpu"] == 6)

    qstat_path = Path(os.environ.get("PBS_BIN_DIR", "/opt/pbs/bin")) / "qstat"

    def qstat(job_id):
        return json.loads(run(qstat_path, "-f", "-F", "json", job_id))["Jobs"][job_id]

    def active_ids():
        return {item["jobId"] for item in cli("jobs", "list")}

    def released():
        nodes = snapshot()
        still_active = active_ids().intersection(submitted)
        log("our active IDs", sorted(still_active))
        return not still_active and nodes["k8s-worker02"]["assignedK8sCpu"] == 0

    baseline = snapshot()
    first, second = baseline["k8s-worker01"], baseline["k8s-worker02"]
    require(first["availableK8sCpu"] < 6 and second["availableK8sCpu"] == 6
            and first["assignedK8sCpu"] == second["assignedK8sCpu"] == 0,
            "dedicated demo needs worker01 < 6, worker02 = 6, both unassigned")
    try:
        a = submit("a")
        job = cli("jobs", "get", "--id", a)
        log("get", job)
        require(job["jobId"] == a and job["owner"].split("@")[0] == options.owner
                and job["remoteCommand"] == "/bin/sleep" and job["commandArgs"] == ["900"]
                and type(job["stateCode"]) is int, "unexpected Job A attributes")
        wait("A allocated on worker02", lambda: on_worker02(a))
        raw = qstat(a)
        log("A exec_host", raw.get("exec_host"), "exec_vnode", raw.get("exec_vnode"))
        require(raw.get("exec_host", "").split("/")[0] == second["mom"], "unexpected execution host")
        b = submit("b")

        def queued():
            result = allocation(b)
            nodes = snapshot()
            comment = qstat(b).get("comment") or ""
            log("B scheduler comment", comment)
            require(result.get("status") == "pending" and not result.get("worker"),
                    "B must wait with no worker while A holds the resources")
            return (result["pbsState"] == "Q" and nodes["k8s-worker02"]["assignedK8sCpu"] == 6
                    and "insufficient" in comment.lower() and "k8s_cpu" in comment.lower())

        wait("scheduler to report insufficient k8s_cpu for B", queued)
        log("qstat -awsn", b, run(qstat_path, "-awsn", b).strip())

        require({a, b} <= active_ids(), "A and B must both appear in the active list")
        delete(a)
        wait("B allocated on worker02", lambda: on_worker02(b))
        delete(b)

        wait("release and removal of A and B", released)
        verified_release = True
    finally:
        with cleanup():
            # B first so that deleting A cannot admit a still-queued B.
            for job_id in reversed(submitted):
                if job_id in deletion_requested:
                    continue
                try:
                    if job_id in active_ids():
                        delete(job_id)
                    else:
                        log("cleanup: no active job", job_id)
                except Exception as err:
                    log("cleanup needs operator verification", job_id, str(err))
            if submitted and not verified_release:
                try:
                    wait("cleanup of confirmed Job IDs and released CPU", released)
                except Exception as err:
                    log("cleanup unresolved", submitted, str(err))


def nodes_demo():
    name = "k8s-worker01"
    baseline = snapshot()
    require(all(n["assignedK8sCpu"] == 0 for n in baseline.values()), "expected idle vnodes")
    original = baseline[name]["availableK8sCpu"]
    target = {4: 5, 5: 4}.get(original, options.target)
    require(target is not None and target >= 0 and target != original,
            "for this initial total supply a different nonnegative --target")
    log(name, "original", original, "target", target)

    def set_cpu(value):
        changed = cli("nodes", "set-cpu", "--vnode", name, "--k8s-cpu", str(value))
        log("set-cpu", changed)
        require(snapshot()[name]["availableK8sCpu"] == value, "read-back mismatch")

    try:
        set_cpu(target)
    finally:
        with cleanup():
            current = snapshot()[name]["availableK8sCpu"]
            if current == target:
                set_cpu(original)
            else:
                require(current == original, "unexpected concurrent update; inspect before restoring")
            log("verified original total", original)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=["jobs", "nodes"])
    parser.add_argument("--binary", default="./bin/pbs-next-controller")
    parser.add_argument("--wait-seconds", type=int, default=180)
    parser.add_argument("--owner", default="pbsworks")
    parser.add_argument("--target", type=int, help="override for original totals other than 4 or 5")
    options = parser.parse_args()
    if options.wait_seconds <= 0:
        parser.error("--wait-seconds must be positive")

    def interrupted(signum, frame):
        global cancelled
        cancelled = True

    signal.signal(signal.SIGINT, interrupted)
    signal.signal(signal.SIGTERM, interrupted)
    try:
        (jobs_demo if options.mode == "jobs" else nodes_demo)()
        check_cancelled()
    except (Exception, KeyboardInterrupt) as err:
        sys.exit(f"demo stopped: {type(err).__name__}: {err}")

"""Slurm resume, suspend and resume-failure hooks for Magic Castle."""
import json
import logging
import sys
from os import environ, path
from subprocess import run, PIPE, CalledProcessError

from filelock import FileLock
from hostlist import BadHostlist, expand_hostlist
from requests.exceptions import HTTPError, RequestException

from .terrakube import TerrakubeClient, AutoscaleException, resource_targets

logging.basicConfig(
    format="%(asctime)s %(levelname)s %(message)s",
    level=environ.get("AUTOSCALE_TERRAKUBE_LOG_LEVEL", "INFO"),
)


def scontrol(arg_list):
    """Run Slurm scontrol command and return stdout as a string
    if the command could complete successfully.
    """
    try:
        scontrol_run = run(
            ["scontrol"] + arg_list,
            stdout=PIPE,
            stderr=PIPE,
            check=True,
        )
    except FileNotFoundError as exc:
        raise AutoscaleException("Cannot find command scontrol") from exc
    except CalledProcessError as exc:
        raise AutoscaleException(
            f"Error while calling scontrol: {exc}"
        ) from exc
    return scontrol_run.stdout.decode()


def change_host_state(hostlist, state, reason=None):
    """Change the state of the hostlist in Slurm with scontrol.
    Called when an exception occurred and we have to revert course with
    the state set by Slurm after calling resumeprogram or suspendprogram.
    """
    reason = [f"reason={reason}"] if reason is not None else []
    arg_list = ["update", f"NodeName={hostlist}", f"state={state}"] + reason
    return scontrol(arg_list)


def create_maint_resv(hostlist, comment, duration="5:00"):
    """Create a maintenance reservation starting now and lasting {duration}
    on the provided list of nodes.
    """
    arg_list = [
        "create",
        "reservation",
        "StartTime=now",
        "Flags=MAINT",
        f"Nodes={hostlist}",
        f"Duration={duration}",
        "User=root",
        f"Comment={comment}",
    ]
    return scontrol(arg_list)


def suspend_cloud_scaling(hostlist, comment, duration="5:00"):
    """Prevent Slurm from scheduling jobs on the nodes in {hostlist}
    for {duration}.
    """
    change_host_state(hostlist, state="DOWN", reason="suspend cloud scaling")
    create_maint_resv(hostlist, comment, duration=duration)
    change_host_state(hostlist, state="IDLE")


def get_slurmctld_state_location():
    """Return the value of StateSaveLocation from Slurm config
    using scontrol show config.
    """
    config_output = scontrol(["show", "config"])
    for line in config_output.split("\n"):
        try:
            lhs, rhs = line.split("=")
        except ValueError:
            continue
        if lhs.strip() == "StateSaveLocation":
            return rhs.strip()
    return "/var/spool"


def scale(command, hostlist):
    hosts = set(expand_hostlist(hostlist))
    if not hosts:
        raise AutoscaleException("Empty Slurm host list")
    client = TerrakubeClient.from_environment()
    lock = path.join(get_slurmctld_state_location(), "autoscale_terrakube_pool.lock")
    with client.session, FileLock(lock):
        client.check_workspace()
        variable_id, pool = client.read_pool()
        desired = pool | hosts if command == "resume" else pool - hosts
        targets = resource_targets(client.read_state(), hosts, command)
        snapshot = json.dumps(sorted(desired))
        if desired != pool:
            client.write_pool(variable_id, snapshot)
        try:
            job_id = client.submit(f"Slurm {command} {hostlist}", targets, snapshot)
        except HTTPError as exc:
            # A rejected request created no job. Other responses may have been lost
            # after acceptance, so retain the desired pool in that case.
            if desired != pool and exc.response.status_code in (400, 401, 403, 404, 409, 413, 415, 422):
                client.write_pool(variable_id, json.dumps(sorted(pool)))
            raise
        logging.info("Accepted Terrakube job %s for %s %s", job_id, command, hostlist)
    if command == "resume_fail":
        change_host_state(hostlist, "IDLE")


def _hook(command, hostlist):
    if hostlist is None:
        if len(sys.argv) != 2:
            logging.error("Usage: %s HOSTLIST", sys.argv[0])
            return 1
        hostlist = sys.argv[1]
    try:
        scale(command, hostlist)
    except (AutoscaleException, BadHostlist, RequestException, ValueError, KeyError, TypeError, OSError) as exc:
        message = f"Failed to {command} {hostlist}: {exc}"
        logging.error("%s", message)
        try:
            if command == "resume":
                change_host_state(hostlist, state="POWER_DOWN_FORCE", reason="failed to resume")
            suspend_cloud_scaling(hostlist, comment=message)
        except (AutoscaleException, OSError) as cleanup_exc:
            logging.error("Slurm cleanup failed: %s", cleanup_exc)
        return 1
    return 0


def resume(hostlist=None):
    return _hook("resume", hostlist)


def suspend(hostlist=None):
    return _hook("suspend", hostlist)


def resume_fail(hostlist=None):
    return _hook("resume_fail", hostlist)

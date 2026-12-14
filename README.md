# slurm-autoscale-terrakube

Slurm power hooks for a Magic Castle workspace managed by Terrakube. Each invocation submits one native Terrakube job and returns after acceptance. Terrakube runs Terraform or OpenTofu on its executor.

## Install and configure

Install this directory on the Slurm controller with `python3 -m pip install .` in a dedicated virtual environment. Set the following in the environment inherited by the power hooks.

| Variable | Value |
| --- | --- |
| TERRAKUBE_API_URL | API server base URL, e.g. `https://terrakube-api.example.org`. The client appends `/api/v1`, `/execution/v1`, and `/tfstate/v1` as needed. |
| TERRAKUBE_TOKEN | Bearer token with workspace and job read access, workspace management, state read, variable read/update, and permission to run the template. |
| TERRAKUBE_ORGANIZATION | Organization UUID |
| TERRAKUBE_WORKSPACE | Magic Castle workspace UUID |
| TERRAKUBE_TEMPLATE | UUID of an organization template that plans and applies the saved plan automatically |
| TERRAKUBE_POOL_VAR | Optional Terraform variable name, defaults to `pool` |
| AUTOSCALE_TERRAKUBE_LOG_LEVEL | Optional log level, defaults to `INFO` |

Use a Terrakube release with native job `targetAddrs` and `variables` support. The hooks check `GET /execution/v1/capabilities` for `jobVariables: true`. The workspace needs its configuration source, executor credentials and existing cluster state. Initialize the pool as a non-sensitive Terraform HCL variable containing a JSON list of the currently desired cloud hostnames. Declare the Terraform input as a collection of strings. The job supplies its snapshot through Terrakube's per-job variable mechanism. A checked-in tfvars file or explicit CLI variable for the pool would take precedence and must be removed. [Terrakube job model](https://github.com/terrakube-io/terrakube/blob/main/api/src/main/java/io/terrakube/api/rs/job/Job.java) · [Per-run variable semantics](https://github.com/terrakube-io/terrakube-action-github#per-run-terraform-variables)

For a virtual environment installed at `/opt/slurm-autoscale-terrakube`, configure Slurm with

```ini
ResumeProgram=/opt/slurm-autoscale-terrakube/bin/slurm_resume
SuspendProgram=/opt/slurm-autoscale-terrakube/bin/slurm_suspend
ResumeFailProgram=/opt/slurm-autoscale-terrakube/bin/slurm_resume_fail
```

## Scaling behavior

All three hooks serialize pool updates through a file lock in Slurm's StateSaveLocation. Controllers sharing a workspace must share this lock, and the autoscaler must be the sole writer of the pool. Resume adds the hosts and targets the Magic Castle provisioners. Suspend and resume-fail remove the hosts and also target their existing VM instances by Terraform for_each key. When no targets exist, Terraform plans the whole workspace, matching the original hooks. A successful resume-fail submission returns the nodes to IDLE.

A workspace lock or an outstanding job older than five minutes fails the hook before the pool changes. A younger job can stay queued while another hook submits its own snapshot. On submission errors the hook reports failure to Slurm and attempts the original maintenance reservation sequence.

The pool update and job creation are separate requests. A definite job validation or permissions rejection triggers an attempt to restore the previous pool under the same file lock. A timeout, server error, or controller crash can leave the desired pool updated with job acceptance unknown. Check the workspace jobs against the Slurm command and host list before replaying a missing submission. Reissuing a hook submits a job even when the pool already matches. Inspect Terrakube for apply failures occurring after acceptance.

For migration, pause the old hooks, drain outstanding runs, and transfer the current state and pool before switching Slurm to the new executables. In a disposable workspace, resume an existing and an absent host together, then suspend just one. Queue two jobs with different pool snapshots and verify their plans and target addresses.

## Tests

Install the package and run `python -m unittest discover -s tests -v`.

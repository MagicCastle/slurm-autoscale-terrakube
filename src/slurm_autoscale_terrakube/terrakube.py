"""Terrakube native workspace, state and job APIs."""
import json
import re
from datetime import datetime, timezone
from os import environ
from uuid import UUID

from requests import Session

JSON_API = "application/vnd.api+json"
VM_TYPES = {
    "aws_instance",
    "azurerm_linux_virtual_machine",
    "google_compute_instance",
    "openstack_compute_instance_v2",
    "incus_instance",
}


class AutoscaleException(Exception):
    """The requested Slurm power operation could not be submitted."""


def resource_targets(state, hosts, command):
    """Translate Terraform state v4 resources directly to absolute addresses."""
    if state["version"] != 4 or not isinstance(state["resources"], list):
        raise AutoscaleException("Expected a Terraform v4 state with a resource list")
    targets = set()
    for resource in state["resources"]:
        if resource["mode"] != "managed":
            continue
        module = resource.get("module", "")
        kind = resource["type"]
        provisioner = kind == "terraform_data" and module.endswith(".module.provision")
        removing_vm = command != "resume" and kind in VM_TYPES
        if not (provisioner or removing_vm):
            continue
        address = ".".join(filter(None, (module, kind, resource["name"])))
        for instance in resource["instances"]:
            index = instance.get("index_key")
            if removing_vm and index not in hosts:
                continue
            suffix = "" if index is None else f"[{json.dumps(index, ensure_ascii=False)}]"
            targets.add(address + suffix)
    return sorted(targets)


class TerrakubeClient:
    def __init__(self, endpoint, token, organization, workspace, template, pool_name):
        self.endpoint = endpoint.rstrip("/")
        self.workspace = str(UUID(workspace))
        self.template = str(UUID(template))
        organization = str(UUID(organization))
        self.organization_path = f"/api/v1/organization/{organization}"
        self.workspace_path = f"{self.organization_path}/workspace/{self.workspace}"
        self.state_path = f"/tfstate/v1/organization/{organization}/workspace/{self.workspace}/state/terraform.tfstate"
        # The pool name is also used in a JSON:API filter and a Terraform variable.
        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_-]*", pool_name) or pool_name.startswith("TF_VAR_"):
            raise AutoscaleException("Invalid TERRAKUBE_POOL_VAR name")
        self.pool_name = pool_name
        self.session = Session()
        self.session.headers["Authorization"] = f"Bearer {token}"

    @classmethod
    def from_environment(cls):
        keys = ("API_URL", "TOKEN", "ORGANIZATION", "WORKSPACE", "TEMPLATE")
        values = []
        for key in keys:
            name = f"TERRAKUBE_{key}"
            if not environ.get(name):
                raise AutoscaleException(f"Missing {name}")
            values.append(environ[name])
        return cls(*values, environ.get("TERRAKUBE_POOL_VAR", "pool"))

    def request(self, method, path, **kwargs):
        headers = {"Accept": JSON_API if path.startswith("/api/") else "application/json"}
        if "json" in kwargs:
            headers["Content-Type"] = JSON_API
        response = self.session.request(
            method, self.endpoint + path, headers=headers, timeout=(5, 15),
            allow_redirects=False, **kwargs,
        )
        response.raise_for_status()
        if not 200 <= response.status_code < 300:
            raise AutoscaleException(f"Unexpected HTTP {response.status_code} from {path}")
        return response

    def check_workspace(self):
        capabilities = self.request("GET", "/execution/v1/capabilities").json()
        if capabilities.get("jobVariables") is not True:
            raise AutoscaleException("Terrakube must support per-job variables")
        workspace = self.request("GET", self.workspace_path).json()["data"]["attributes"]
        if workspace["locked"] is not False:
            raise AutoscaleException("Terrakube workspace is locked")
        # Terrakube tracks its job queue separately from the workspace lock.
        jobs = self.request("GET", self.organization_path + "/job", params={
            "filter[job]": f"workspace.id=='{self.workspace}';status=in=('pending','queue','running','approved','waitingApproval')",
            "sort": "createdDate", "page[size]": 1, "fields[job]": "createdDate,status,targetAddrs",
        }).json()["data"]
        if jobs:
            job = jobs[0]
            timestamp = job["attributes"]["createdDate"]
            created = datetime.fromisoformat(timestamp.replace("Z", "+00:00"))
            if (datetime.now(timezone.utc) - created).total_seconds() > 300:
                raise AutoscaleException(f"Terrakube job {job['id']} has been outstanding for over 300s")

    def read_pool(self):
        variables = self.request("GET", self.workspace_path + "/variable", params={
            "filter[variable]": f"key=='{self.pool_name}';category=='TERRAFORM'",
            "page[size]": 2,
        }).json()["data"]
        if len(variables) != 1:
            raise AutoscaleException(f"Expected one Terraform workspace variable named {self.pool_name}")
        variable = variables[0]
        attrs = variable["attributes"]
        if attrs["key"] != self.pool_name or attrs["category"] != "TERRAFORM" or attrs["sensitive"]:
            raise AutoscaleException("Expected a readable, non-sensitive Terraform pool variable")
        pool = json.loads(attrs["value"])
        if not isinstance(pool, list) or not all(isinstance(host, str) for host in pool):
            raise AutoscaleException("The pool must be a JSON list of hostnames")
        return variable["id"], set(pool)

    def read_state(self):
        return self.request("GET", self.state_path).json()

    def write_pool(self, variable_id, snapshot):
        self.request("PATCH", self.workspace_path + f"/variable/{variable_id}", json={
            "data": {
                "type": "variable", "id": variable_id,
                "attributes": {"value": snapshot, "hcl": True},
            }
        })

    def submit(self, message, targets, snapshot):
        response = self.request("POST", self.organization_path + "/job", json={
            "data": {
                "type": "job",
                "attributes": {
                    "templateReference": self.template,
                    "comments": message,
                    "targetAddrs": targets,
                    "variables": {self.pool_name: snapshot},
                },
                "relationships": {"workspace": {"data": {"type": "workspace", "id": self.workspace}}},
            }
        })
        return response.json()["data"]["id"]

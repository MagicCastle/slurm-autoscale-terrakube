import json
import tempfile
import unittest
from datetime import datetime, timezone
from unittest.mock import patch

from requests import Response, Timeout

import slurm_autoscale_terrakube as hooks
from slurm_autoscale_terrakube.terrakube import VM_TYPES, resource_targets

ORG = "00000000-0000-0000-0000-000000000001"
WORKSPACE = "00000000-0000-0000-0000-000000000002"
TEMPLATE = "00000000-0000-0000-0000-000000000003"
ROOT = f"https://example.test/api/v1/organization/{ORG}"
WS = f"{ROOT}/workspace/{WORKSPACE}"
PROVISIONER = "module.cluster.module.provision.terraform_data.configure"


def resource(kind, name, module, indices):
    return {"mode": "managed", "type": kind, "name": name, "module": module,
            "instances": [{} if i is None else {"index_key": i} for i in indices]}


class HookTests(unittest.TestCase):
    def setUp(self):
        self.pool = '["node01"]'
        self.jobs = []
        self.active = []
        self.locked = False
        self.supported = True
        self.status = 201
        self.patches = []
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.env = dict(TERRAKUBE_API_URL="https://example.test", TERRAKUBE_TOKEN="test",
                        TERRAKUBE_ORGANIZATION=ORG, TERRAKUBE_WORKSPACE=WORKSPACE,
                        TERRAKUBE_TEMPLATE=TEMPLATE, TERRAKUBE_POOL_VAR="pool")
        self.activate(patch.dict("os.environ", self.env))
        self.activate(patch("requests.Session.request", autospec=True, side_effect=self.request))
        self.scontrol = self.activate(patch.object(
            hooks, "scontrol", return_value=f"StateSaveLocation = {self.tmp.name}"))
        self.state = {"version": 4, "resources": [
            resource("aws_instance", "vm", "module.cluster", ["node01", "node09"]),
            resource("terraform_data", "configure", "module.cluster.module.provision", [None]),
        ]}

    def activate(self, patcher):
        self.addCleanup(patcher.stop)
        return patcher.start()

    def request(self, session, method, url, **kw):
        self.assertEqual(session.headers["Authorization"], "Bearer test")
        response = Response()
        response.status_code = 200
        response.url = url
        if method == "GET" and url.endswith("/execution/v1/capabilities"):
            body = {"jobVariables": self.supported}
        elif method == "GET" and url == WS:
            body = {"data": {"attributes": {"locked": self.locked}}}
        elif method == "GET" and url == ROOT + "/job":
            self.assertIn(WORKSPACE, kw["params"]["filter[job]"])
            self.assertNotIn("page[size]", kw["params"])
            body = {"data": self.active}
        elif method == "GET" and url == WS + "/variable":
            self.assertNotIn("page[size]", kw["params"])
            body = {"data": [{"id": "var", "attributes": {
                "key": "pool", "category": "TERRAFORM", "value": self.pool, "sensitive": False}}]}
        elif method == "GET" and url == f"https://example.test/tfstate/v1/organization/{ORG}/workspace/{WORKSPACE}/state/terraform.tfstate":
            body = self.state
        elif method == "PATCH" and url == WS + "/variable/var":
            self.pool = kw["json"]["data"]["attributes"]["value"]
            self.patches.append(self.pool)
            body = {}
        elif method == "POST" and url == ROOT + "/job":
            job = kw["json"]["data"]
            self.assertEqual(job["relationships"]["workspace"]["data"]["id"], WORKSPACE)
            self.assertEqual(job["attributes"]["templateReference"], TEMPLATE)
            self.jobs.append(job["attributes"])
            if self.status is None:
                raise Timeout("acceptance unknown")
            response.status_code = self.status
            body = {"data": {"id": "42"}}
        else:
            self.fail(f"Unexpected {method} {url}")
        response._content = json.dumps(body).encode()
        return response

    def test_mixed_resume_then_suspend_preserves_each_snapshot(self):
        self.assertEqual(hooks.resume("node[01-02]"), 0)
        self.active = [{"id": "42", "attributes": {"createdDate": datetime.now(timezone.utc).isoformat()}}]
        self.assertEqual(hooks.suspend("node01"), 0)
        first, second = self.jobs
        self.assertEqual(json.loads(first["variables"]["pool"]), ["node01", "node02"])
        self.assertEqual(first["targetAddrs"], [PROVISIONER])
        self.assertEqual(second["targetAddrs"], sorted([PROVISIONER, 'module.cluster.aws_instance.vm["node01"]']))
        self.assertEqual(json.loads(second["variables"]["pool"]), ["node02"])
        self.assertEqual(second["variables"]["pool"], self.pool)

    def test_resume_fail_replay_submits_even_if_pool_unchanged(self):
        self.assertEqual(hooks.resume_fail("node09"), 0)
        self.assertFalse(self.patches)
        self.assertEqual(len(self.jobs), 1)
        self.scontrol.assert_called_with(["update", "NodeName=node09", "state=IDLE"])

    def test_locked_stale_or_incompatible_workspace(self):
        for scenario in ("locked", "stale", "unsupported"):
            with self.subTest(scenario=scenario):
                self.locked = scenario == "locked"
                self.active = [{"id": "1", "attributes": {"createdDate": "2000-01-01T00:00:00Z"}}] if scenario == "stale" else []
                self.supported = scenario != "unsupported"
                self.assertEqual(hooks.resume("node02"), 1)
                self.assertFalse(self.patches)
                self.assertFalse(self.jobs)

    def test_invalid_pool_or_state_preserves_pool(self):
        self.pool = "{}"
        self.assertEqual(hooks.suspend("node01"), 1)
        self.pool = '["node01"]'
        self.state = {}
        self.assertEqual(hooks.suspend("node01"), 1)
        self.assertFalse(self.patches)
        self.assertFalse(self.jobs)

    def test_job_rejection_restores_pool_and_triggers_cleanup(self):
        self.status = 403
        self.assertEqual(hooks.resume("node02"), 1)
        self.assertEqual(len(self.patches), 2)
        self.assertEqual(self.pool, '["node01"]')
        self.scontrol.assert_any_call(["update", "NodeName=node02", "state=POWER_DOWN_FORCE", "reason=failed to resume"])

    def test_uncertain_submission_is_not_repeated(self):
        self.status = None
        self.assertEqual(hooks.suspend("node01"), 1)
        self.assertEqual(len(self.jobs), 1)
        self.assertEqual(self.pool, "[]")

    def test_resource_addresses_for_supported_clouds(self):
        for kind in VM_TYPES:
            with self.subTest(kind=kind):
                module = 'module.cluster["west"]'
                state = {"version": 4, "resources": [resource(kind, "vm", module, ["node01", "node02"])]}
                self.assertEqual(resource_targets(state, {"node01"}, "suspend"), [f'{module}.{kind}.vm["node01"]'])
                self.assertEqual(resource_targets(state, {"node01"}, "resume"), [])

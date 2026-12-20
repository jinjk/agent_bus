import copy
import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from jsonschema import Draft202012Validator

from agentbus import Agent, AgentMsg, Task, TaskContext, Worker

ROOT = Path(__file__).resolve().parents[3]
SCHEMA = json.loads((ROOT / "doc/schema/entities.schema.json").read_text())
EXAMPLE = SCHEMA["examples"][0]


def test_contract_and_generated_artifacts():
    Draft202012Validator.check_schema(SCHEMA)
    validator = Draft202012Validator(SCHEMA)
    validator.validate(EXAMPLE)
    for path in ("schemas/entities.schema.json", "sdk/python/agentbus/schemas/entities.schema.json"):
        assert json.loads((ROOT / path).read_text()) == SCHEMA
    task = dict(EXAMPLE["task"], status="pending")
    del task["worker_id"]
    validator.validate({"task": task})
    assert Task.model_validate(task).worker_id is None
    for name in ("..", ".", "a\\b", "a\nb", "a\x00b", "a/b"):
        workspace = f"billing/{name}/planner/{task['id']}"
        assert not validator.is_valid({"task": dict(task, workspace_path=workspace)})
    assert not validator.is_valid({})
    assert not validator.is_valid({"schema_version": "2.0"})


@pytest.mark.asyncio
async def test_reply_uses_parent_id_and_independent_return_address():
    message = AgentMsg.model_validate(EXAMPLE["agent_msg"])
    agent = SimpleNamespace(send_task_message=AsyncMock())
    route = EXAMPLE["role_message_queue"]["subject"]
    await Agent.reply(agent, message, "Done", reply_to=route)
    tid, payload = agent.send_task_message.await_args.args
    assert tid == message.task_id
    assert payload["in_reply_to"] == message.id
    assert payload["reply_to"] == route
    assert payload["to"] == EXAMPLE["agent_msg"]["from"]
    assert payload["message_type"] == "response"


@pytest.mark.asyncio
async def test_park_then_reenter_with_persisted_session(tmp_path):
    task = dict(EXAMPLE["task"], status="pending")
    message = copy.deepcopy(EXAMPLE["agent_msg"])
    message["to"]["worker_id"] = task["worker_id"]
    task["dispatch_message_id"] = message["id"]
    request = AsyncMock(return_value={"waits": [{
        "id": message["id"], "task_id": task["id"], "request_message_id": message["id"],
        "status": "waiting", "expected_message_type": "response", "created_at": "2026-12-19T08:00:00Z",
    }]})
    agent = SimpleNamespace(prefix="/projects/p", request=request)
    ctx = TaskContext(agent, task, 1, task["role_id"], task["worker_id"], tmp_path, [])
    wait = await ctx.request("Question", to=message["from"], timeout=25)
    assert ctx.parked and wait.status == "waiting"
    _, path, body = request.await_args.args
    assert path.endswith("/attempts/1/wait")
    assert body["timeout"] == 25 and body["requests"][0]["reply_to"] == message["reply_to"]

    # A fresh process sees the bound dispatch without a live Python coroutine.
    reply = dict(message, message_type="response", in_reply_to=message["id"], content="Answer")
    fresh = SimpleNamespace(
        prefix=agent.prefix, events={}, config=SimpleNamespace(agent_id=task["worker_id"]),
        inbox=AsyncMock(return_value={"pending": [message], "messages": []}),
        request=AsyncMock(side_effect=[task, {"attempt": 2, "responses": [reply]}]),
        handler=AsyncMock(),
    )
    await Worker(fresh)._poll_inbox(task["role_id"], tmp_path, [])
    resumed = fresh.handler.await_args.args[0]
    assert resumed.session_ref == task["agent_session_id"]
    assert resumed.responses[0].content == "Answer"
    assert resumed.attempt == 2


@pytest.mark.asyncio
async def test_direct_response_does_not_claim_another_attempt(tmp_path):
    msg = EXAMPLE["message_delivery"]["message"]
    raw = SimpleNamespace(data=json.dumps(msg).encode(), ack=AsyncMock())
    agent = SimpleNamespace(request=AsyncMock())
    await Worker(agent)._handle_delivery(raw, msg["to"]["role_id"], tmp_path, [])
    raw.ack.assert_awaited_once()
    agent.request.assert_not_awaited()


def test_openapi_routes_and_references():
    import re
    import yaml

    api = yaml.safe_load((ROOT / "registry/openapi.yaml").read_text())
    router = (ROOT / "registry/internal/api/api.go").read_text()
    for method, route in re.findall(r'add\("(\w+)", "([^"]+)"', router):
        if route.endswith("/{attempt}/"):
            route += "{action}"
        assert method.lower() in api["paths"]["/v1" + route]

    def resolve(node):
        if isinstance(node, list):
            for child in node:
                resolve(child)
        if isinstance(node, dict):
            if "$ref" in node:
                path, pointer = node["$ref"].split("#")
                target = json.loads((ROOT / "registry" / path).read_text()) if path else api
                for part in pointer.split("/")[1:]:
                    target = target[part]
            for child in node.values():
                resolve(child)

    resolve(api)

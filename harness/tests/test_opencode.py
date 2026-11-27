import asyncio
import json
import os
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest
import uvicorn
from agentbus_harness.runner import EmbeddedServer, OpenCodeRunner
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import StreamingResponse
from starlette.routing import Route


@pytest.mark.asyncio
async def test_opencode_launch(tmp_path, monkeypatch):
    executable = tmp_path / "fake-opencode"
    executable.write_text(
        f"#!{sys.executable}\n"
        "import json, os, sys\n"
        "from pathlib import Path\n"
        "home = Path.home()\n"
        "config = (home / '.config/opencode/opencode.json').read_text()\n"
        "Path('launch.json').write_text(json.dumps({"
        "'args': sys.argv[1:], 'env': dict(os.environ), 'config': config, "
        "'role': (home / 'role.md').read_text()}))\n"
    )
    executable.chmod(0o700)
    monkeypatch.setenv("AGENTBUS_TOKEN", "must-not-inherit")
    monkeypatch.setenv("AGENTBUS_NATS_PASSWORD", "must-not-inherit")
    task = SimpleNamespace(
        doc_dir=tmp_path / "doc",
        input_dir=tmp_path / "input",
        skill="Role instructions",
    )
    runner = OpenCodeRunner(
        str(executable),
        "org/model",
        "https://gateway.example/v1",
        "model-secret",
        responses=True,
    )
    await runner(task)

    launch = json.loads((task.doc_dir / "launch.json").read_text())
    assert launch["args"][:4] == ["--standalone", "run", "--agent", "agentbus"]
    assert launch["role"] == "Role instructions"
    assert launch["env"]["AGENTBUS_MODEL_API_KEY"] == "model-secret"
    assert "model-secret" not in launch["config"] + str(launch["args"])
    assert launch["env"]["AGENTBUS_TASK_TOKEN"] not in launch["config"]
    assert "AGENTBUS_TOKEN" not in launch["env"]
    assert "AGENTBUS_NATS_PASSWORD" not in launch["env"]
    assert not Path(launch["env"]["HOME"]).exists()
    config = json.loads(launch["config"])
    assert config["providers"]["agentbus"]["models"]["task"]["modelID"] == "org/model"
    assert config["providers"]["agentbus"]["package"].endswith("/responses")
    assert (
        config["providers"]["agentbus"]["settings"]["baseURL"]
        == "https://gateway.example/v1"
    )
    assert config["mcp"]["servers"]["agentbus"]["url"].endswith("/mcp")


@pytest.mark.asyncio
async def test_native_opencode_talks_to_task_mcp(tmp_path):
    executable = os.environ.get("AGENTBUS_TEST_OPENCODE_BIN")
    if not executable:
        pytest.skip("set AGENTBUS_TEST_OPENCODE_BIN to the pinned binary")

    requests = []
    published = []
    steps = [
        ("agentbus_get_task", {}),
        ("write", {"path": "result.md", "content": "# Smoke result\n"}),
        (
            "agentbus_publish_result",
            {"subject": "Smoke result", "content_path": "result.md"},
        ),
    ]

    async def get_state(method, path):
        assert (method, path) == ("GET", "/tasks/TASK-1")
        return {"result": None}

    async def publish_result(**result):
        published.append(result)
        return SimpleNamespace(ref={"id": "P1", "revision": "R1"})

    async def generate(request: Request):
        body = await request.json()
        names = {tool["function"]["name"] for tool in body.get("tools", [])}
        if "agentbus_get_task" in names:
            requests.append((request.headers.get("authorization"), body))
        if "agentbus_get_task" in names and len(requests) <= len(steps):
            name, arguments = steps[len(requests) - 1]
            assert name in names
            assert "shell" not in names
            delta = {
                "tool_calls": [
                    {
                        "index": 0,
                        "id": f"call_{len(requests)}",
                        "type": "function",
                        "function": {"name": name, "arguments": json.dumps(arguments)},
                    }
                ]
            }
            finish = "tool_calls"
        else:
            delta = {"content": "Done."}
            finish = "stop"

        def chunk(delta, finish):
            return (
                "data: "
                + json.dumps(
                    {
                        "id": "response",
                        "object": "chat.completion.chunk",
                        "created": 1,
                        "model": "smoke-test",
                        "choices": [
                            {"index": 0, "delta": delta, "finish_reason": finish}
                        ],
                    }
                )
                + "\n\n"
            )

        return StreamingResponse(
            iter(
                [
                    chunk({"role": "assistant", **delta}, None),
                    chunk({}, finish),
                    "data: [DONE]\n\n",
                ]
            ),
            media_type="text/event-stream",
        )

    app = Starlette(routes=[Route("/v1/chat/completions", generate, methods=["POST"])])
    server = EmbeddedServer(uvicorn.Config(app, port=0, log_level="warning", ws="none"))
    serving = asyncio.create_task(server.serve())
    try:
        deadline = asyncio.get_running_loop().time() + 5
        while not server.started:
            if serving.done():
                serving.result()
            if serving.done() or asyncio.get_running_loop().time() >= deadline:
                pytest.fail("mock gateway did not start")
            await asyncio.sleep(0.01)
        port = server.servers[0].sockets[0].getsockname()[1]
        task = SimpleNamespace(
            doc_dir=tmp_path / "doc",
            input_dir=tmp_path / "input",
            skill="Role instructions",
            skills=[],
            agent=SimpleNamespace(request=get_state),
            path="/tasks/TASK-1",
            publish_result=publish_result,
            task={
                "module_id": "default",
                "subject": "Pinned task subject",
                "description": "",
                "inputs": [],
                "deadline": None,
            },
        )
        runner = OpenCodeRunner(
            str(Path(executable).absolute()),
            "org/smoke-test",
            f"http://127.0.0.1:{port}/v1",
            "test-key",
            responses=False,
        )
        await asyncio.wait_for(runner(task), timeout=30)
    finally:
        server.should_exit = True
        await serving
    assert len(requests) == 4
    assert requests[0][0] == "Bearer test-key"
    assert requests[0][1]["model"] == "org/smoke-test"
    assert published == [
        {"subject": "Smoke result", "content": b"# Smoke result\n", "recipients": None}
    ]
    tool_messages = [
        message for message in requests[1][1]["messages"] if message["role"] == "tool"
    ]
    assert any("Pinned task subject" in str(message) for message in tool_messages), [
        message["role"] for message in requests[1][1]["messages"]
    ]

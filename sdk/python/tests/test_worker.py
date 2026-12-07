import asyncio
import stat
from pathlib import Path
from types import SimpleNamespace

from agentbus.models_generated import AgentMsg
from agentbus.worker import TaskContext, Worker


def test_task_context_hydrates_task_md_files_into_named_workspace(tmp_path: Path):
    task_id = "task-55555555-5555-4555-8555-555555555555"
    file_name = f"{task_id}_1000000.md"
    source = b"---\ntrace_id: trace-001\n---\nExact source bytes.\r\n"
    skill = tmp_path / "SKILL.md"
    skill.write_text("Role instructions.", encoding="utf-8")

    class FakeAgent:
        prefix = "/projects/project-11111111-1111-4111-8111-111111111111"

        async def get_task_md_file(self, tid: str, fname: str):
            assert tid == task_id
            assert fname == file_name
            return SimpleNamespace(raw=source)

    msg = AgentMsg.model_validate(
        {
            "id": "66666666-6666-4666-8666-666666666666",
            "task_id": task_id,
            "trace_id": "trace-001",
            "reply_to": f"t-{task_id}",
            "from": {
                "worker_id": "worker-aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
                "role_id": "role-bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb",
            },
            "to": {"role_id": "role-33333333-3333-4333-8333-333333333333"},
            "content": "Plan invoice export.",
            "files": [file_name],
        }
    )
    task = {
        "id": task_id,
        "workspace_path": f"billing-platform/invoicing/planner/{task_id}",
    }
    context = TaskContext(
        FakeAgent(),
        task,
        1,
        "role-33333333-3333-4333-8333-333333333333",
        "worker-44444444-4444-4444-8444-444444444444",
        tmp_path,
        [skill],
        message=msg,
    )
    asyncio.run(context.prepare())

    dest = tmp_path / "billing-platform" / "invoicing" / "planner" / task_id / file_name
    assert context.workspace == dest.parent
    assert dest.read_bytes() == source
    assert stat.S_IMODE(dest.stat().st_mode) == 0o444
    assert context.skill.startswith("Role instructions.")

    dest.chmod(0o644)


def test_role_skill_resolution_collects_default_role_and_module_files(tmp_path: Path):
    default_skill = tmp_path / "roles" / "default" / "SKILL.md"
    default_skill.parent.mkdir(parents=True)
    default_skill.write_text("default", encoding="utf-8")
    default_extra = default_skill.parent / "workspace.md"
    default_extra.write_text("workspace", encoding="utf-8")
    module_skill = tmp_path / "modules" / "invoicing" / "roles" / "planner" / "SKILL.md"
    module_skill.parent.mkdir(parents=True)
    module_skill.write_text("module-specific", encoding="utf-8")
    role_skill = tmp_path / "roles" / "planner" / "SKILL.md"
    role_skill.parent.mkdir(parents=True)
    role_skill.write_text("role-specific", encoding="utf-8")
    worker = Worker(SimpleNamespace(config=SimpleNamespace(templates_dir=tmp_path)))

    assert worker._skill_files("invoicing", "planner") == [
        default_skill,
        default_extra,
        role_skill,
        module_skill,
    ]

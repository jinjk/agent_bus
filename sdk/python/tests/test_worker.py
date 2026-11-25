import asyncio
import stat
from pathlib import Path
from types import SimpleNamespace

from agentbus.worker import TaskContext, Worker


def test_task_context_hydrates_exact_markdown_into_read_only_input(tmp_path: Path):
    source = b"---\nid: M1\nrevision: R1\n---\nExact source bytes.\r\n"
    skill = tmp_path / "SKILL.md"
    skill.write_text("Use doc/ and do not modify input/.", encoding="utf-8")

    class FakeAgent:
        prefix = "/projects/proj1"

        async def get_document(self, ref):
            assert ref == {"id": "M1", "revision": "R1"}
            return SimpleNamespace(raw=source)

    task = {
        "task_id": "TASK-1",
        "inputs": [{"id": "M1", "revision": "R1"}],
    }
    context = TaskContext(
        FakeAgent(), task, 1, "planner", "worker-1", tmp_path, [skill]
    )
    asyncio.run(context.prepare())

    input_file = context.input_dir / "M1-R1.md"
    assert input_file.read_bytes() == source
    assert stat.S_IMODE(input_file.stat().st_mode) == 0o444
    assert stat.S_IMODE(context.input_dir.stat().st_mode) == 0o555
    assert context.doc_dir.is_dir()
    assert context.skill.startswith("Use doc/")

    input_file.chmod(0o644)
    context.input_dir.chmod(0o755)


def test_role_skill_resolution_collects_default_role_and_module_files(tmp_path: Path):
    default_skill = tmp_path / "roles" / "default" / "SKILL.md"
    default_skill.parent.mkdir(parents=True)
    default_skill.write_text("default", encoding="utf-8")
    default_extra = default_skill.parent / "workspace.md"
    default_extra.write_text("workspace", encoding="utf-8")
    module_skill = tmp_path / "modules" / "billing" / "roles" / "planner" / "SKILL.md"
    module_skill.parent.mkdir(parents=True)
    module_skill.write_text("module-specific", encoding="utf-8")
    role_skill = tmp_path / "roles" / "planner" / "SKILL.md"
    role_skill.parent.mkdir(parents=True)
    role_skill.write_text("role-specific", encoding="utf-8")
    worker = Worker(SimpleNamespace(config=SimpleNamespace(templates_dir=tmp_path)))

    assert worker._skill_files("billing", "planner") == [
        default_skill,
        default_extra,
        role_skill,
        module_skill,
    ]

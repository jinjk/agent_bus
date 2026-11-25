# Role skill templates

The Agent Bus SDK loads every `*.md` skill file in these directories, in order:

1. `modules/{module_id}/roles/{role_id}/SKILL.md`
2. `roles/{role_id}/SKILL.md`
3. `roles/default/SKILL.md`

These repository templates are the initial source of role instructions. They are not yet provisioned to MinIO or version-pinned by the registry. A task workspace is created at `{workspace}/{task_id}/`, with writable `doc/` and read-only `input/` directories.

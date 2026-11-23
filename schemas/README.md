# Protocol 1.x

The front-matter, envelope, and event payload contracts use JSON Schema 2020-12. The canonical envelope uses structured `from` and `to` objects. Document recipients are strings: `planner` identifies a role and `agent:planner-1` identifies an agent. Recipient metadata never authorizes or schedules a task.

Document front matter permits additive fields and preserves them. Minor versions of major version 1 share the same validation rules; a breaking change requires a new major and separate delivery subjects and streams. References always carry both `id` and `revision`.

`node schemas/generate.mjs` regenerates the JSON Schema files, the Go and Python schema copies, Python Pydantic models, and the conformance vectors. The generated Pydantic classes provide static event-envelope and document-metadata types while JSON Schema remains the runtime validation contract. Go and Python tests read the same vectors. Parsers additionally check YAML safety, attachment path normalization, attachment path uniqueness, and self-references; those checks are outside the JSON Schema contract.

# AgentTaskPlatform 1.0 local operator guide

Linux / Python 3.12+, one process, one worker, loopback only. Read-only diagnosis;
no automatic remediation. Real Linux tool isolation needs separate acceptance.

Install a built wheel into a private venv: `python3.12 -m venv /workspace/atp-venv`,
then `/workspace/atp-venv/bin/pip install /path/agent_task_platform-1.0.0-py3-none-any.whl`.
Dependencies resolve from the operator's approved package index or offline wheelhouse.
Templates, constraints and this guide are included in the installed wheel.

1. `atp init-config --output /workspace/atp-config` extracts editable templates,
   without credentials. Existing output directories are refused.
2. Generate only synthetic cases with `atp cases --output /workspace/atp-cases`,
   or explicitly collect authorized data using `atp collect --config sources.json
   --output /workspace/new-collection`. Review/redact before import. The collector
   writes collection.json with files and provenance. Agent never calls collectors.
3. Edit product.example.json: private data_dir, reviewed source_root/files list,
   project and alias, HTTPS Provider base_url/model, key environment variable.
   Configure optional task_budget (only lower existing ceilings) and prices.
   Do not put keys in JSON. API token must be printable ASCII, >=24 characters.
   `provider.structured_diagnostic` defaults to `false`. Set it to `true` only
   for a provider verified to implement OpenAI-compatible `response_format`
   JSON Schema as a decoding constraint outside the tokenized prompt. The
   runtime still validates each plan, action and report, and changing this
   setting changes the model profile identity for new tasks.
4. Set ATP_API_TOKEN and ATP_MODEL_API_KEY using the approved secret mechanism.
   `atp validate-config --config /workspace/atp-config/product.example.json` performs
   static validation without DNS, model requests or opening Database.
5. After isolation acceptance, `atp serve --config ... --port 8000` starts the
   foreground service at 127.0.0.1 only. Use no reload or extra workers. SIGINT
   requests normal shutdown; uncertain cleanup retains ownership and fails closed.
6. All requests use Authorization: Bearer TOKEN. GET /health; GET /snapshots;
   POST /events with project_id, snapshot, incident (<=512 UTF-8 bytes),
   idempotency_key, time_window [UTC_us_start,UTC_us_end], incident_scope
   {service,environment?,instance?,revision?}. Source identity comes from actual
   reviewed observations. Missing identity cannot support a root cause.
7. GET /tasks?project_id=...; GET /tasks/ID?project_id=... returns status, calls,
   evidence, usage and report; GET /tasks/ID/report?project_id=... returns Markdown.
   POST /tasks/ID/cancel?project_id=... persists cancellation intent. Completed
   reports are immutable; missing proof is insufficient_evidence, not a fake root.
8. Stop cleanly. `atp backup --data-dir ... --output /private/new.zip` refuses live
   instances. Preserve credentials/config separately. `atp restore --data-dir ...
   --input ...` requires empty original path; never overwrite unknown data.
9. Upgrade: stop, backup, install new wheel in a new venv, validate-config, then
   separately authorize startup. Roll back code or restore the matching complete
   backup into empty original path. No online schema downgrade or clearing UNKNOWN.

For offline installed-product acceptance run `atp local-check --output /tmp/new-check`.
It uses actual loopback API/Provider/source HTTP, actual SQLite and all normal
product states. Model answers, observations and tool OS process edges are synthetic.
No Supervisor/tool child, signal experiment, production credential or remote request
is used. The artifact records investigation, idempotency, UNKNOWN, cancellation,
shutdown, reopen and backup/restore. This does not certify real LLM ability or Linux
isolation. `atp evaluate --output /tmp/results.json` retains the 28 mechanism cases.

Data retention: database, immutable source snapshots and audit trails are retained;
there is no automatic deletion or TTL. Monitor disk capacity. Archive the entire
closed data directory via backup; never delete evidence/slots/locks to reclaim space
while ownership is unknown. Closed archives may be removed by the operator's
approved retention policy. Logs show categories, not raw Provider error bodies.

Configured outbound endpoints are operator privileges. No model-supplied URLs,
redirects or environment proxy; resolved addresses are pinned before serving.
Link-local/cloud metadata, multicast and unspecified destinations are refused.
Private sources require explicit operator configuration. Collection is bounded to
one day/1 MiB response/1000 records, truncation is refused; no silent pagination.

Limits: <=2 active/draining tasks, <=20 queued; <=8 rounds/12 model attempts/12 tools,
<=180 seconds per task; each model input <=6144 counted bound, output<=1024 tokens/
8192 bytes; only complete rate-limit rejection auto-retries, <=3 per action. Unknown
usage keeps reservations. Provider byte-tokenizer compatibility and prices must be
verified by the operator before real use. TCP/SSL close is not proof remote inference
stopped. Product is single-operator, project_id partitioning is not multi-tenant auth.

Historical PRD RAG/Memory/search_code and first_case causal experiments are not
claimed in this product slice. Read-only snapshot tools and source replay are the
supported capabilities. An immutable plan may choose later actions from new evidence;
explicit plan revision is currently rejected and no cross-task memory is exposed.

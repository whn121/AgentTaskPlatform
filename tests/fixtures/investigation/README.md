# First-case bundle v1

This is a **parameter-only synthetic fixture**, not a completed experiment.
1200ms, 300ms, 600ms and 100ms are proposed fixture parameters. No gateway
implementation, effective configuration observation, application log, timing
measurement, successful causal experiment or established root cause is supplied.

## Layout and trust boundary

```
case_001/
  public/
    release/case.json         # Canonical, strict, versioned public manifest
    release/semantics.md      # Proposed timing semantics, not an implementation
    config/config_01.json    # Explicit synthetic parameters
    config/config_02.json
    observations/run_01.json # Planned conditions; measurements=null
    observations/run_02.json
    observations/run_03.json
    observations/run_04.json
  private/answer.json         # Conditional rubric; no bound answer yet
  freeze.json                 # Maintainer hashes, including private material
```

Only `CaseBundle.snapshot_files` may be passed to the existing reviewed snapshot
importer. Never recursively import `case_001`, its parent, repository docs, tests,
the private answer or `freeze.json`. The importer copies the explicit public
allowlist to an independent store outside the repository. Opt-in attachment
requires that the entire snapshot manifest equals this allowlist and its hashes.
Private files and the maintainer freeze file are not in the Agent snapshot.
The path denylist is secondary protection; administrator review remains required
to prevent answers being copied into an otherwise neutral public file.

## Associations and observations

- `case_id` is the canonical public manifest hash. Each artifact has kind, size,
  SHA-256, source origin and explicit nullable build/config/run/request scope.
- Builds identify supplied source hashes or explicitly state `not_supplied` with
  a null hash. Configuration identities bind exact content hashes and paths.
- Each run binds one build and configuration, mode, status and synthetic targets.
  Target values never populate the measurement collection.
- Each request ID is globally unique within a case. A logical request key pairs
  requests across runs only with the same body hash, once per run.
- A future time observation must refer to a recorded run and its actual request,
  exact source record, component, event, clock domain, integer microseconds and
  `synthetic_simulation` or `local_loopback` origin. These origins are distinct.
  Arithmetic requires the same run/request/component/clock domain and origin.
  Cross-component monotonic timestamps cannot be subtracted.
- Planned runs cannot have time observations. Changing parameters or adding
  observations changes the immutable manifest hash and therefore the case ID.
  `observations_frozen` describes frozen source records, not experiment validity,
  complete evidence coverage, semantic review or a confirmed root cause.

The current four virtual runs contain 40 **planned** request identities and zero
time observations. Future simulator and loopback artifacts must be independently
produced, reset and validated under `docs/first_case.md`; this slice runs neither.

## Investigation foundation

`RuntimeRepository.attach(..., investigation_case=CaseBundle.load(public_root))`
explicitly freezes `investigation-v1` and CP-v3 before any attempt. Omitting this
argument preserves existing CP-v1/v2 behavior. Rebinding an old attached task is
rejected. All existing model/tool budgets, deadlines and unknown-call policies
remain in force.

`InvestigationRepository.record_proposal` reads only a persisted, returned model
result. It atomically appends the proposal, source links, deterministic checks,
revision head, checkpoint, event and command receipt. It does not accept a Runtime
decision, complete a round, dispatch tools, run an investigation loop or finalize
a report. The still-open result is a deliberate handoff to a future phase.

Claims and hypotheses remain `proposed`; conflicts remain `candidate`.
`json-field-v1` checks exact scalar extraction from acquired, source-visible JSON
evidence. A pass establishes field equality, **not support for the claim's prose**.
Missing/unparseable fields return unknown. Semantic status is always
`not_reviewed`. Models have no confirmed/status/check-result input fields.
Hypothesis proposals must explicitly include support references, counter
references, unverified premises and next validation. Supported/refuted assessment
and any root-cause promotion are unavailable in this stage.

No RAG, Memory, MCP, real model, automatic repair, evidence compression or final
report gate is implemented here. FakeModel tests establish control and persistence
properties, not PRD investigation-quality acceptance.

# Final report gate v1

Enable only on a fresh task with `RuntimeRepository.attach(...,
investigation_execution=True, final_report_gate=True, investigation_case=...)`.
The frozen configuration uses `final-report-gate-v1`; old CP-v1/v2, CP-v3
foundation tasks and investigation-loop-v1 tasks without this flag keep their
previous behavior. Migrations 001–007 are not rewritten.

The existing Runtime reaches `awaiting_report`, generates a deterministic
`final-report-v1` candidate, independently validates it, and commits it. No new
model call, tool attempt or decision round is created by this local projection.
References must already have been acquired and shown exactly in the source
investigation context; summaries/indices cannot become new source evidence.
This does not implement model-generated report corrections or semantic review.

Report facts are *source-field observations*: an exact scalar, JSON pointer,
source scope and Evidence reference whose persisted field extraction is
independently recomputed. The model's prose remains in `claim_proposals` with
`not_reviewed`; a field-check pass is never semantic entailment or causality.
Hypotheses retain their complete support/counter links, unverified premises and
next validation. Link states distinguish pending, support-only, counter-only
and mixed evidence; none is a confirmed root cause. Candidate conflicts remain
unresolved. The report includes exact original citations, unresolved questions,
scope, source revision/snapshot hash and non-removable uncertainty statements.

The generator and validator are separate modules. The validator checks schema,
task/snapshot/revision, full citation membership, hashes and locators, fact-field
relations, all proposal coverage, support/counter roles, premises, next checks,
conflicts, gaps and uncertainty. It never consults an answer fixture or model
judge. Without independent semantic review, conclusion kind is either
`insufficient_evidence` or `undetermined`. Both map to
`completed/insufficient_evidence`; `confirmed_root_causes` must be empty.
`root_cause_supported` is unavailable. This is not PRD AC-09/13 semantic quality
acceptance or a successful first-case causal investigation.

`FinalReportRepository.generate` stages the system projection.
`stage` accepts bounded safe JSON as an untrusted candidate, without authority
to finish a task. A candidate may be schema-invalid so its rejection can be
audited. `submit` validates using a read snapshot, then rechecks the immutable
source graph under the writer transaction and the original lifecycle guard.
Bad reports create immutable validation records with stable reason codes and
leave the task running/not_concluded. One local report correction is permitted:
at most two distinct candidates per task, and the first must have been rejected
before a second is staged. Repeated candidates do not consume another slot.
This phase supports correcting reports, not reopening the immutable stopping
snapshot or restoring rounds/budgets. If both candidates fail, the task remains
explicitly rejected until cancellation or its original deadline; no report or
insufficient result is fabricated to hide the rejection.

A passing submission atomically writes the successful validation, accepted
`reports` row, candidate/revision/snapshot association, completed task outcome,
terminal checkpoint, draining slot, events and command receipt. Existing
attempt/token/cost ledgers are not rewritten. No pending model/tool operation
or unconfirmed tool cleanup may be hidden by completion. Cost uncertainty
remains in the original ledger.

Candidate persistence is a separate recoverable transaction. Stable hashes,
unique constraints and command receipts allow its reuse after restart. Commit
uncertainty is reconciled by command_id; it does not authorize a new model call
or replacement report. Recovery verifies accepted payloads and associations;
it does not call the generator. Cancel/deadline checks run at acceptance; a
prior cancel wins, while a committed terminal cannot be overwritten. Only the
existing lifecycle cleanup proof can release the draining slot.

Threat boundary remains the existing reviewed snapshots and trusted application
process. It is not a proof that logs reflect reality, a general privacy filter,
an independent natural-language judge or a complete OS sandbox.

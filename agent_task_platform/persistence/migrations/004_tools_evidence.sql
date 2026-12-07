CREATE UNIQUE INDEX task_project_identity ON tasks(project_id,task_id);
CREATE TABLE snapshots (
    snapshot_id TEXT PRIMARY KEY,
    project_id TEXT NOT NULL REFERENCES projects(project_id),
    root_ref TEXT NOT NULL, manifest_hash TEXT NOT NULL, manifest_json TEXT NOT NULL,
    UNIQUE(project_id,snapshot_id)
);
CREATE TRIGGER snapshot_frozen BEFORE UPDATE ON snapshots BEGIN SELECT RAISE(ABORT,'immutable snapshot'); END;
CREATE TRIGGER snapshot_no_delete BEFORE DELETE ON snapshots BEGIN SELECT RAISE(ABORT,'immutable snapshot'); END;
CREATE TABLE task_tool_policy (
    task_id TEXT PRIMARY KEY REFERENCES tasks(task_id),
    project_id TEXT NOT NULL, snapshot_id TEXT NOT NULL,
    tool_limit INTEGER NOT NULL CHECK(tool_limit BETWEEN 0 AND 12),
    FOREIGN KEY(project_id,snapshot_id) REFERENCES snapshots(project_id,snapshot_id),
    FOREIGN KEY(project_id,task_id) REFERENCES tasks(project_id,task_id)
);
CREATE TRIGGER tool_policy_frozen BEFORE UPDATE ON task_tool_policy BEGIN SELECT RAISE(ABORT,'immutable tool policy'); END;
CREATE TABLE tool_batches (
    decision_id TEXT PRIMARY KEY,
    task_id TEXT NOT NULL, plan_version INTEGER NOT NULL, step_label TEXT NOT NULL,
    FOREIGN KEY(task_id,decision_id) REFERENCES runtime_decisions(task_id,decision_id),
    FOREIGN KEY(task_id,plan_version) REFERENCES plans(task_id,plan_version),
    UNIQUE(task_id,decision_id), UNIQUE(task_id,plan_version,step_label)
);
CREATE TABLE tool_actions (
    action_id TEXT PRIMARY KEY,
    task_id TEXT NOT NULL, decision_id TEXT NOT NULL,
    action_index INTEGER NOT NULL CHECK(action_index BETWEEN 0 AND 2),
    tool_name TEXT NOT NULL, tool_version TEXT NOT NULL,
    args_json TEXT NOT NULL, request_hash TEXT NOT NULL,
    state TEXT NOT NULL CHECK(state IN('pending','completed','failed')),
    next_eligible_at INTEGER, output_attempt_id TEXT,
    UNIQUE(decision_id,action_index), UNIQUE(task_id,action_id),
    FOREIGN KEY(task_id,decision_id) REFERENCES tool_batches(task_id,decision_id),
    FOREIGN KEY(task_id,action_id,output_attempt_id) REFERENCES tool_attempts(task_id,action_id,attempt_id) DEFERRABLE INITIALLY DEFERRED
);
CREATE TABLE tool_attempts (
    attempt_id TEXT PRIMARY KEY, invocation_id TEXT NOT NULL UNIQUE,
    task_id TEXT NOT NULL, action_id TEXT NOT NULL,
    attempt_no INTEGER NOT NULL CHECK(attempt_no BETWEEN 1 AND 3),
    origin_epoch TEXT NOT NULL, started_at INTEGER NOT NULL,
    deadline_at INTEGER NOT NULL, end_monotonic INTEGER NOT NULL,
    dispatch_state TEXT NOT NULL CHECK(dispatch_state IN('reserved','intent','unknown')),
    dispatch_epoch TEXT,
    execution_state TEXT NOT NULL CHECK(execution_state IN('pending','succeeded','failed','interrupted','not_sent')),
    result_json TEXT, result_hash TEXT, error_code TEXT,
    cleanup_state TEXT NOT NULL CHECK(cleanup_state IN('unstarted','pending','confirmed')),
    finished_at INTEGER,
    UNIQUE(action_id,attempt_no), UNIQUE(task_id,attempt_id), UNIQUE(task_id,action_id,attempt_id),
    FOREIGN KEY(task_id,action_id) REFERENCES tool_actions(task_id,action_id),
    CHECK(deadline_at>started_at)
);
CREATE UNIQUE INDEX tool_one_inflight ON tool_attempts(task_id) WHERE execution_state='pending';
CREATE TABLE tool_processes (
    attempt_id TEXT PRIMARY KEY REFERENCES tool_attempts(attempt_id),
    identity_json TEXT NOT NULL, nonce TEXT NOT NULL,
    cleanup_proof_json TEXT
);
CREATE TABLE tool_budget_ledger (
    attempt_id TEXT PRIMARY KEY,
    task_id TEXT NOT NULL, command_id TEXT NOT NULL REFERENCES command_results(command_id) DEFERRABLE INITIALLY DEFERRED,
    amount INTEGER NOT NULL CHECK(amount=1),
    FOREIGN KEY(task_id,attempt_id) REFERENCES tool_attempts(task_id,attempt_id)
);
CREATE TRIGGER tool_ledger_frozen BEFORE UPDATE ON tool_budget_ledger BEGIN SELECT RAISE(ABORT,'immutable tool count'); END;
CREATE TRIGGER tool_ledger_no_delete BEFORE DELETE ON tool_budget_ledger BEGIN SELECT RAISE(ABORT,'immutable tool count'); END;
CREATE TABLE evidence (
    evidence_id TEXT PRIMARY KEY,
    project_id TEXT NOT NULL, snapshot_id TEXT NOT NULL,
    source_path TEXT NOT NULL, source_kind TEXT NOT NULL,
    source_hash TEXT NOT NULL, view_hash TEXT NOT NULL,
    start_line INTEGER NOT NULL CHECK(start_line>=1), end_line INTEGER NOT NULL,
    start_byte INTEGER NOT NULL CHECK(start_byte>=0), end_byte INTEGER NOT NULL,
    content TEXT NOT NULL, policy_version TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    FOREIGN KEY(project_id,snapshot_id) REFERENCES snapshots(project_id,snapshot_id),
    CHECK(end_line=start_line AND end_byte>=start_byte)
);
CREATE TABLE task_evidence (
    task_id TEXT NOT NULL, evidence_id TEXT NOT NULL REFERENCES evidence(evidence_id),
    tool_attempt_id TEXT NOT NULL, acquired_at INTEGER NOT NULL,
    PRIMARY KEY(task_id,evidence_id),
    FOREIGN KEY(task_id,tool_attempt_id) REFERENCES tool_attempts(task_id,attempt_id)
);
CREATE TABLE context_evidence (
    task_id TEXT NOT NULL, context_version INTEGER NOT NULL,
    evidence_id TEXT NOT NULL, visibility TEXT NOT NULL CHECK(visibility='full_excerpt'),
    view_hash TEXT NOT NULL,
    PRIMARY KEY(task_id,context_version,evidence_id),
    FOREIGN KEY(task_id,context_version) REFERENCES contexts(task_id,context_version),
    FOREIGN KEY(task_id,evidence_id) REFERENCES task_evidence(task_id,evidence_id)
);
CREATE TRIGGER evidence_frozen BEFORE UPDATE ON evidence BEGIN SELECT RAISE(ABORT,'immutable evidence'); END;
CREATE TRIGGER evidence_no_delete BEFORE DELETE ON evidence BEGIN SELECT RAISE(ABORT,'immutable evidence'); END;
CREATE TRIGGER acquisition_frozen BEFORE UPDATE ON task_evidence BEGIN SELECT RAISE(ABORT,'immutable acquisition'); END;
CREATE TRIGGER acquisition_no_delete BEFORE DELETE ON task_evidence BEGIN SELECT RAISE(ABORT,'immutable acquisition'); END;
CREATE TRIGGER context_evidence_frozen BEFORE UPDATE ON context_evidence BEGIN SELECT RAISE(ABORT,'immutable visibility'); END;
CREATE TRIGGER context_evidence_no_delete BEFORE DELETE ON context_evidence BEGIN SELECT RAISE(ABORT,'immutable visibility'); END;
CREATE TRIGGER tool_action_identity_frozen BEFORE UPDATE OF task_id,decision_id,action_index,tool_name,tool_version,args_json,request_hash ON tool_actions
BEGIN SELECT RAISE(ABORT,'immutable tool action identity'); END;
CREATE TRIGGER tool_attempt_identity_frozen BEFORE UPDATE OF invocation_id,task_id,action_id,attempt_no,origin_epoch,started_at,deadline_at,end_monotonic ON tool_attempts
BEGIN SELECT RAISE(ABORT,'immutable tool attempt identity'); END;
CREATE TRIGGER tool_attempt_result_frozen BEFORE UPDATE OF result_json,result_hash,error_code ON tool_attempts WHEN OLD.result_json IS NOT NULL
BEGIN SELECT RAISE(ABORT,'immutable tool result'); END;
CREATE TRIGGER tool_process_identity_frozen BEFORE UPDATE OF identity_json,nonce ON tool_processes
BEGIN SELECT RAISE(ABORT,'immutable process identity'); END;
CREATE TRIGGER evidence_acquisition_guard BEFORE INSERT ON task_evidence
WHEN NOT EXISTS(SELECT 1 FROM evidence e JOIN task_tool_policy p ON p.project_id=e.project_id AND p.snapshot_id=e.snapshot_id
 JOIN tool_attempts a ON a.task_id=p.task_id WHERE p.task_id=NEW.task_id AND e.evidence_id=NEW.evidence_id
 AND a.attempt_id=NEW.tool_attempt_id AND a.execution_state='succeeded' AND a.cleanup_state='confirmed')
BEGIN SELECT RAISE(ABORT,'invalid evidence acquisition provenance'); END;
CREATE TRIGGER visibility_guard BEFORE INSERT ON context_evidence
WHEN NOT EXISTS(SELECT 1 FROM evidence e WHERE e.evidence_id=NEW.evidence_id AND e.view_hash=NEW.view_hash)
BEGIN SELECT RAISE(ABORT,'invalid evidence visibility hash'); END;
CREATE TABLE tool_rejections (
    invocation_id TEXT PRIMARY KEY,
    task_id TEXT NOT NULL, decision_id TEXT NOT NULL, action_index INTEGER NOT NULL,
    tool_name TEXT NOT NULL, state TEXT NOT NULL CHECK(state='rejected'), error_code TEXT NOT NULL,
    FOREIGN KEY(task_id,decision_id) REFERENCES runtime_decisions(task_id,decision_id),
    UNIQUE(decision_id,action_index)
);
CREATE TRIGGER tool_rejection_frozen BEFORE UPDATE ON tool_rejections BEGIN SELECT RAISE(ABORT,'immutable rejection'); END;

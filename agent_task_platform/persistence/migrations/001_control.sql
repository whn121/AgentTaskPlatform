CREATE TABLE schema_version (
    version INTEGER PRIMARY KEY, migration_hash TEXT NOT NULL, applied_at INTEGER NOT NULL
);
CREATE TABLE projects (
    project_id TEXT PRIMARY KEY NOT NULL, policy_version TEXT NOT NULL,
    enabled INTEGER NOT NULL CHECK(enabled IN(0,1))
);
CREATE TABLE tasks (
    created_seq INTEGER PRIMARY KEY AUTOINCREMENT,
    task_id TEXT NOT NULL UNIQUE,
    project_id TEXT NOT NULL REFERENCES projects(project_id),
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    execution_status TEXT NOT NULL CHECK(execution_status IN
        ('queued','running','completed','failed','cancelled','timed_out')),
    investigation_outcome TEXT NOT NULL DEFAULT 'not_concluded' CHECK(investigation_outcome IN
        ('not_concluded','root_cause_supported','insufficient_evidence')),
    task_version INTEGER NOT NULL DEFAULT 0 CHECK(task_version>=0),
    checkpoint_revision INTEGER NOT NULL DEFAULT 0 CHECK(checkpoint_revision>=0),
    event_seq INTEGER NOT NULL DEFAULT 0 CHECK(event_seq>=0),
    rounds_used INTEGER NOT NULL DEFAULT 0 CHECK(rounds_used BETWEEN 0 AND 8),
    accepted_at INTEGER NOT NULL, deadline_at INTEGER NOT NULL CHECK(deadline_at>accepted_at),
    accepted_monotonic INTEGER NOT NULL, accepted_epoch TEXT NOT NULL,
    last_seen_utc INTEGER NOT NULL,
    cancel_requested_at INTEGER, cancel_seq INTEGER, finished_at INTEGER,
    error_code TEXT, outcome_reason TEXT,
    parent_task_id TEXT REFERENCES tasks(task_id),
    UNIQUE(project_id,idempotency_key),
    CHECK((execution_status='completed' AND investigation_outcome!='not_concluded') OR
          (execution_status!='completed' AND investigation_outcome='not_concluded')),
    CHECK((execution_status IN('queued','running') AND finished_at IS NULL) OR
          (execution_status NOT IN('queued','running') AND finished_at IS NOT NULL))
);
CREATE INDEX tasks_queue ON tasks(execution_status,created_seq);
CREATE INDEX tasks_deadline ON tasks(deadline_at);
CREATE INDEX tasks_project ON tasks(project_id);
CREATE TABLE task_inputs (
    task_id TEXT PRIMARY KEY REFERENCES tasks(task_id),
    input_json TEXT NOT NULL, profile_version TEXT NOT NULL, input_hash TEXT NOT NULL
);
CREATE TABLE execution_slots (
    slot_id INTEGER PRIMARY KEY CHECK(slot_id IN(0,1)),
    owner_task_id TEXT UNIQUE REFERENCES tasks(task_id),
    state TEXT NOT NULL CHECK(state IN('free','active','draining')),
    slot_version INTEGER NOT NULL DEFAULT 0,
    executor_epoch TEXT, cleanup_proof_json TEXT,
    CHECK((state='free' AND owner_task_id IS NULL AND executor_epoch IS NULL) OR
          (state!='free' AND owner_task_id IS NOT NULL AND executor_epoch IS NOT NULL))
);
INSERT INTO execution_slots(slot_id,state) VALUES(0,'free'),(1,'free');
CREATE TABLE command_results (
    committed_seq INTEGER PRIMARY KEY AUTOINCREMENT,
    command_id TEXT NOT NULL UNIQUE, input_hash TEXT NOT NULL, command_type TEXT NOT NULL,
    result_json TEXT NOT NULL, committed_at INTEGER NOT NULL
);
CREATE TABLE plans (
    task_id TEXT NOT NULL REFERENCES tasks(task_id), plan_version INTEGER NOT NULL,
    decision_id TEXT NOT NULL, body_json TEXT NOT NULL, schema_version INTEGER NOT NULL,
    PRIMARY KEY(task_id,plan_version)
);
CREATE TABLE steps (
    step_id TEXT PRIMARY KEY, task_id TEXT NOT NULL REFERENCES tasks(task_id),
    logical_action_id TEXT NOT NULL, phase TEXT NOT NULL,
    status TEXT NOT NULL CHECK(status IN('pending','committed','failed')),
    format_correction_used INTEGER NOT NULL DEFAULT 0 CHECK(format_correction_used IN(0,1)),
    next_eligible_at INTEGER, output_ref TEXT,
    UNIQUE(task_id,logical_action_id), UNIQUE(task_id,step_id)
);
CREATE TABLE contexts (
    task_id TEXT NOT NULL REFERENCES tasks(task_id), context_version INTEGER NOT NULL,
    request_hash TEXT NOT NULL, context_hash TEXT NOT NULL, counter_version TEXT NOT NULL,
    input_tokens INTEGER NOT NULL, input_bytes INTEGER NOT NULL,
    compaction_json TEXT NOT NULL DEFAULT '{}', visibility_json TEXT NOT NULL DEFAULT '[]',
    PRIMARY KEY(task_id,context_version)
);
CREATE TABLE attempts (
    attempt_id TEXT PRIMARY KEY, task_id TEXT NOT NULL REFERENCES tasks(task_id),
    step_id TEXT NOT NULL, attempt_no INTEGER NOT NULL CHECK(attempt_no BETWEEN 1 AND 3),
    kind TEXT NOT NULL DEFAULT 'model' CHECK(kind='model'),
    profile_version TEXT NOT NULL, request_hash TEXT NOT NULL, context_version INTEGER NOT NULL,
    dispatch_state TEXT NOT NULL CHECK(dispatch_state IN('reserved','intent','unknown','not_sent')),
    dispatch_epoch TEXT, dispatch_nonce TEXT,
    completion_state TEXT NOT NULL DEFAULT 'pending' CHECK(completion_state IN('pending','returned','interrupted','not_sent')),
    error_code TEXT, result_json TEXT, provider_usage_json TEXT,
    started_at INTEGER NOT NULL, finished_at INTEGER,
    UNIQUE(step_id,attempt_no), UNIQUE(task_id,attempt_id),
    FOREIGN KEY(task_id,step_id) REFERENCES steps(task_id,step_id),
    FOREIGN KEY(task_id,context_version) REFERENCES contexts(task_id,context_version)
);
CREATE INDEX attempts_pending ON attempts(task_id,completion_state);
CREATE TABLE budget_balances (
    task_id TEXT NOT NULL REFERENCES tasks(task_id), resource TEXT NOT NULL,
    currency TEXT NOT NULL, limit_amount INTEGER CHECK(limit_amount>=0),
    settled_amount INTEGER NOT NULL DEFAULT 0 CHECK(settled_amount>=0),
    outstanding_reserved INTEGER NOT NULL DEFAULT 0 CHECK(outstanding_reserved>=0),
    breached INTEGER NOT NULL DEFAULT 0 CHECK(breached IN(0,1)),
    balance_version INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY(task_id,resource),
    CHECK(resource IN('model_attempts','input_tokens','output_tokens','input_bytes','output_bytes','cost_nano_usd')),
    CHECK((resource='cost_nano_usd' AND currency='USD') OR (resource!='cost_nano_usd' AND currency='N/A'))
);
CREATE TABLE attempt_resources (
    attempt_id TEXT NOT NULL REFERENCES attempts(attempt_id),
    resource TEXT NOT NULL, reserved_amount INTEGER CHECK(reserved_amount>=0),
    actual_amount INTEGER CHECK(actual_amount>=0),
    state TEXT NOT NULL CHECK(state IN('reserved','unknown','settled','released')),
    revision INTEGER NOT NULL DEFAULT 0 CHECK(revision>=0), price_version TEXT,
    PRIMARY KEY(attempt_id,resource),
    CHECK((state IN('reserved','unknown') AND actual_amount IS NULL) OR
          (state='settled' AND actual_amount IS NOT NULL) OR
          (state='released' AND actual_amount=0)),
    CHECK(reserved_amount IS NOT NULL OR resource='cost_nano_usd')
);
CREATE TABLE budget_ledger (
    entry_id INTEGER PRIMARY KEY AUTOINCREMENT,
    command_id TEXT NOT NULL REFERENCES command_results(command_id) DEFERRABLE INITIALLY DEFERRED,
    task_id TEXT NOT NULL, attempt_id TEXT NOT NULL, resource TEXT NOT NULL,
    settlement_key TEXT NOT NULL, input_hash TEXT NOT NULL,
    op TEXT NOT NULL CHECK(op IN('reserve','settle','release','unknown','correction')),
    reserve_delta INTEGER NOT NULL, settled_delta INTEGER NOT NULL,
    known_state TEXT NOT NULL, price_version TEXT, correction_of INTEGER REFERENCES budget_ledger(entry_id),
    created_at INTEGER NOT NULL,
    UNIQUE(attempt_id,resource,settlement_key),
    FOREIGN KEY(task_id,attempt_id) REFERENCES attempts(task_id,attempt_id),
    FOREIGN KEY(task_id,resource) REFERENCES budget_balances(task_id,resource)
);
CREATE INDEX ledger_task ON budget_ledger(task_id,resource);
CREATE TABLE checkpoints (
    task_id TEXT NOT NULL REFERENCES tasks(task_id), revision INTEGER NOT NULL,
    phase TEXT NOT NULL, next_logical_action TEXT, rounds_used INTEGER NOT NULL,
    active_attempt_id TEXT REFERENCES attempts(attempt_id), context_version INTEGER,
    payload_json TEXT NOT NULL DEFAULT '{}',
    PRIMARY KEY(task_id,revision)
);
CREATE TABLE reports (
    task_id TEXT NOT NULL REFERENCES tasks(task_id), report_version INTEGER NOT NULL,
    context_version INTEGER, disposition TEXT NOT NULL CHECK(disposition IN('proposal','accepted','rejected')),
    outcome TEXT NOT NULL, body_json TEXT NOT NULL, validation_json TEXT NOT NULL,
    render_hash TEXT NOT NULL, PRIMARY KEY(task_id,report_version)
);
CREATE TABLE events (
    task_id TEXT NOT NULL REFERENCES tasks(task_id), seq INTEGER NOT NULL,
    attempt_id TEXT REFERENCES attempts(attempt_id), event_type TEXT NOT NULL,
    utc_us INTEGER NOT NULL, monotonic_us INTEGER NOT NULL, epoch TEXT NOT NULL,
    payload_json TEXT NOT NULL, PRIMARY KEY(task_id,seq)
);
CREATE INDEX events_attempt ON events(attempt_id);
CREATE TRIGGER immutable_inputs BEFORE UPDATE ON task_inputs BEGIN SELECT RAISE(ABORT,'immutable input'); END;
CREATE TRIGGER immutable_context BEFORE UPDATE ON contexts BEGIN SELECT RAISE(ABORT,'immutable context'); END;
CREATE TRIGGER immutable_ledger_update BEFORE UPDATE ON budget_ledger BEGIN SELECT RAISE(ABORT,'append-only ledger'); END;
CREATE TRIGGER immutable_ledger_delete BEFORE DELETE ON budget_ledger BEGIN SELECT RAISE(ABORT,'append-only ledger'); END;
CREATE TRIGGER immutable_terminal BEFORE UPDATE OF execution_status,investigation_outcome,finished_at ON tasks
WHEN OLD.execution_status NOT IN('queued','running') AND
 (NEW.execution_status!=OLD.execution_status OR NEW.investigation_outcome!=OLD.investigation_outcome OR NEW.finished_at IS NOT OLD.finished_at)
BEGIN SELECT RAISE(ABORT,'immutable terminal'); END;

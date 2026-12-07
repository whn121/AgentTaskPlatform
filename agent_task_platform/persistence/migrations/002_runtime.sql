CREATE TABLE runtime_configs (
    task_id TEXT PRIMARY KEY REFERENCES tasks(task_id),
    config_ref TEXT NOT NULL UNIQUE,
    config_hash TEXT NOT NULL,
    body_json TEXT NOT NULL,
    anchor_epoch TEXT NOT NULL, anchor_utc_us INTEGER NOT NULL,
    anchor_monotonic_us INTEGER NOT NULL, task_end_monotonic_us INTEGER NOT NULL
);
CREATE TABLE runtime_rounds (
    task_id TEXT NOT NULL REFERENCES tasks(task_id),
    round_seq INTEGER NOT NULL CHECK(round_seq BETWEEN 1 AND 8),
    round_id TEXT NOT NULL UNIQUE,
    step_id TEXT NOT NULL UNIQUE,
    parent_decision_id TEXT UNIQUE,
    state TEXT NOT NULL CHECK(state IN('open','accepted','rejected','aborted')),
    input_revision INTEGER NOT NULL DEFAULT 0 CHECK(input_revision IN(0,1)),
    candidate_attempt_id TEXT,
    PRIMARY KEY(task_id,round_seq),
    UNIQUE(task_id,round_id),
    FOREIGN KEY(task_id,step_id) REFERENCES steps(task_id,step_id),
    FOREIGN KEY(task_id,round_seq,candidate_attempt_id) REFERENCES runtime_invocations(task_id,round_seq,attempt_id) DEFERRABLE INITIALLY DEFERRED,
    FOREIGN KEY(task_id,parent_decision_id) REFERENCES runtime_decisions(task_id,decision_id)
);
CREATE UNIQUE INDEX runtime_one_open_round ON runtime_rounds(task_id) WHERE state='open';
CREATE TABLE runtime_invocations (
    invocation_id TEXT PRIMARY KEY,
    task_id TEXT NOT NULL,
    round_seq INTEGER NOT NULL,
    attempt_id TEXT NOT NULL UNIQUE,
    context_version INTEGER NOT NULL,
    input_revision INTEGER NOT NULL CHECK(input_revision IN(0,1)),
    request_json TEXT NOT NULL, request_hash TEXT NOT NULL, context_hash TEXT NOT NULL,
    counter_fingerprint TEXT NOT NULL,
    started_at_us INTEGER NOT NULL, deadline_at_us INTEGER NOT NULL,
    origin_epoch TEXT NOT NULL, deadline_monotonic_us INTEGER NOT NULL,
    UNIQUE(task_id,attempt_id),
    UNIQUE(task_id,round_seq,attempt_id),
    UNIQUE(task_id,round_seq,attempt_id,context_version),
    FOREIGN KEY(task_id,round_seq) REFERENCES runtime_rounds(task_id,round_seq),
    FOREIGN KEY(task_id,attempt_id) REFERENCES attempts(task_id,attempt_id),
    FOREIGN KEY(task_id,context_version) REFERENCES contexts(task_id,context_version),
    CHECK(deadline_at_us>started_at_us)
);
CREATE TABLE runtime_results (
    result_id TEXT PRIMARY KEY,
    task_id TEXT NOT NULL, attempt_id TEXT NOT NULL UNIQUE,
    payload_hash TEXT NOT NULL, result_state TEXT NOT NULL CHECK(result_state IN('returned','unknown')),
    result_json TEXT NOT NULL,
    decision_eligible INTEGER NOT NULL CHECK(decision_eligible IN(0,1)),
    FOREIGN KEY(task_id,attempt_id) REFERENCES runtime_invocations(task_id,attempt_id),
    UNIQUE(task_id,result_id),
    UNIQUE(task_id,result_id,attempt_id)
);
CREATE TABLE runtime_decisions (
    decision_id TEXT PRIMARY KEY,
    task_id TEXT NOT NULL, round_seq INTEGER NOT NULL,
    attempt_id TEXT NOT NULL UNIQUE, context_version INTEGER NOT NULL,
    result_id TEXT NOT NULL, response_hash TEXT NOT NULL,
    validator_version TEXT NOT NULL,
    disposition TEXT NOT NULL CHECK(disposition IN('accepted','syntax_rejected','rejected','stale')),
    kind TEXT, error_code TEXT, payload_json TEXT NOT NULL,
    UNIQUE(task_id,decision_id),
    FOREIGN KEY(task_id,round_seq) REFERENCES runtime_rounds(task_id,round_seq),
    FOREIGN KEY(task_id,round_seq,attempt_id,context_version) REFERENCES runtime_invocations(task_id,round_seq,attempt_id,context_version),
    FOREIGN KEY(task_id,result_id,attempt_id) REFERENCES runtime_results(task_id,result_id,attempt_id),
    FOREIGN KEY(task_id,context_version) REFERENCES contexts(task_id,context_version)
);
CREATE UNIQUE INDEX runtime_one_accepted_decision ON runtime_decisions(task_id,round_seq) WHERE disposition='accepted';
CREATE TRIGGER runtime_config_frozen BEFORE UPDATE OF config_ref,config_hash,body_json ON runtime_configs
BEGIN SELECT RAISE(ABORT,'immutable runtime config'); END;
CREATE TRIGGER runtime_invocation_frozen BEFORE UPDATE ON runtime_invocations
BEGIN SELECT RAISE(ABORT,'immutable runtime invocation'); END;
CREATE TRIGGER runtime_result_frozen BEFORE UPDATE ON runtime_results
BEGIN SELECT RAISE(ABORT,'immutable runtime result'); END;
CREATE TRIGGER runtime_decision_frozen BEFORE UPDATE ON runtime_decisions
BEGIN SELECT RAISE(ABORT,'immutable runtime decision'); END;
CREATE TRIGGER runtime_invocation_association BEFORE INSERT ON runtime_invocations
WHEN NOT EXISTS(SELECT 1 FROM attempts a JOIN runtime_rounds r ON a.task_id=r.task_id AND a.step_id=r.step_id
 WHERE a.attempt_id=NEW.attempt_id AND a.task_id=NEW.task_id AND a.context_version=NEW.context_version AND r.round_seq=NEW.round_seq)
BEGIN SELECT RAISE(ABORT,'invalid runtime attempt association'); END;
CREATE TRIGGER runtime_result_no_delete BEFORE DELETE ON runtime_results
BEGIN SELECT RAISE(ABORT,'append-only runtime result'); END;
CREATE TRIGGER runtime_decision_no_delete BEFORE DELETE ON runtime_decisions
BEGIN SELECT RAISE(ABORT,'append-only runtime decision'); END;
CREATE TRIGGER runtime_invocation_no_delete BEFORE DELETE ON runtime_invocations
BEGIN SELECT RAISE(ABORT,'immutable runtime invocation'); END;
CREATE TRIGGER runtime_checkpoint_frozen BEFORE UPDATE ON checkpoints
WHEN json_extract(OLD.payload_json,'$.schema_version') IS NOT NULL
BEGIN SELECT RAISE(ABORT,'immutable runtime checkpoint'); END;
CREATE TRIGGER runtime_checkpoint_no_delete BEFORE DELETE ON checkpoints
WHEN json_extract(OLD.payload_json,'$.schema_version') IS NOT NULL
BEGIN SELECT RAISE(ABORT,'immutable runtime checkpoint'); END;

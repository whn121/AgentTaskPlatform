CREATE TABLE runtime_continuations (
    intent_id TEXT PRIMARY KEY,
    task_id TEXT NOT NULL,
    round_seq INTEGER NOT NULL,
    source_attempt_id TEXT NOT NULL UNIQUE,
    kind TEXT NOT NULL CHECK(kind IN('retry','correction')),
    input_revision INTEGER NOT NULL CHECK(input_revision IN(0,1)),
    request_json TEXT NOT NULL,
    context_hash TEXT NOT NULL,
    next_eligible_at_us INTEGER NOT NULL,
    reason TEXT NOT NULL,
    FOREIGN KEY(task_id,round_seq,source_attempt_id) REFERENCES runtime_invocations(task_id,round_seq,attempt_id)
);
CREATE UNIQUE INDEX runtime_one_correction ON runtime_continuations(task_id,round_seq) WHERE kind='correction';
CREATE TRIGGER runtime_continuation_frozen BEFORE UPDATE ON runtime_continuations
BEGIN SELECT RAISE(ABORT,'immutable runtime continuation'); END;
CREATE TRIGGER runtime_continuation_no_delete BEFORE DELETE ON runtime_continuations
BEGIN SELECT RAISE(ABORT,'append-only runtime continuation'); END;

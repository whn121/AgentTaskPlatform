CREATE TABLE investigation_execution (
    task_id TEXT PRIMARY KEY REFERENCES investigation_tasks(task_id),
    version TEXT NOT NULL CHECK(version='investigation-loop-v1')
);
CREATE TABLE investigation_execution_revisions (
    task_id TEXT NOT NULL, revision INTEGER NOT NULL CHECK(revision>0),
    decision_id TEXT NOT NULL, payload_json TEXT NOT NULL CHECK(json_valid(payload_json)),
    payload_hash TEXT NOT NULL CHECK(length(payload_hash)=64),
    PRIMARY KEY(task_id,revision), UNIQUE(task_id,decision_id),
    FOREIGN KEY(task_id) REFERENCES investigation_execution(task_id),
    FOREIGN KEY(task_id,revision) REFERENCES investigation_revisions(task_id,revision),
    FOREIGN KEY(task_id,decision_id) REFERENCES runtime_decisions(task_id,decision_id)
);
CREATE TABLE investigation_action_keys (
    task_id TEXT NOT NULL, action_key TEXT NOT NULL,
    action_id TEXT NOT NULL, definition_json TEXT NOT NULL CHECK(json_valid(definition_json)),
    PRIMARY KEY(task_id,action_key),
    FOREIGN KEY(task_id) REFERENCES investigation_execution(task_id),
    FOREIGN KEY(task_id,action_id) REFERENCES tool_actions(task_id,action_id)
);
CREATE TABLE investigation_report_snapshots (
    task_id TEXT PRIMARY KEY, revision INTEGER NOT NULL, decision_id TEXT NOT NULL,
    reason TEXT NOT NULL CHECK(reason IN('evidence_exhausted','verification_ready')),
    payload_json TEXT NOT NULL CHECK(json_valid(payload_json)), payload_hash TEXT NOT NULL CHECK(length(payload_hash)=64),
    FOREIGN KEY(task_id,revision) REFERENCES investigation_execution_revisions(task_id,revision),
    FOREIGN KEY(task_id,decision_id) REFERENCES investigation_execution_revisions(task_id,decision_id)
);
CREATE TRIGGER investigation_execution_opt_in BEFORE INSERT ON investigation_execution
WHEN NOT EXISTS(SELECT 1 FROM runtime_configs c JOIN tasks t USING(task_id)
 WHERE c.task_id=NEW.task_id AND t.rounds_used=0 AND json_extract(c.body_json,'$.investigation_execution')='investigation-loop-v1')
BEGIN SELECT RAISE(ABORT,'execution requires fresh explicit opt-in'); END;
CREATE TRIGGER investigation_execution_no_update BEFORE UPDATE ON investigation_execution
BEGIN SELECT RAISE(ABORT,'immutable investigation execution record'); END;
CREATE TRIGGER investigation_execution_no_delete BEFORE DELETE ON investigation_execution
BEGIN SELECT RAISE(ABORT,'immutable investigation execution record'); END;
CREATE TRIGGER investigation_execution_revisions_no_update BEFORE UPDATE ON investigation_execution_revisions
BEGIN SELECT RAISE(ABORT,'immutable investigation execution record'); END;
CREATE TRIGGER investigation_execution_revisions_no_delete BEFORE DELETE ON investigation_execution_revisions
BEGIN SELECT RAISE(ABORT,'immutable investigation execution record'); END;
CREATE TRIGGER investigation_action_keys_no_update BEFORE UPDATE ON investigation_action_keys
BEGIN SELECT RAISE(ABORT,'immutable investigation execution record'); END;
CREATE TRIGGER investigation_action_keys_no_delete BEFORE DELETE ON investigation_action_keys
BEGIN SELECT RAISE(ABORT,'immutable investigation execution record'); END;
CREATE TRIGGER investigation_report_snapshots_no_update BEFORE UPDATE ON investigation_report_snapshots
BEGIN SELECT RAISE(ABORT,'immutable investigation execution record'); END;
CREATE TRIGGER investigation_report_snapshots_no_delete BEFORE DELETE ON investigation_report_snapshots
BEGIN SELECT RAISE(ABORT,'immutable investigation execution record'); END;

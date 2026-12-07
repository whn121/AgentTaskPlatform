CREATE TABLE final_report_policies (
    task_id TEXT PRIMARY KEY REFERENCES investigation_execution(task_id),
    version TEXT NOT NULL CHECK(version='final-report-gate-v1'),
    max_candidates INTEGER NOT NULL CHECK(max_candidates=2)
);
CREATE TABLE final_report_candidates (
    candidate_id TEXT PRIMARY KEY CHECK(length(candidate_id)=64), task_id TEXT NOT NULL,
    candidate_no INTEGER NOT NULL CHECK(candidate_no BETWEEN 1 AND 2), investigation_revision INTEGER NOT NULL,
    snapshot_hash TEXT NOT NULL CHECK(length(snapshot_hash)=64),
    payload_json TEXT NOT NULL CHECK(json_valid(payload_json)), payload_hash TEXT NOT NULL CHECK(length(payload_hash)=64),
    generator TEXT NOT NULL CHECK(generator IN('system-projection-v1','untrusted-candidate-v1')),
    command_id TEXT NOT NULL REFERENCES command_results(command_id) DEFERRABLE INITIALLY DEFERRED,
    UNIQUE(task_id,candidate_id), UNIQUE(task_id,candidate_no),
    FOREIGN KEY(task_id) REFERENCES final_report_policies(task_id),
    FOREIGN KEY(task_id,investigation_revision) REFERENCES investigation_execution_revisions(task_id,revision)
);
CREATE TABLE final_report_validations (
    validation_id TEXT PRIMARY KEY CHECK(length(validation_id)=64),task_id TEXT NOT NULL,candidate_id TEXT NOT NULL,
    valid INTEGER NOT NULL CHECK(valid IN(0,1)),reason TEXT,
    payload_json TEXT NOT NULL CHECK(json_valid(payload_json)),payload_hash TEXT NOT NULL CHECK(length(payload_hash)=64),
    command_id TEXT NOT NULL REFERENCES command_results(command_id) DEFERRABLE INITIALLY DEFERRED,
    UNIQUE(task_id,candidate_id),UNIQUE(task_id,validation_id),
    FOREIGN KEY(task_id,candidate_id) REFERENCES final_report_candidates(task_id,candidate_id),
    CHECK((valid=1 AND reason IS NULL) OR (valid=0 AND length(reason)>0))
);
CREATE TABLE final_report_commits (
    task_id TEXT PRIMARY KEY,candidate_id TEXT NOT NULL,validation_id TEXT NOT NULL,report_version INTEGER NOT NULL,
    investigation_revision INTEGER NOT NULL,snapshot_hash TEXT NOT NULL,
    checkpoint_revision INTEGER NOT NULL,
    command_id TEXT NOT NULL REFERENCES command_results(command_id) DEFERRABLE INITIALLY DEFERRED,
    FOREIGN KEY(task_id,candidate_id) REFERENCES final_report_candidates(task_id,candidate_id),
    FOREIGN KEY(task_id,validation_id) REFERENCES final_report_validations(task_id,validation_id),
    FOREIGN KEY(task_id,report_version) REFERENCES reports(task_id,report_version),
    FOREIGN KEY(task_id,investigation_revision) REFERENCES investigation_execution_revisions(task_id,revision),
    FOREIGN KEY(task_id,checkpoint_revision) REFERENCES checkpoints(task_id,revision) DEFERRABLE INITIALLY DEFERRED
);
CREATE UNIQUE INDEX final_gate_one_accepted_report ON reports(task_id)
WHERE disposition='accepted' AND json_extract(validation_json,'$.validator')='final-report-gate-v1';
CREATE TRIGGER final_report_policy_opt_in BEFORE INSERT ON final_report_policies
WHEN NOT EXISTS(SELECT 1 FROM runtime_configs c JOIN tasks t USING(task_id) WHERE c.task_id=NEW.task_id
 AND t.rounds_used=0 AND json_extract(c.body_json,'$.final_report_gate')='final-report-gate-v1')
BEGIN SELECT RAISE(ABORT,'final gate requires fresh explicit opt-in'); END;
CREATE TRIGGER final_report_validation_candidate BEFORE INSERT ON final_report_validations
WHEN json_extract(NEW.payload_json,'$.candidate_id')!=NEW.candidate_id
 OR json_extract(NEW.payload_json,'$.validator')!='final-report-gate-v1'
 OR json_extract(NEW.payload_json,'$.valid')!=NEW.valid
BEGIN SELECT RAISE(ABORT,'invalid report validation identity'); END;
CREATE TRIGGER final_report_commit_guard BEFORE INSERT ON final_report_commits
WHEN NOT EXISTS(SELECT 1 FROM final_report_validations v JOIN final_report_candidates c ON c.task_id=v.task_id AND c.candidate_id=v.candidate_id
 JOIN reports r ON r.task_id=v.task_id AND r.report_version=NEW.report_version
 JOIN investigation_report_snapshots s ON s.task_id=c.task_id AND s.revision=c.investigation_revision
 WHERE v.task_id=NEW.task_id AND v.validation_id=NEW.validation_id AND v.candidate_id=NEW.candidate_id AND v.valid=1
 AND c.investigation_revision=NEW.investigation_revision AND c.snapshot_hash=NEW.snapshot_hash AND s.payload_hash=NEW.snapshot_hash
 AND r.disposition='accepted' AND r.outcome='insufficient_evidence' AND r.body_json=c.payload_json AND r.validation_json=v.payload_json)
BEGIN SELECT RAISE(ABORT,'report commit requires valid matching report and snapshot'); END;
CREATE TRIGGER final_report_no_unguarded_accept BEFORE INSERT ON reports
WHEN NEW.disposition='accepted' AND EXISTS(SELECT 1 FROM final_report_policies p WHERE p.task_id=NEW.task_id)
 AND NOT EXISTS(SELECT 1 FROM final_report_validations v JOIN final_report_candidates c ON c.task_id=v.task_id AND c.candidate_id=v.candidate_id
 WHERE v.task_id=NEW.task_id AND v.valid=1 AND c.payload_json=NEW.body_json AND v.payload_json=NEW.validation_json AND NEW.outcome='insufficient_evidence')
BEGIN SELECT RAISE(ABORT,'report gate validation required'); END;
CREATE TRIGGER final_report_terminal_guard BEFORE UPDATE OF execution_status,investigation_outcome ON tasks
WHEN NEW.execution_status='completed' AND EXISTS(SELECT 1 FROM final_report_policies p WHERE p.task_id=NEW.task_id)
 AND (NEW.investigation_outcome!='insufficient_evidence' OR NOT EXISTS(SELECT 1 FROM final_report_commits c WHERE c.task_id=NEW.task_id))
BEGIN SELECT RAISE(ABORT,'completed report task requires committed gate'); END;
CREATE TRIGGER final_report_policies_no_update BEFORE UPDATE ON final_report_policies
BEGIN SELECT RAISE(ABORT,'immutable report gate record'); END;
CREATE TRIGGER final_report_policies_no_delete BEFORE DELETE ON final_report_policies
BEGIN SELECT RAISE(ABORT,'immutable report gate record'); END;
CREATE TRIGGER final_report_candidates_no_update BEFORE UPDATE ON final_report_candidates
BEGIN SELECT RAISE(ABORT,'immutable report gate record'); END;
CREATE TRIGGER final_report_candidates_no_delete BEFORE DELETE ON final_report_candidates
BEGIN SELECT RAISE(ABORT,'immutable report gate record'); END;
CREATE TRIGGER final_report_validations_no_update BEFORE UPDATE ON final_report_validations
BEGIN SELECT RAISE(ABORT,'immutable report gate record'); END;
CREATE TRIGGER final_report_validations_no_delete BEFORE DELETE ON final_report_validations
BEGIN SELECT RAISE(ABORT,'immutable report gate record'); END;
CREATE TRIGGER final_report_commits_no_update BEFORE UPDATE ON final_report_commits
BEGIN SELECT RAISE(ABORT,'immutable report gate record'); END;
CREATE TRIGGER final_report_commits_no_delete BEFORE DELETE ON final_report_commits
BEGIN SELECT RAISE(ABORT,'immutable report gate record'); END;
CREATE TRIGGER gated_reports_no_update BEFORE UPDATE ON reports WHEN EXISTS(SELECT 1 FROM final_report_policies p WHERE p.task_id=OLD.task_id)
BEGIN SELECT RAISE(ABORT,'immutable gated report'); END;
CREATE TRIGGER gated_reports_no_delete BEFORE DELETE ON reports WHEN EXISTS(SELECT 1 FROM final_report_policies p WHERE p.task_id=OLD.task_id)
BEGIN SELECT RAISE(ABORT,'immutable gated report'); END;

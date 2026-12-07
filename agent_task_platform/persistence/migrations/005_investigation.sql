CREATE TABLE investigation_cases (
    case_id TEXT PRIMARY KEY CHECK(length(case_id)=64),
    manifest_json TEXT NOT NULL CHECK(json_valid(manifest_json)),
    freeze_state TEXT NOT NULL CHECK(freeze_state IN('parameters_only','observations_frozen'))
);
CREATE TABLE case_builds (
    case_id TEXT NOT NULL REFERENCES investigation_cases(case_id), build_id TEXT NOT NULL,
    source_hash TEXT, availability TEXT NOT NULL CHECK(availability IN('not_supplied','supplied')),
    PRIMARY KEY(case_id,build_id),
    CHECK((availability='not_supplied' AND source_hash IS NULL) OR (availability='supplied' AND length(source_hash)=64))
);
CREATE TABLE case_configs (
    case_id TEXT NOT NULL REFERENCES investigation_cases(case_id), config_id TEXT NOT NULL,
    source_path TEXT NOT NULL, content_hash TEXT NOT NULL CHECK(length(content_hash)=64),
    PRIMARY KEY(case_id,config_id)
);
CREATE TABLE case_runs (
    case_id TEXT NOT NULL, run_id TEXT NOT NULL, build_id TEXT NOT NULL, config_id TEXT NOT NULL,
    mode TEXT NOT NULL CHECK(mode IN('virtual','loopback')),
    status TEXT NOT NULL CHECK(status IN('planned','recorded')),
    parameters_json TEXT NOT NULL CHECK(json_valid(parameters_json)),
    PRIMARY KEY(case_id,run_id), UNIQUE(case_id,run_id,build_id,config_id),
    FOREIGN KEY(case_id,build_id) REFERENCES case_builds(case_id,build_id),
    FOREIGN KEY(case_id,config_id) REFERENCES case_configs(case_id,config_id)
);
CREATE TABLE case_requests (
    case_id TEXT NOT NULL, run_id TEXT NOT NULL, request_id TEXT NOT NULL,
    logical_request_key TEXT NOT NULL, body_hash TEXT NOT NULL CHECK(length(body_hash)=64),
    PRIMARY KEY(case_id,request_id), UNIQUE(case_id,run_id,request_id),
    FOREIGN KEY(case_id,run_id) REFERENCES case_runs(case_id,run_id)
);
CREATE TABLE case_time_observations (
    case_id TEXT NOT NULL, observation_id TEXT NOT NULL, run_id TEXT NOT NULL, request_id TEXT NOT NULL,
    component TEXT NOT NULL, event TEXT NOT NULL, clock_domain TEXT NOT NULL,
    value_us INTEGER NOT NULL CHECK(typeof(value_us)='integer' AND value_us>=0),
    origin TEXT NOT NULL CHECK(origin IN('synthetic_simulation','local_loopback')),
    source_path TEXT NOT NULL,
    PRIMARY KEY(case_id,observation_id),
    FOREIGN KEY(case_id,run_id,request_id) REFERENCES case_requests(case_id,run_id,request_id)
);
CREATE TABLE investigation_tasks (
    task_id TEXT PRIMARY KEY REFERENCES runtime_configs(task_id),
    case_id TEXT NOT NULL REFERENCES investigation_cases(case_id),
    protocol TEXT NOT NULL CHECK(protocol='investigation-v1'),
    checkpoint_version INTEGER NOT NULL CHECK(checkpoint_version=3),
    head_revision INTEGER NOT NULL CHECK(head_revision>=0),
    head_hash TEXT NOT NULL CHECK(length(head_hash)=64),
    UNIQUE(task_id,case_id),
    FOREIGN KEY(task_id,head_revision,head_hash) REFERENCES investigation_revisions(task_id,revision,payload_hash) DEFERRABLE INITIALLY DEFERRED
);
CREATE TABLE investigation_revisions (
    task_id TEXT NOT NULL REFERENCES investigation_tasks(task_id), revision INTEGER NOT NULL CHECK(revision>=0),
    parent_revision INTEGER, source_result_id TEXT, source_attempt_id TEXT,
    payload_json TEXT NOT NULL CHECK(json_valid(payload_json)), payload_hash TEXT NOT NULL CHECK(length(payload_hash)=64),
    checkpoint_revision INTEGER NOT NULL, command_id TEXT NOT NULL REFERENCES command_results(command_id) DEFERRABLE INITIALLY DEFERRED,
    created_at_us INTEGER NOT NULL,
    PRIMARY KEY(task_id,revision), UNIQUE(task_id,revision,payload_hash), UNIQUE(task_id,source_attempt_id),
    FOREIGN KEY(task_id,parent_revision) REFERENCES investigation_revisions(task_id,revision),
    FOREIGN KEY(task_id,source_result_id,source_attempt_id) REFERENCES runtime_results(task_id,result_id,attempt_id),
    FOREIGN KEY(task_id,checkpoint_revision) REFERENCES checkpoints(task_id,revision) DEFERRABLE INITIALLY DEFERRED,
    CHECK((revision=0 AND parent_revision IS NULL AND source_attempt_id IS NULL AND source_result_id IS NULL)
       OR (revision>0 AND parent_revision=revision-1 AND source_attempt_id IS NOT NULL AND source_result_id IS NOT NULL))
);
CREATE TABLE investigation_claims (
    task_id TEXT NOT NULL, revision INTEGER NOT NULL, claim_id TEXT NOT NULL,
    state TEXT NOT NULL CHECK(state='proposed'), semantic_status TEXT NOT NULL CHECK(semantic_status='not_reviewed'),
    evidence_id TEXT NOT NULL, source_origin TEXT NOT NULL CHECK(source_origin IN('fixture_parameter','source_code','semantics','synthetic_simulation','local_loopback')),
    case_id TEXT NOT NULL, build_id TEXT, config_id TEXT, run_id TEXT, request_id TEXT,
    payload_json TEXT NOT NULL CHECK(json_valid(payload_json)),
    PRIMARY KEY(task_id,revision,claim_id),
    FOREIGN KEY(task_id,revision) REFERENCES investigation_revisions(task_id,revision),
    FOREIGN KEY(task_id,evidence_id) REFERENCES task_evidence(task_id,evidence_id),
    FOREIGN KEY(task_id,case_id) REFERENCES investigation_tasks(task_id,case_id),
    FOREIGN KEY(case_id,build_id) REFERENCES case_builds(case_id,build_id),
    FOREIGN KEY(case_id,config_id) REFERENCES case_configs(case_id,config_id),
    FOREIGN KEY(case_id,run_id,build_id,config_id) REFERENCES case_runs(case_id,run_id,build_id,config_id),
    FOREIGN KEY(case_id,run_id,request_id) REFERENCES case_requests(case_id,run_id,request_id),
    CHECK(run_id IS NULL OR (build_id IS NOT NULL AND config_id IS NOT NULL)),
    CHECK(request_id IS NULL OR run_id IS NOT NULL)
);
CREATE TABLE investigation_hypotheses (
    task_id TEXT NOT NULL, revision INTEGER NOT NULL, hypothesis_id TEXT NOT NULL,
    state TEXT NOT NULL CHECK(state='proposed'),
    semantic_status TEXT NOT NULL CHECK(semantic_status='not_reviewed'),
    unverified_premises_json TEXT NOT NULL CHECK(json_valid(unverified_premises_json) AND json_type(unverified_premises_json)='array'),
    next_validation TEXT NOT NULL CHECK(length(next_validation)>0),
    payload_json TEXT NOT NULL CHECK(json_valid(payload_json)),
    PRIMARY KEY(task_id,revision,hypothesis_id),
    FOREIGN KEY(task_id,revision) REFERENCES investigation_revisions(task_id,revision)
);
CREATE TABLE investigation_hypothesis_evidence (
    task_id TEXT NOT NULL, revision INTEGER NOT NULL, hypothesis_id TEXT NOT NULL,
    role TEXT NOT NULL CHECK(role IN('support','counter')), evidence_id TEXT NOT NULL,
    PRIMARY KEY(task_id,revision,hypothesis_id,role,evidence_id),
    FOREIGN KEY(task_id,revision,hypothesis_id) REFERENCES investigation_hypotheses(task_id,revision,hypothesis_id),
    FOREIGN KEY(task_id,evidence_id) REFERENCES task_evidence(task_id,evidence_id)
);
CREATE TABLE investigation_checks (
    task_id TEXT NOT NULL, revision INTEGER NOT NULL, claim_id TEXT NOT NULL, evidence_id TEXT NOT NULL,
    rule TEXT NOT NULL CHECK(rule='json-field-v1'),
    result TEXT NOT NULL CHECK(result IN('pass','fail','unknown')),
    semantic_status TEXT NOT NULL CHECK(semantic_status='not_reviewed'),
    PRIMARY KEY(task_id,revision,claim_id),
    FOREIGN KEY(task_id,revision,claim_id) REFERENCES investigation_claims(task_id,revision,claim_id),
    FOREIGN KEY(task_id,evidence_id) REFERENCES task_evidence(task_id,evidence_id)
);
CREATE TABLE investigation_conflicts (
    task_id TEXT NOT NULL, revision INTEGER NOT NULL, conflict_id TEXT NOT NULL,
    state TEXT NOT NULL CHECK(state='candidate'),
    semantic_status TEXT NOT NULL CHECK(semantic_status='not_reviewed'),
    payload_json TEXT NOT NULL CHECK(json_valid(payload_json)),
    PRIMARY KEY(task_id,revision,conflict_id),
    FOREIGN KEY(task_id,revision) REFERENCES investigation_revisions(task_id,revision)
);
CREATE TABLE investigation_conflict_claims (
    task_id TEXT NOT NULL, revision INTEGER NOT NULL, conflict_id TEXT NOT NULL, claim_id TEXT NOT NULL,
    PRIMARY KEY(task_id,revision,conflict_id,claim_id),
    FOREIGN KEY(task_id,revision,conflict_id) REFERENCES investigation_conflicts(task_id,revision,conflict_id),
    FOREIGN KEY(task_id,revision,claim_id) REFERENCES investigation_claims(task_id,revision,claim_id)
);
CREATE TRIGGER investigation_opt_in BEFORE INSERT ON investigation_tasks
WHEN NOT EXISTS(SELECT 1 FROM runtime_configs c JOIN tasks t USING(task_id)
 WHERE c.task_id=NEW.task_id AND t.rounds_used=0
 AND json_extract(c.body_json,'$.investigation_protocol')='investigation-v1'
 AND json_extract(c.body_json,'$.checkpoint_version')=3
 AND json_extract(c.body_json,'$.case_id')=NEW.case_id)
BEGIN SELECT RAISE(ABORT,'investigation requires explicit fresh-task opt-in'); END;
CREATE TRIGGER investigation_policy_frozen BEFORE UPDATE OF task_id,case_id,protocol,checkpoint_version ON investigation_tasks
BEGIN SELECT RAISE(ABORT,'immutable investigation policy'); END;
CREATE TRIGGER investigation_head_guard BEFORE UPDATE OF head_revision,head_hash ON investigation_tasks
WHEN NEW.head_revision!=OLD.head_revision+1 OR NOT EXISTS(
 SELECT 1 FROM investigation_revisions r WHERE r.task_id=NEW.task_id AND r.revision=NEW.head_revision
 AND r.parent_revision=OLD.head_revision AND r.payload_hash=NEW.head_hash)
BEGIN SELECT RAISE(ABORT,'invalid investigation head advancement'); END;
CREATE TRIGGER investigation_check_source BEFORE INSERT ON investigation_checks
WHEN NOT EXISTS(SELECT 1 FROM investigation_claims c WHERE c.task_id=NEW.task_id
 AND c.revision=NEW.revision AND c.claim_id=NEW.claim_id AND c.evidence_id=NEW.evidence_id)
BEGIN SELECT RAISE(ABORT,'check source must match claim'); END;
CREATE TRIGGER investigation_claim_visibility BEFORE INSERT ON investigation_claims
WHEN NOT EXISTS(SELECT 1 FROM investigation_revisions r
 JOIN runtime_invocations i ON i.task_id=r.task_id AND i.attempt_id=r.source_attempt_id
 JOIN context_evidence c ON c.task_id=i.task_id AND c.context_version=i.context_version
 WHERE r.task_id=NEW.task_id AND r.revision=NEW.revision AND c.evidence_id=NEW.evidence_id)
BEGIN SELECT RAISE(ABORT,'claim evidence not visible to source attempt'); END;
CREATE TRIGGER investigation_time_origin BEFORE INSERT ON case_time_observations
WHEN NOT EXISTS(SELECT 1 FROM case_runs r JOIN investigation_cases c USING(case_id)
 WHERE r.case_id=NEW.case_id AND r.run_id=NEW.run_id AND r.status='recorded'
 AND c.freeze_state='observations_frozen'
 AND ((r.mode='virtual' AND NEW.origin='synthetic_simulation') OR (r.mode='loopback' AND NEW.origin='local_loopback')))
BEGIN SELECT RAISE(ABORT,'planned parameters cannot become observations'); END;
CREATE TRIGGER investigation_cases_no_update BEFORE UPDATE ON investigation_cases
BEGIN SELECT RAISE(ABORT,'immutable investigation record'); END;
CREATE TRIGGER investigation_cases_no_delete BEFORE DELETE ON investigation_cases
BEGIN SELECT RAISE(ABORT,'immutable investigation record'); END;
CREATE TRIGGER case_builds_no_update BEFORE UPDATE ON case_builds
BEGIN SELECT RAISE(ABORT,'immutable investigation record'); END;
CREATE TRIGGER case_builds_no_delete BEFORE DELETE ON case_builds
BEGIN SELECT RAISE(ABORT,'immutable investigation record'); END;
CREATE TRIGGER case_configs_no_update BEFORE UPDATE ON case_configs
BEGIN SELECT RAISE(ABORT,'immutable investigation record'); END;
CREATE TRIGGER case_configs_no_delete BEFORE DELETE ON case_configs
BEGIN SELECT RAISE(ABORT,'immutable investigation record'); END;
CREATE TRIGGER case_runs_no_update BEFORE UPDATE ON case_runs
BEGIN SELECT RAISE(ABORT,'immutable investigation record'); END;
CREATE TRIGGER case_runs_no_delete BEFORE DELETE ON case_runs
BEGIN SELECT RAISE(ABORT,'immutable investigation record'); END;
CREATE TRIGGER case_requests_no_update BEFORE UPDATE ON case_requests
BEGIN SELECT RAISE(ABORT,'immutable investigation record'); END;
CREATE TRIGGER case_requests_no_delete BEFORE DELETE ON case_requests
BEGIN SELECT RAISE(ABORT,'immutable investigation record'); END;
CREATE TRIGGER case_time_observations_no_update BEFORE UPDATE ON case_time_observations
BEGIN SELECT RAISE(ABORT,'immutable investigation record'); END;
CREATE TRIGGER case_time_observations_no_delete BEFORE DELETE ON case_time_observations
BEGIN SELECT RAISE(ABORT,'immutable investigation record'); END;
CREATE TRIGGER investigation_revisions_no_update BEFORE UPDATE ON investigation_revisions
BEGIN SELECT RAISE(ABORT,'immutable investigation record'); END;
CREATE TRIGGER investigation_revisions_no_delete BEFORE DELETE ON investigation_revisions
BEGIN SELECT RAISE(ABORT,'immutable investigation record'); END;
CREATE TRIGGER investigation_claims_no_update BEFORE UPDATE ON investigation_claims
BEGIN SELECT RAISE(ABORT,'immutable investigation record'); END;
CREATE TRIGGER investigation_claims_no_delete BEFORE DELETE ON investigation_claims
BEGIN SELECT RAISE(ABORT,'immutable investigation record'); END;
CREATE TRIGGER investigation_hypotheses_no_update BEFORE UPDATE ON investigation_hypotheses
BEGIN SELECT RAISE(ABORT,'immutable investigation record'); END;
CREATE TRIGGER investigation_hypotheses_no_delete BEFORE DELETE ON investigation_hypotheses
BEGIN SELECT RAISE(ABORT,'immutable investigation record'); END;
CREATE TRIGGER investigation_hypothesis_evidence_no_update BEFORE UPDATE ON investigation_hypothesis_evidence
BEGIN SELECT RAISE(ABORT,'immutable investigation record'); END;
CREATE TRIGGER investigation_hypothesis_evidence_no_delete BEFORE DELETE ON investigation_hypothesis_evidence
BEGIN SELECT RAISE(ABORT,'immutable investigation record'); END;
CREATE TRIGGER investigation_checks_no_update BEFORE UPDATE ON investigation_checks
BEGIN SELECT RAISE(ABORT,'immutable investigation record'); END;
CREATE TRIGGER investigation_checks_no_delete BEFORE DELETE ON investigation_checks
BEGIN SELECT RAISE(ABORT,'immutable investigation record'); END;
CREATE TRIGGER investigation_conflicts_no_update BEFORE UPDATE ON investigation_conflicts
BEGIN SELECT RAISE(ABORT,'immutable investigation record'); END;
CREATE TRIGGER investigation_conflicts_no_delete BEFORE DELETE ON investigation_conflicts
BEGIN SELECT RAISE(ABORT,'immutable investigation record'); END;
CREATE TRIGGER investigation_conflict_claims_no_update BEFORE UPDATE ON investigation_conflict_claims
BEGIN SELECT RAISE(ABORT,'immutable investigation record'); END;
CREATE TRIGGER investigation_conflict_claims_no_delete BEFORE DELETE ON investigation_conflict_claims
BEGIN SELECT RAISE(ABORT,'immutable investigation record'); END;
CREATE TRIGGER investigation_policy_no_delete BEFORE DELETE ON investigation_tasks
BEGIN SELECT RAISE(ABORT,'immutable investigation policy'); END;

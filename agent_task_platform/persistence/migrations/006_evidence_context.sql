CREATE TABLE evidence_queries (
    query_id TEXT PRIMARY KEY, task_id TEXT NOT NULL, investigation_revision INTEGER NOT NULL,
    body_json TEXT NOT NULL CHECK(json_valid(body_json)), body_hash TEXT NOT NULL CHECK(length(body_hash)=64),
    command_id TEXT NOT NULL REFERENCES command_results(command_id) DEFERRABLE INITIALLY DEFERRED,
    UNIQUE(task_id,query_id),
    FOREIGN KEY(task_id,investigation_revision) REFERENCES investigation_revisions(task_id,revision)
);
CREATE TABLE evidence_query_items (
    query_id TEXT NOT NULL, task_id TEXT NOT NULL, evidence_id TEXT NOT NULL, hit_position INTEGER CHECK(hit_position>=0),
    payload_json TEXT NOT NULL CHECK(json_valid(payload_json)), payload_hash TEXT NOT NULL CHECK(length(payload_hash)=64),
    PRIMARY KEY(query_id,evidence_id), UNIQUE(query_id,hit_position),
    FOREIGN KEY(task_id,query_id) REFERENCES evidence_queries(task_id,query_id),
    FOREIGN KEY(task_id,evidence_id) REFERENCES task_evidence(task_id,evidence_id)
);
CREATE TABLE evidence_query_pages (
    query_id TEXT NOT NULL, task_id TEXT NOT NULL, page_offset INTEGER NOT NULL CHECK(page_offset>=0),
    payload_json TEXT NOT NULL CHECK(json_valid(payload_json)), payload_hash TEXT NOT NULL CHECK(length(payload_hash)=64),
    PRIMARY KEY(query_id,page_offset),
    FOREIGN KEY(task_id,query_id) REFERENCES evidence_queries(task_id,query_id)
);
CREATE TABLE evidence_context_selections (
    selection_id TEXT PRIMARY KEY, task_id TEXT NOT NULL, selection_version INTEGER NOT NULL CHECK(selection_version>=1),
    query_id TEXT NOT NULL, investigation_revision INTEGER NOT NULL,
    request_json TEXT NOT NULL CHECK(json_valid(request_json)), request_hash TEXT NOT NULL CHECK(length(request_hash)=64),
    body_json TEXT NOT NULL CHECK(json_valid(body_json)), body_hash TEXT NOT NULL CHECK(length(body_hash)=64),
    counter_fingerprint TEXT NOT NULL, config_hash TEXT NOT NULL,
    command_id TEXT NOT NULL REFERENCES command_results(command_id) DEFERRABLE INITIALLY DEFERRED,
    UNIQUE(task_id,selection_id), UNIQUE(task_id,selection_version),
    FOREIGN KEY(task_id,query_id) REFERENCES evidence_queries(task_id,query_id),
    FOREIGN KEY(task_id,investigation_revision) REFERENCES investigation_revisions(task_id,revision)
);
CREATE TABLE evidence_context_views (
    selection_id TEXT NOT NULL, task_id TEXT NOT NULL, evidence_id TEXT NOT NULL,
    visibility TEXT NOT NULL CHECK(visibility IN('full_excerpt','summary','index_only','omitted')),
    payload_json TEXT NOT NULL CHECK(json_valid(payload_json)), payload_hash TEXT NOT NULL CHECK(length(payload_hash)=64),
    PRIMARY KEY(selection_id,evidence_id),
    FOREIGN KEY(task_id,selection_id) REFERENCES evidence_context_selections(task_id,selection_id),
    FOREIGN KEY(task_id,evidence_id) REFERENCES task_evidence(task_id,evidence_id)
);
CREATE TABLE evidence_context_bindings (
    task_id TEXT NOT NULL, context_version INTEGER NOT NULL, selection_id TEXT NOT NULL,
    request_hash TEXT NOT NULL CHECK(length(request_hash)=64),
    PRIMARY KEY(task_id,context_version),
    FOREIGN KEY(task_id,context_version) REFERENCES contexts(task_id,context_version),
    FOREIGN KEY(task_id,selection_id) REFERENCES evidence_context_selections(task_id,selection_id)
);
CREATE TABLE evidence_context_measurements (
    selection_id TEXT NOT NULL, task_id TEXT NOT NULL, measurement_index INTEGER NOT NULL CHECK(measurement_index>=0),
    payload_json TEXT NOT NULL CHECK(json_valid(payload_json)), payload_hash TEXT NOT NULL CHECK(length(payload_hash)=64),
    PRIMARY KEY(selection_id,measurement_index),
    FOREIGN KEY(task_id,selection_id) REFERENCES evidence_context_selections(task_id,selection_id)
);
CREATE TRIGGER evidence_selection_requires_cp3 BEFORE INSERT ON evidence_context_selections
WHEN NOT EXISTS(SELECT 1 FROM investigation_tasks p JOIN runtime_configs c USING(task_id)
 WHERE p.task_id=NEW.task_id AND p.checkpoint_version=3 AND c.config_hash=NEW.config_hash
 AND json_extract(c.body_json,'$.counter_fingerprint')=NEW.counter_fingerprint)
BEGIN SELECT RAISE(ABORT,'context selection requires frozen CP-v3 profile'); END;
CREATE TRIGGER evidence_context_binding_request BEFORE INSERT ON evidence_context_bindings
WHEN NOT EXISTS(SELECT 1 FROM runtime_invocations i WHERE i.task_id=NEW.task_id AND i.context_version=NEW.context_version
 AND i.context_hash=NEW.request_hash)
BEGIN SELECT RAISE(ABORT,'context binding must match actual persisted invocation'); END;
CREATE TRIGGER evidence_context_measurements_no_update BEFORE UPDATE ON evidence_context_measurements
BEGIN SELECT RAISE(ABORT,'immutable evidence context record'); END;
CREATE TRIGGER evidence_context_measurements_no_delete BEFORE DELETE ON evidence_context_measurements
BEGIN SELECT RAISE(ABORT,'immutable evidence context record'); END;
CREATE TRIGGER evidence_queries_no_update BEFORE UPDATE ON evidence_queries
BEGIN SELECT RAISE(ABORT,'immutable evidence context record'); END;
CREATE TRIGGER evidence_queries_no_delete BEFORE DELETE ON evidence_queries
BEGIN SELECT RAISE(ABORT,'immutable evidence context record'); END;
CREATE TRIGGER evidence_query_items_no_update BEFORE UPDATE ON evidence_query_items
BEGIN SELECT RAISE(ABORT,'immutable evidence context record'); END;
CREATE TRIGGER evidence_query_items_no_delete BEFORE DELETE ON evidence_query_items
BEGIN SELECT RAISE(ABORT,'immutable evidence context record'); END;
CREATE TRIGGER evidence_query_pages_no_update BEFORE UPDATE ON evidence_query_pages
BEGIN SELECT RAISE(ABORT,'immutable evidence context record'); END;
CREATE TRIGGER evidence_query_pages_no_delete BEFORE DELETE ON evidence_query_pages
BEGIN SELECT RAISE(ABORT,'immutable evidence context record'); END;
CREATE TRIGGER evidence_context_selections_no_update BEFORE UPDATE ON evidence_context_selections
BEGIN SELECT RAISE(ABORT,'immutable evidence context record'); END;
CREATE TRIGGER evidence_context_selections_no_delete BEFORE DELETE ON evidence_context_selections
BEGIN SELECT RAISE(ABORT,'immutable evidence context record'); END;
CREATE TRIGGER evidence_context_views_no_update BEFORE UPDATE ON evidence_context_views
BEGIN SELECT RAISE(ABORT,'immutable evidence context record'); END;
CREATE TRIGGER evidence_context_views_no_delete BEFORE DELETE ON evidence_context_views
BEGIN SELECT RAISE(ABORT,'immutable evidence context record'); END;
CREATE TRIGGER evidence_context_bindings_no_update BEFORE UPDATE ON evidence_context_bindings
BEGIN SELECT RAISE(ABORT,'immutable evidence context record'); END;
CREATE TRIGGER evidence_context_bindings_no_delete BEFORE DELETE ON evidence_context_bindings
BEGIN SELECT RAISE(ABORT,'immutable evidence context record'); END;

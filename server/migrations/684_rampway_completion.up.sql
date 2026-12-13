CREATE TABLE rampway_completion_binding (
    workspace_id uuid NOT NULL,
    scope text NOT NULL,
    run_id uuid NOT NULL,
    revision text NOT NULL,
    source_task_id uuid NOT NULL,
    continuation_task_id uuid,
    PRIMARY KEY (workspace_id, scope, run_id)
);

CREATE TABLE rampway_completion_receipt (
    workspace_id uuid NOT NULL,
    scope text NOT NULL,
    event_id uuid NOT NULL,
    run_id uuid NOT NULL,
    revision text NOT NULL,
    body bytea NOT NULL,
    received_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (workspace_id, scope, event_id)
);

-- Keep incompatible triggers independently deliverable. A deferred row retains
-- its own attribution, comment thread, reviewed SHA, workflow and wakeup receipt.
-- Install this gate and reconcile the existing queue under the same table lock.
LOCK TABLE agent_task_queue IN SHARE ROW EXCLUSIVE MODE;

CREATE OR REPLACE FUNCTION gate_issue_task_queue() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE
    issue_status_key text;
    issue_status_category text;
    occupant agent_task_queue%ROWTYPE;
    pair_lock bigint;
BEGIN
    IF NEW.issue_id IS NULL OR (
        NEW.status <> 'queued'
        AND NOT (TG_OP = 'INSERT' AND NEW.status = 'deferred' AND NEW.retry_of_task_id IS NOT NULL)
    ) THEN
        RETURN NEW;
    END IF;
    IF TG_OP = 'UPDATE' AND OLD.status = 'queued'
       AND OLD.issue_id IS NOT DISTINCT FROM NEW.issue_id AND OLD.agent_id = NEW.agent_id THEN
        RETURN NEW;
    END IF;

    IF TG_OP = 'INSERT' THEN
        -- Serialize with the issue status write and its cleanup. This is
        -- compatible with the owner fence's KEY SHARE and conflicts with a
        -- concurrent status UPDATE.
        SELECT i.status, s.category INTO issue_status_key, issue_status_category
        FROM issue i LEFT JOIN issue_status s ON s.workspace_id = i.workspace_id AND s.key = i.status
        WHERE i.id = NEW.issue_id FOR SHARE OF i;
    ELSE
        -- The UPDATE already holds the task row. A status writer may hold the
        -- issue row and be waiting for this task, so do not lock in reverse.
        SELECT i.status, s.category INTO issue_status_key, issue_status_category
        FROM issue i LEFT JOIN issue_status s ON s.workspace_id = i.workspace_id AND s.key = i.status
        WHERE i.id = NEW.issue_id;
    END IF;
    IF issue_status_key IN ('done', 'cancelled') OR issue_status_category IN ('done', 'closed') THEN
        -- CreateRetryTask runs inside the transaction that records the
        -- parent's failure. An empty result lets that transaction commit.
        IF TG_OP = 'UPDATE' OR NEW.retry_of_task_id IS NOT NULL THEN
            RETURN NULL;
        END IF;
        RAISE EXCEPTION 'issue is done or cancelled' USING ERRCODE = '23514', CONSTRAINT = 'issue_task_queue_terminal_issue';
    END IF;

    -- A backed-off retry needed the terminal check, but has no queued slot
    -- to reserve until promotion.
    IF NEW.status <> 'queued' THEN
        RETURN NEW;
    END IF;

    pair_lock := hashtextextended('issue-task-queue:' || NEW.issue_id || ':' || NEW.agent_id, 0);
    IF TG_OP = 'INSERT' THEN
        PERFORM pg_advisory_xact_lock(pair_lock);
    ELSIF NOT pg_try_advisory_xact_lock(pair_lock) THEN
        -- A promotion already holds the candidate task row. Let the enqueue
        -- finish and retry promotion on the next normal claim.
        RETURN NULL;
    END IF;

    -- A distinct thread can already be waiting behind the queued occupant.
    -- Serialize concurrent replies with its insertion just as for a queued
    -- leg. The caller retries through the same atomic attribution merge.
    IF TG_OP = 'INSERT' AND NEW.trigger_evidence_kind = 'comment'
       AND NEW.retry_of_task_id IS NULL AND NEW.rerun_of_task_id IS NULL
       AND NEW.context->>'wakeup_id' IS NULL
       AND NEW.handoff_note IS NULL AND NEW.context->>'workflow_handoff_revision' IS NULL
       AND EXISTS (
           SELECT 1 FROM agent_task_queue waiting
           WHERE waiting.issue_id = NEW.issue_id AND waiting.agent_id = NEW.agent_id
             AND waiting.comment_thread_id IS NOT DISTINCT FROM NEW.comment_thread_id
             AND waiting.status = 'deferred' AND waiting.context->>'issue_queue_wait' = 'true'
             AND waiting.trigger_evidence_kind = 'comment'
             AND waiting.retry_of_task_id IS NULL AND waiting.rerun_of_task_id IS NULL
             AND waiting.context->>'wakeup_id' IS NULL AND waiting.handoff_note IS NULL
             AND waiting.context->>'workflow_handoff_revision' IS NULL
             AND (waiting.workflow_step IS NULL OR waiting.workflow_step = NEW.workflow_step)
             AND waiting.squad_id IS NOT DISTINCT FROM NEW.squad_id
             AND waiting.is_leader_task = NEW.is_leader_task
             AND (COALESCE(NEW.context->>'head_sha', '') = '' OR waiting.context->>'head_sha' = NEW.context->>'head_sha')
       ) THEN
        RAISE unique_violation USING MESSAGE = 'issue agent already has a deferred task in this thread',
            CONSTRAINT = 'idx_one_queued_task_per_issue_agent';
    END IF;

    SELECT * INTO occupant
    FROM agent_task_queue
    WHERE issue_id = NEW.issue_id AND agent_id = NEW.agent_id
      AND status = 'queued' AND id <> NEW.id
    LIMIT 1;
    IF NOT FOUND THEN
        RETURN NEW;
    END IF;

    IF TG_OP = 'UPDATE' AND OLD.status = 'deferred' THEN
        RETURN NULL;
    END IF;

    IF TG_OP = 'INSERT' AND NEW.retry_of_task_id IS NOT NULL THEN
        -- A retry inherits the parent's evidence, but is never a new comment
        -- trigger. Yield to a same-thread successor without raising. A
        -- different thread cannot cover the failed input, so park the retry.
        IF occupant.comment_thread_id IS NOT DISTINCT FROM NEW.comment_thread_id THEN
            RETURN NULL;
        END IF;
    ELSIF TG_OP = 'INSERT'
       AND NEW.trigger_evidence_kind IN ('comment', 'issue_assignment')
       AND (occupant.comment_thread_id IS NOT DISTINCT FROM NEW.comment_thread_id
            OR (occupant.comment_thread_id IS NULL AND occupant.trigger_comment_id IS NULL
                AND occupant.trigger_evidence_kind = 'issue_assignment'))
       AND COALESCE(occupant.trigger_evidence_kind, 'comment') IN ('comment', 'issue_assignment')
       AND NEW.context->>'wakeup_id' IS NULL AND occupant.context->>'wakeup_id' IS NULL
       AND NEW.handoff_note IS NULL AND occupant.handoff_note IS NULL
       AND (occupant.workflow_step IS NULL OR occupant.workflow_step = NEW.workflow_step)
       AND NEW.context->>'workflow_handoff_revision' IS NULL
       AND occupant.context->>'workflow_handoff_revision' IS NULL
       AND NEW.squad_id IS NOT DISTINCT FROM occupant.squad_id
       AND NEW.is_leader_task = occupant.is_leader_task
       AND NEW.rerun_of_task_id IS NULL AND occupant.rerun_of_task_id IS NULL
       AND (COALESCE(NEW.context->>'head_sha', '') = '' OR occupant.context->>'head_sha' = NEW.context->>'head_sha') THEN
        -- The existing comment race handler retries with the atomic merge
        -- query. A plain assignment can reuse this leg without adding work.
        RAISE unique_violation USING MESSAGE = 'issue agent already has a queued task',
            CONSTRAINT = 'idx_one_queued_task_per_issue_agent';
    ELSIF TG_OP = 'INSERT'
       AND NEW.trigger_evidence_kind = 'comment'
       AND occupant.comment_thread_id IS NOT DISTINCT FROM NEW.comment_thread_id
       AND COALESCE(NEW.context->>'head_sha', '') <> ''
       AND occupant.context->>'head_sha' IS DISTINCT FROM NEW.context->>'head_sha' THEN
        -- Preserve the same-thread, different-head conflict contract. Its
        -- caller reports a conflict and existing completion replay can retry.
        RETURN NEW;
    END IF;

    NEW.status := 'deferred';
    NEW.fire_at := now();
    NEW.context := COALESCE(NEW.context, '{}'::jsonb) || '{"issue_queue_wait":true}'::jsonb;
    RETURN NEW;
END;
$$;

DROP TRIGGER IF EXISTS issue_task_queue_gate ON agent_task_queue;
CREATE TRIGGER issue_task_queue_gate
BEFORE INSERT OR UPDATE OF status, issue_id, agent_id ON agent_task_queue
FOR EACH ROW EXECUTE FUNCTION gate_issue_task_queue();

-- Historical closed-card legs have no execution obligation. Settle their
-- supplements in the same transaction, as the normal close transition does.
WITH retired AS (
    UPDATE agent_task_queue t
    SET status = 'cancelled', completed_at = now(), prepare_lease_expires_at = NULL,
        error = 'Issue done or cancelled; unstarted run dropped',
        failure_reason = 'issue_closed', cancelled_by_type = 'system',
        context = COALESCE(t.context, '{}'::jsonb) || jsonb_build_object(
            'stale_queued_cancel', jsonb_build_object('reason', 'issue_closed', 'issue_status', i.status))
    FROM issue i LEFT JOIN issue_status s ON s.workspace_id = i.workspace_id AND s.key = i.status
    WHERE t.issue_id = i.id AND t.status = 'queued'
      AND (i.status IN ('done', 'cancelled') OR s.category IN ('done', 'closed'))
    RETURNING t.id
)
UPDATE task_supplement s
SET status = 'failed', failure_reason = 'turn_ended', updated_at = now()
FROM retired
WHERE s.task_id = retired.id AND s.status IN ('pending', 'delivering');

-- Preserve the first claimable leg in the existing priority/FIFO order. Park
-- every incompatible historical leg as due work, with its original receipt.
WITH ranked AS (
    SELECT id, row_number() OVER (PARTITION BY issue_id, agent_id ORDER BY priority DESC, created_at, id) AS position
    FROM agent_task_queue WHERE issue_id IS NOT NULL AND status = 'queued'
)
UPDATE agent_task_queue t
SET status = 'deferred', fire_at = now(),
    context = COALESCE(t.context, '{}'::jsonb) || '{"issue_queue_wait":true}'::jsonb
FROM ranked
WHERE t.id = ranked.id AND ranked.position > 1;

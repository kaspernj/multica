DROP TRIGGER issue_task_queue_gate ON agent_task_queue;
DROP FUNCTION gate_issue_task_queue();
-- Preserve historical retirement and deferred work on rollback. The previous
-- scheduler can still promote due deferred rows under its per-thread rules.

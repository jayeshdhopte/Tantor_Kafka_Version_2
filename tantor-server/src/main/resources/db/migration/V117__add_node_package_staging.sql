-- Package staging uses the authenticated candidate-task transport, separate from read-only checks.
ALTER TABLE kf_external_add_node_tasks DROP CONSTRAINT kf_external_add_node_tasks_command_check;
ALTER TABLE kf_external_add_node_tasks ADD CONSTRAINT kf_external_add_node_tasks_command_check
    CHECK (command IN ('INSPECT', 'PROBE', 'STAGE_PACKAGE'));

-- Preserve the capability suffix on newer internal agent builds.
ALTER TABLE kf_hosts ALTER COLUMN agent_version TYPE VARCHAR(255);

-- Agent capability tags can exceed 255 characters. Preserve the full version for readiness checks.
ALTER TABLE kf_hosts ALTER COLUMN agent_version TYPE TEXT;

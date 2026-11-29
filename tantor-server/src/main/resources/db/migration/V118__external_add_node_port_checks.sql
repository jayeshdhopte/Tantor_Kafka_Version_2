CREATE TABLE kf_external_add_node_port_checks (
    id uuid PRIMARY KEY,
    cluster_id uuid NOT NULL REFERENCES kf_external_clusters(id) ON DELETE CASCADE,
    agent_id varchar(255) NOT NULL REFERENCES kf_discovery_agents(id) ON DELETE CASCADE,
    parameters text NOT NULL,
    status varchar(16) NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING', 'RUNNING', 'SUCCESS', 'FAILED')),
    claim_token uuid,
    result text,
    deadline timestamptz NOT NULL
);
CREATE INDEX idx_external_add_node_port_claim ON kf_external_add_node_port_checks(agent_id, status, deadline);

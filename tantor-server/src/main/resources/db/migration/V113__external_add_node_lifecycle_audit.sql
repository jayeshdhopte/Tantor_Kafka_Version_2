-- Audit commits with the external parent transaction, including verified publication.
ALTER TABLE kf_external_broker_additions ADD COLUMN requested_by varchar(128) NOT NULL DEFAULT 'system';
ALTER TABLE kf_external_controller_operations ADD COLUMN requested_by varchar(128) NOT NULL DEFAULT 'system';

CREATE FUNCTION external_add_node_actor() RETURNS text LANGUAGE sql STABLE AS $$
 SELECT left(regexp_replace(coalesce(nullif(current_setting('tantor.external_add_node_actor',true),''),'system'),'[[:cntrl:]]','','g'),128)
$$;
CREATE FUNCTION freeze_external_add_node_requester() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF TG_OP='INSERT' THEN NEW.requested_by=external_add_node_actor();
 ELSIF NEW.requested_by IS DISTINCT FROM OLD.requested_by THEN RAISE EXCEPTION 'External Add Node requester is immutable'; END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER external_broker_requester BEFORE INSERT OR UPDATE ON kf_external_broker_additions FOR EACH ROW EXECUTE FUNCTION freeze_external_add_node_requester();
CREATE TRIGGER external_controller_requester BEFORE INSERT OR UPDATE ON kf_external_controller_operations FOR EACH ROW EXECUTE FUNCTION freeze_external_add_node_requester();

CREATE FUNCTION audit_external_add_node_lifecycle() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE event_action text; event_status text; actor text; layout text; broker_id integer; details jsonb;
BEGIN
 IF TG_OP='INSERT' THEN event_action='EXTERNAL_ADD_NODE_ACCEPTED'; event_status='PENDING';
 ELSIF NEW.resume_generation<>OLD.resume_generation THEN event_action='EXTERNAL_ADD_NODE_RESUME_REQUESTED'; event_status='PENDING';
 ELSIF NEW.state=OLD.state THEN RETURN NEW;
 ELSIF NEW.state='RECOVERY_REQUIRED' THEN event_action='EXTERNAL_ADD_NODE_RECOVERY_REQUIRED'; event_status='FAILED';
 ELSIF NEW.state='SUCCEEDED' THEN event_action='EXTERNAL_ADD_NODE_VERIFIED'; event_status='SUCCESS';
 ELSIF NEW.state='CANCELLED_SAFE' THEN event_action='EXTERNAL_ADD_NODE_CANCELLED_SAFE'; event_status='SUCCESS';
 ELSE RETURN NEW; END IF;
 actor=coalesce(nullif(current_setting('tantor.external_add_node_actor',true),''),NEW.requested_by);
 actor=left(regexp_replace(actor,'[[:cntrl:]]','','g'),128);
 layout='BROKER';broker_id=NULL;
 IF TG_TABLE_NAME='kf_external_controller_operations' THEN
   SELECT p.plan::jsonb->>'layout' INTO layout FROM kf_external_controller_previews p WHERE p.id=NEW.id;
   broker_id=NEW.broker_node_id;
 END IF;
 details=jsonb_build_object('schemaVersion','external-add-node-audit/v1','external',true,
   'operationId',NEW.id,'jobId',NEW.job_id,'agentId',NEW.agent_id,'layout',layout,
   'nodeId',NEW.node_id,'brokerNodeId',broker_id,'state',NEW.state,'generation',NEW.resume_generation,
   'requestedBy',NEW.requested_by);
 INSERT INTO kf_audit_logs(id,event_category,action,resource_type,resource_id,resource,cluster_id,status,details,origin,created_time,host_id,created_by)
 VALUES(md5('external-add-node:'||NEW.id||':'||NEW.resume_generation||':'||event_action)::uuid,
   'CLUSTER_CHANGE',event_action,'EXTERNAL_ADD_NODE',NEW.id::text,coalesce(layout,'ADD_NODE')||' @ '||NEW.agent_id,NEW.cluster_id,
   event_status,details,'EXTERNAL_ADD_NODE',clock_timestamp(),NEW.agent_id,actor)
 ON CONFLICT(id) DO NOTHING;
 RETURN NEW;
END $$;
CREATE TRIGGER external_broker_lifecycle_audit AFTER INSERT OR UPDATE ON kf_external_broker_additions FOR EACH ROW EXECUTE FUNCTION audit_external_add_node_lifecycle();
CREATE TRIGGER external_controller_lifecycle_audit AFTER INSERT OR UPDATE ON kf_external_controller_operations FOR EACH ROW EXECUTE FUNCTION audit_external_add_node_lifecycle();

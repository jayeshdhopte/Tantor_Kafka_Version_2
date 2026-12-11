package io.translab.tantor.server.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.translab.tantor.server.domain.*;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import java.util.*;
import java.util.function.Supplier;

/** Adapts host-atomic Java switching to the existing rolling restart boundary.
 * It dispatches read-only service probes, never an additional restart task. */
@Service @RequiredArgsConstructor
public class JavaUpgradeRestartWorkflow {
    private final RollingRestartWorkflow workflow;
    private final DeploymentService deployment;
    private final AgentTaskAwaiter awaiter;
    private final JobService jobs;
    private final JavaUpgradeRollingPolicy rolling;
    private final ObjectMapper json;

    public record Context(Cluster cluster,RollingRestartWorkflow.Scope scope,RollingRestartEvidenceService.Context evidence) {}

    public Context begin(Job job,Cluster cluster) {
        var topology=RollingRestartPlan.topology(cluster);
        Set<String> physical=new HashSet<>(),hosts=new HashSet<>();
        Set<Integer> brokers=new HashSet<>();
        for(var service:topology) {
            hosts.add(service.getHostId());physical.add(physicalHost(service));
            if(RollingRestartPlan.broker(service) && (service.getNodeId()==null || !brokers.add(service.getNodeId())))
                throw new IllegalStateException("Rolling Java upgrade requires distinct, known broker IDs.");
        }
        var scope=new RollingRestartWorkflow.Scope(cluster.getId(),brokers.size(),hosts,
                topology.stream().anyMatch(RollingRestartPlan::controller),physical.size()==1,false);
        return new Context(cluster,scope,workflow.begin(job,scope));
    }

    String physicalHost(ClusterServiceAssignment service) {
        if(!service.getHostId().startsWith("external:"))return service.getHostId();
        try {
            String agent=json.readTree(service.getConfigJson()).path("agent_id").asText();
            if(agent.isBlank())throw new IllegalStateException("Discovery agent identity missing.");
            return "agent:"+agent;
        } catch(com.fasterxml.jackson.core.JsonProcessingException failure){throw new IllegalStateException("Invalid discovered service configuration",failure);}
    }

    List<ClusterServiceAssignment> selected(Context context,String host) {
        var topology=RollingRestartPlan.topology(context.cluster());
        var anchor=topology.stream().filter(s->host.equals(s.getHostId())).findFirst()
                .orElseThrow(()->new IllegalStateException("Java restart target left the cluster."));
        return topology.stream().filter(s->physicalHost(s).equals(physicalHost(anchor))).toList();
    }

    Map<String,Object> probe(UUID cluster,ClusterServiceAssignment service) {
        UUID task=deployment.verifyKafkaService(cluster,service.getHostId(),RollingRestartPlan.unit(service));
        Task result=awaiter.await(Objects.requireNonNull(task),60);
        try {
            var state=json.readTree(result.getLogOutput());
            String value=state.path("state").asText();
            if(!Set.of("active","inactive").contains(value) || value.equals("active")&&!state.path("pid").asText().matches("[1-9][0-9]*"))
                throw new IllegalStateException("Stable Kafka service state not verified before Java upgrade: "+service.getHostId());
            return Map.of("hostId",service.getHostId(),"unit",RollingRestartPlan.unit(service),"role",service.getRole(),
                    "nodeId",Objects.requireNonNull(service.getNodeId()),"state",value,"pid",state.path("pid").asText(),"started",state.path("started").asText());
        } catch(com.fasterxml.jackson.core.JsonProcessingException failure){throw new IllegalStateException("Invalid Kafka service probe result",failure);}
    }

    public Task executeNode(Job job,JobStep step,Context context,boolean confirmed,Supplier<Task> operation) {
        var services=selected(context,step.getTargetId());
        boolean resuming=step.getAgentTaskId()!=null || step.getExternalKafkaTaskId()!=null;
        List<Map<String,Object>> baseline;
        try {
            var payload=json.readTree(step.getPayload());
            if(resuming) {
                if(!payload.path("javaRestartBaseline").isArray())
                    throw new IllegalStateException("Resumed Java task has no verified restart baseline; inspect the existing task before recovery. No repeated restart issued.");
                baseline=json.convertValue(payload.get("javaRestartBaseline"),new com.fasterxml.jackson.core.type.TypeReference<List<Map<String,Object>>>(){});
                Set<String> expected=new HashSet<>();services.forEach(s->expected.add(s.getHostId()+":"+RollingRestartPlan.unit(s)+":"+s.getNodeId()+":"+s.getRole()));
                Set<String> recorded=new HashSet<>();
                for(var state:baseline) {
                    if(!Set.of("active","inactive").contains(Objects.toString(state.get("state"),"")))throw new IllegalStateException("Invalid original service state in restart baseline.");
                    if(!recorded.add(state.get("hostId")+":"+state.get("unit")+":"+state.get("nodeId")+":"+state.get("role")))throw new IllegalStateException("Duplicate Java service baseline.");
                }
                if(!recorded.equals(expected))throw new IllegalStateException("Java restart baseline topology changed.");
            } else {
                baseline=services.stream().map(s->probe(context.scope().clusterId(),s)).toList();
                jobs.recordJavaRestartBaseline(step.getId(),baseline);
                ((com.fasterxml.jackson.databind.node.ObjectNode)payload).set("javaRestartBaseline",json.valueToTree(baseline));
                step.setPayload(json.writeValueAsString(payload));
            }
        } catch(com.fasterxml.jackson.core.JsonProcessingException failure){throw new IllegalStateException("Cannot read Java restart baseline",failure);}
        boolean active=baseline.stream().anyMatch(s->"active".equals(s.get("state")));
        if(active && context.scope().singleOverride() && !confirmed)
            throw new IllegalStateException("Single-host Java restart requires the confirmed upgrade preview.");
        if(active && context.scope().singleOverride() && !resuming) {
            var plan=rolling.begin(context.scope().clusterId(),List.of(step.getTargetId()));
            jobs.checkpointJavaPlan(job.getId(),new JavaUpgradeRollingPolicy.Plan(plan.clusterId(),plan.kafkaClusterId(),plan.controllers(),plan.voters(),true));
        }
        var brokers=baseline.stream().filter(s->"active".equals(s.get("state")) && Objects.toString(s.get("role"),"").contains("broker"))
                .map(s->((Number)s.get("nodeId")).intValue()).toList();
        Task verified = workflow.executeNode(context.scope(),workflow.policy(),context.evidence(),step.getId(),resuming,active,()-> {
            if(!resuming)workflow.assertCanStop(context.evidence(),step.getId(),context.scope().clusterId(),brokers,context.scope().singleOverride());
            Task result=operation.get();
            // Preserve originally stopped services, even on a mixed active/stopped host.
            for(var state:baseline)if("inactive".equals(state.get("state"))) {
                var service=services.stream().filter(s->s.getHostId().equals(state.get("hostId")) && RollingRestartPlan.unit(s).equals(state.get("unit"))).findFirst().orElseThrow();
                try {
                    if(!"inactive".equals(probe(context.scope().clusterId(),service).get("state")))
                        throw new IllegalStateException("Originally stopped Kafka service unexpectedly started.");
                } catch(RuntimeException failure) {
                    throw new RollingRestartWorkflow.PostRestartHealthException(failure);
                }
            }
            return result;
        });
        if(baseline.stream().anyMatch(state->"inactive".equals(state.get("state")))
                || JavaUpgradeAwaitingVerification.reportedBy(verified.getLogOutput()))
            throw new JavaUpgradeAwaitingVerification(verified.getLogOutput());
        return verified;
    }
}

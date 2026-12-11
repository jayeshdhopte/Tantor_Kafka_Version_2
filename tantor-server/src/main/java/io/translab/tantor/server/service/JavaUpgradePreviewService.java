package io.translab.tantor.server.service;

import com.fasterxml.jackson.databind.JsonNode;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

/** Short-lived, single-use confirmation. Server restart safely invalidates previews. */
@Service @RequiredArgsConstructor
public class JavaUpgradePreviewService {
 private final JavaUpgradeJobHandler upgrade;
 private final Map<UUID,Stored> pending=new ConcurrentHashMap<>();
 Instant now(){return Instant.now();}
 private record Stored(String actor,UUID cluster,UUID artifact,String version,List<String> hosts,Instant expires,Map<String,JavaUpgradeJobHandler.Approval> approvals) {}
 public record Preview(UUID previewId,Instant expiresAt,Map<String,JsonNode> hosts) {}
 private static List<String> targets(List<String> hosts){
  if(hosts==null||hosts.isEmpty()||hosts.size()>100||hosts.stream().anyMatch(h->h==null||h.isBlank()))throw new IllegalArgumentException("Select Kafka hosts.");
  return hosts.stream().distinct().sorted().toList();
 }
 public Preview preview(String actor,UUID cluster,UUID artifact,String version,List<String> hosts){
  if(actor==null||actor.isBlank())throw new IllegalArgumentException("Authenticated user required.");
  pending.entrySet().removeIf(e->!e.getValue().expires().isAfter(now()));
  if(pending.size()>=1024)throw new IllegalStateException("Too many pending previews. Try again later.");
  var selected=targets(hosts);var plans=upgrade.assess(cluster,artifact,selected,version);
  var approvals=new LinkedHashMap<String,JavaUpgradeJobHandler.Approval>();
  plans.forEach((host,plan)->approvals.put(host,new JavaUpgradeJobHandler.Approval(plan.path("mode").asText(),plan.path("fingerprint").asText())));
  if(!approvals.keySet().equals(new HashSet<>(selected)))throw new IllegalStateException("Incomplete host preview.");
  UUID id=UUID.randomUUID();Instant expiry=now().plusSeconds(600);
  pending.put(id,new Stored(actor,cluster,artifact,version,selected,expiry,Map.copyOf(approvals)));
  return new Preview(id,expiry,plans);
 }
 public UUID confirm(String actor,UUID previewId,UUID cluster,UUID artifact,String version,List<String> hosts){
  Stored plan=previewId==null?null:pending.get(previewId);
  if(plan==null||!plan.expires().isAfter(now()))throw new IllegalArgumentException("Preview missing or expired. Refresh and confirm again.");
  if(!Objects.equals(actor,plan.actor())||!Objects.equals(cluster,plan.cluster())||!Objects.equals(artifact,plan.artifact())||!Objects.equals(version,plan.version())||!targets(hosts).equals(plan.hosts()))throw new IllegalArgumentException("Selection differs from confirmed preview. Refresh preview.");
  if(!pending.remove(previewId,plan))throw new IllegalStateException("Preview already submitted. Check Jobs before retrying.");
  return upgrade.scheduleConfirmed(cluster,artifact,plan.hosts(),version,plan.approvals());
 }
}

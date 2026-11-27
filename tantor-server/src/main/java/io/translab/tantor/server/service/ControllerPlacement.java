package io.translab.tantor.server.service;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;

final class ControllerPlacement {
    private ControllerPlacement() {}

    static void validate(KafkaExpansionPlan plan, Map<String, String> domains) {
        var hosts = new HashSet<String>();
        var addresses = new HashSet<String>();
        var occupancy = new HashMap<String, Integer>();
        for (var voter : plan.voters()) {
            var member = plan.participants().stream()
                    .filter(participant -> participant.nodeId() == voter.nodeId() && participant.role().contains("controller"))
                    .findFirst().orElseThrow(() -> new IllegalStateException("A controller voter is missing from placement inventory."));
            if (!hosts.add(member.hostId()) || !addresses.add(member.hostIp()))
                throw new IllegalStateException("Existing controller voters share a host or address; resolve the placement before adding a controller.");
            if (!domains.isEmpty()) occupancy.merge(domain(domains, member.hostId()), 1, Integer::sum);
        }
        if (hosts.contains(plan.candidateHostId()) || addresses.contains(plan.candidateIp()))
            throw new IllegalStateException("The new controller must run on a host and address separate from existing voters.");
        if (domains.isEmpty()) return;

        // Full mapping is required once an administrator has enabled physical-domain policy.
        String candidateDomain = domain(domains, plan.candidateHostId());
        validateDomains(occupancy, candidateDomain);
    }

    static void validateDomains(Map<String, Integer> occupancy, String candidateDomain) {
        int existingCount = occupancy.values().stream().mapToInt(Integer::intValue).sum();
        int plannedCount = existingCount + 1;
        int existingMajority = existingCount / 2 + 1;
        int plannedMajority = plannedCount / 2 + 1;
        for (var existing : occupancy.entrySet()) {
            int lostBefore = existing.getValue();
            int lostAfter = lostBefore + (existing.getKey().equals(candidateDomain) ? 1 : 0);
            if (existingCount - lostBefore >= existingMajority && plannedCount - lostAfter < plannedMajority)
                throw new IllegalStateException("The planned quorum would lose its majority if failure domain "
                        + existing.getKey() + " went offline. Choose a controller host in another domain.");
        }
    }

    private static String domain(Map<String, String> domains, String hostId) {
        String value = domains.get(hostId);
        if (value == null || value.isBlank())
            throw new IllegalStateException("Controller failure-domain inventory is missing for host " + hostId + ".");
        return value.strip();
    }
}

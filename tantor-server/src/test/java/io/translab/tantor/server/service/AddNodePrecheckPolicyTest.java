package io.translab.tantor.server.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.web.server.ResponseStatusException;
import io.translab.tantor.server.dto.AddNodeReadiness.Check;
import static org.junit.jupiter.api.Assertions.*;

class AddNodePrecheckPolicyTest {
    private final ObjectMapper mapper = new ObjectMapper();

    @Test void addingAFourthVoterCannotRemoveAnExistingDomainFailureTolerance() {
        var current = Map.of("rack-a", 1, "rack-b", 1, "rack-c", 1);
        assertThrows(IllegalStateException.class, () -> ControllerPlacement.validateDomains(current, "rack-a"));
        assertDoesNotThrow(() -> ControllerPlacement.validateDomains(current, "rack-d"));
        assertDoesNotThrow(() -> ControllerPlacement.validateDomains(Map.of("rack-a", 1), "rack-b"));
    }

    @Test void configuredCapacityMinimumsRequireBothMeasuredSamples() {
        var oldAgent = mapper.createObjectNode().put("availableMemoryKiB", 8388608);
        assertTrue(BrokerCapacityEvidence.meets(oldAgent, 0, 0));
        assertFalse(BrokerCapacityEvidence.meets(oldAgent, 20, 5));
        var sample = oldAgent.put("diskWriteMiBps", 23.4).put("brokerNetworkMiBps", 8.5);
        assertTrue(BrokerCapacityEvidence.meets(sample, 20, 5));
        assertFalse(BrokerCapacityEvidence.meets(sample, 24, 5));
        assertFalse(BrokerCapacityEvidence.meets(sample, 20, 9));
    }

    @Test void packageStagingRequiresFreshCandidateEvidenceAndAnObservedPackageBlocker() {
        var evidence = List.of(check("C09", "PASS"), check("C12", "PASS"), check("C13", "PASS"), check("C14", "FAIL"));
        assertDoesNotThrow(() -> AddNodePackageStaging.requireCandidate("BLOCKED", evidence));
        assertThrows(ResponseStatusException.class, () -> AddNodePackageStaging.requireCandidate("EXPIRED", evidence));
        assertThrows(ResponseStatusException.class, () -> AddNodePackageStaging.requireCandidate("BLOCKED", evidence.subList(1, 4)));
        assertThrows(ResponseStatusException.class, () -> AddNodePackageStaging.requireCandidate("BLOCKED", evidence.subList(0, 3)));
    }

    private static Check check(String code, String status) {
        return new Check(code, code, "COMMON", status, "expected", "observed", "", Instant.now(), "AGENT");
    }
}

package io.translab.tantor.server.service;

import com.fasterxml.jackson.databind.JsonNode;

final class BrokerCapacityEvidence {
    private BrokerCapacityEvidence() {}

    static boolean meets(JsonNode observed, int disk, int network) {
        return meets(observed.path("diskWriteMiBps"), disk)
                && meets(observed.path("brokerNetworkMiBps"), network);
    }

    private static boolean meets(JsonNode measured, int required) {
        return required == 0 || measured.isNumber() && Double.isFinite(measured.asDouble())
                && measured.asDouble() >= required;
    }
}

package io.translab.tantor.server.service;

/** Configuration completed, but an approved service start and runtime verification are still required. */
public class JavaUpgradeAwaitingVerification extends IllegalStateException {
    private final String output;

    public JavaUpgradeAwaitingVerification(String output) {
        super("Java configuration saved; runtime verification is pending for originally stopped Kafka services. "
                + "Services were not started automatically. An approved start and JVM/service/cluster health verification are required before full success.");
        this.output = output;
    }

    public String output() { return output; }

    public static boolean reportedBy(String output) {
        return output != null && output.lines().anyMatch(line -> line.startsWith("CONFIGURED_PENDING_START_VERIFICATION:"));
    }
}

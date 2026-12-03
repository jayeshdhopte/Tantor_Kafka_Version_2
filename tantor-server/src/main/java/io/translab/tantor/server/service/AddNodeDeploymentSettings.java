package io.translab.tantor.server.service;

import java.nio.file.Path;
import java.util.*;

/** Candidate settings frozen into Add Node plans. Identity and Kafka version remain server-owned. */
@com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
public record AddNodeDeploymentSettings(String installPath, String configDirectory, String javaHome,
        String runtimeUser, List<String> brokerDataPaths, String brokerMetadataPath, String brokerLogPath,
        String brokerHeapXmx, List<String> controllerDataPaths, String controllerMetadataPath,
        String controllerLogPath, String controllerHeapXmx, String artifactsDirectory,
        String brokerHeapXms, String controllerHeapXms, Integer brokerPort, Integer controllerPort,
        Integer brokerJmxPort, Integer controllerJmxPort, Map<String,String> brokerProperties,
        Map<String,String> controllerProperties) {
    public AddNodeDeploymentSettings {
        brokerDataPaths=brokerDataPaths==null?List.of():List.copyOf(brokerDataPaths);
        controllerDataPaths=controllerDataPaths==null?List.of():List.copyOf(controllerDataPaths);
        brokerProperties=brokerProperties==null?null:Map.copyOf(brokerProperties);
        controllerProperties=controllerProperties==null?null:Map.copyOf(controllerProperties);
    }
    public AddNodeDeploymentSettings(String installPath, String configDirectory, String javaHome,
            String runtimeUser, List<String> brokerDataPaths, String brokerMetadataPath, String brokerLogPath,
            String brokerHeapXmx, List<String> controllerDataPaths, String controllerMetadataPath,
            String controllerLogPath, String controllerHeapXmx) {
        this(installPath, configDirectory, javaHome, runtimeUser, brokerDataPaths, brokerMetadataPath,
                brokerLogPath, brokerHeapXmx, controllerDataPaths, controllerMetadataPath, controllerLogPath,
                controllerHeapXmx, null, null, null, null, null, null, null, null, null);
    }

    public AddNodeDeploymentSettings withRuntimeDefaults(String defaultJavaHome, String defaultRuntimeUser) {
        String configuration = configDirectory == null ? installPath + "/config" : configDirectory;
        return new AddNodeDeploymentSettings(installPath, configuration, javaHome == null ? defaultJavaHome : javaHome,
                runtimeUser == null ? defaultRuntimeUser : runtimeUser, brokerDataPaths, brokerMetadataPath,
                brokerLogPath, brokerHeapXmx, controllerDataPaths, controllerMetadataPath, controllerLogPath,
                controllerHeapXmx, artifactsDirectory, brokerHeapXms, controllerHeapXms, brokerPort, controllerPort,
                brokerJmxPort, controllerJmxPort, brokerProperties, controllerProperties);
    }
    AddNodeDeploymentSettings withJavaHome(String selected) {
        return new AddNodeDeploymentSettings(installPath, configDirectory, selected, runtimeUser, brokerDataPaths,
                brokerMetadataPath, brokerLogPath, brokerHeapXmx, controllerDataPaths, controllerMetadataPath,
                controllerLogPath, controllerHeapXmx, artifactsDirectory, brokerHeapXms, controllerHeapXms,
                brokerPort, controllerPort, brokerJmxPort, controllerJmxPort, brokerProperties, controllerProperties);
    }

    static String verifiedJavaHome(String configured, List<io.translab.tantor.server.dto.AddNodeReadiness.Check> checks) {
        for (var check : checks) {
            if ("C16".equals(check.code()) && "PASS".equals(check.status()) && "AGENT".equals(check.source())
                    && check.observed() instanceof Map<?, ?> observation) {
                if (!(observation.get("javaHome") instanceof String home) || !KafkaExpansionPlan.javaHomePath(home)) {
                    throw new IllegalArgumentException("Agent reported an invalid Java home.");
                }
                return home;
            }
        }
        return configured;
    }
    public boolean customMinimumHeap() { return brokerHeapXms != null || controllerHeapXms != null; }
    public void validate() {
        for(String p:List.of(installPath,configDirectory,brokerLogPath,controllerMetadataPath,controllerLogPath)) approvedPath(p);
        if(brokerMetadataPath==null)throw new IllegalArgumentException("Broker metadata path must be explicit (empty uses the first data directory).");
        if(!brokerMetadataPath.isEmpty())approvedPath(brokerMetadataPath);
        if(!KafkaExpansionPlan.javaHomePath(javaHome))throw new IllegalArgumentException("JAVA_HOME is outside the approved runtime paths.");
        if(runtimeUser==null||!runtimeUser.matches("[a-z_][a-z0-9_-]*[$]?"))throw new IllegalArgumentException("Invalid runtime user.");
        KafkaExpansionPlan.heapBytes(brokerHeapXmx);KafkaExpansionPlan.heapBytes(controllerHeapXmx);
        validateMinimumHeap(brokerHeapXms,brokerHeapXmx);
        validateMinimumHeap(controllerHeapXms,controllerHeapXmx);
        if(artifactsDirectory!=null)approvedPath(artifactsDirectory);
        validatePort(brokerPort,false);validatePort(controllerPort,false);
        validatePort(brokerJmxPort,true);validatePort(controllerJmxPort,true);
        validateProperties(brokerProperties, BROKER_OVERRIDES);
        validateProperties(controllerProperties, CONTROLLER_OVERRIDES);
        for(var paths:List.of(brokerDataPaths,controllerDataPaths)) {
            if(paths.isEmpty()||paths.size()>16||new HashSet<>(paths).size()!=paths.size())throw new IllegalArgumentException("Provide 1–16 distinct data paths per process.");
            paths.forEach(AddNodeDeploymentSettings::approvedPath);
        }
        var storage=new ArrayList<>(brokerDataPaths);storage.addAll(controllerDataPaths);
        if(!brokerMetadataPath.isEmpty()&&!brokerDataPaths.contains(brokerMetadataPath))storage.add(brokerMetadataPath);
        if(!controllerDataPaths.contains(controllerMetadataPath))storage.add(controllerMetadataPath);
        for(int i=0;i<storage.size();i++) {
            for(int j=i+1;j<storage.size();j++)if(overlap(storage.get(i),storage.get(j)))throw new IllegalArgumentException("Broker/controller storage paths must be isolated.");
            for(String runtime:List.of(installPath,configDirectory,javaHome,brokerLogPath,controllerLogPath))if(overlap(storage.get(i),runtime))throw new IllegalArgumentException("Storage overlaps configuration, logs or runtime.");
        }
        if(overlap(brokerLogPath,controllerLogPath))throw new IllegalArgumentException("Broker and controller log paths must be isolated.");
        for(String log:List.of(brokerLogPath,controllerLogPath))for(String runtime:List.of(installPath,configDirectory,javaHome))if(overlap(log,runtime))throw new IllegalArgumentException("Logs overlap configuration or runtime.");
        if(overlap(configDirectory,javaHome)||overlap(installPath,javaHome))throw new IllegalArgumentException("Kafka paths overlap JAVA_HOME.");
        for(String dir:List.of("bin","libs"))if(overlap(configDirectory,installPath+"/"+dir))throw new IllegalArgumentException("Configuration overlaps Kafka executables.");
        // A configuration subdirectory of the installation is the normal deployment convention.
        if(overlap(configDirectory,installPath)&&!configDirectory.startsWith(installPath+"/"))throw new IllegalArgumentException("Configuration may be below the installation, never its ancestor.");
    }
    private static final Set<String> BROKER_OVERRIDES = Set.of(
            "num.partitions", "auto.create.topics.enable", "message.max.bytes", "replica.fetch.max.bytes",
            "fetch.message.max.bytes", "socket.request.max.bytes", "log.segment.bytes", "log.retention.hours",
            "log.retention.check.interval.ms", "num.replica.fetchers", "replica.lag.time.max.ms",
            "num.network.threads", "num.io.threads", "socket.send.buffer.bytes", "socket.receive.buffer.bytes",
            "group.initial.rebalance.delay.ms");
    private static final Set<String> CONTROLLER_OVERRIDES = Set.of(
            "controller.quorum.election.timeout.ms", "controller.quorum.fetch.timeout.ms",
            "controller.quorum.election.backoff.max.ms", "controller.quorum.request.timeout.ms",
            "metadata.log.segment.bytes", "metadata.log.segment.ms", "metadata.max.retention.bytes",
            "metadata.max.retention.ms", "num.network.threads", "num.io.threads",
            "socket.send.buffer.bytes", "socket.receive.buffer.bytes", "socket.request.max.bytes");
    private static final Set<String> ALLOW_UNLIMITED = Set.of(
            "log.retention.hours", "metadata.max.retention.bytes", "metadata.max.retention.ms",
            "socket.send.buffer.bytes", "socket.receive.buffer.bytes");
    private static final Set<String> LONG_OVERRIDES = Set.of(
            "log.retention.check.interval.ms", "replica.lag.time.max.ms",
            "metadata.log.segment.ms", "metadata.max.retention.bytes", "metadata.max.retention.ms");

    private static void validateProperties(Map<String, String> properties, Set<String> allowed) {
        if (properties == null) return;
        for (var property : properties.entrySet()) {
            var key = property.getKey();
            var value = property.getValue();
            if (!allowed.contains(key)) throw new IllegalArgumentException("Add Node cannot override " + key + " for this role.");
            if (key.equals("auto.create.topics.enable")) {
                if (!value.equals("true") && !value.equals("false"))
                    throw new IllegalArgumentException(key + " must be true or false.");
                continue;
            }
            long amount;
            try {
                if (!value.matches("-?[0-9]{1,19}")) throw new NumberFormatException();
                amount = Long.parseLong(value);
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException(key + " must be an integer.");
            }
            if (amount == -1 && ALLOW_UNLIMITED.contains(key)) continue;
            long minimum = switch (key) {
                case "group.initial.rebalance.delay.ms", "metadata.max.retention.bytes", "metadata.max.retention.ms" -> 0;
                case "log.segment.bytes", "metadata.log.segment.bytes" -> 14;
                default -> 1;
            };
            long maximum = switch (key) {
                case "num.network.threads", "num.io.threads" -> 256;
                default -> LONG_OVERRIDES.contains(key) ? Long.MAX_VALUE : Integer.MAX_VALUE;
            };
            if (amount < minimum || amount > maximum)
                throw new IllegalArgumentException(key + " must be between " + minimum + " and " + maximum + ".");
        }
    }
    public Map<String,String> applyOverrides(String role, Map<String,String> inherited) {
        var overrides="controller".equals(role)?controllerProperties:brokerProperties;
        if (overrides==null||overrides.isEmpty()) return inherited;
        var effective=new TreeMap<>(inherited);
        effective.putAll(overrides);
        return effective;
    }
    private static void validateMinimumHeap(String minimum, String maximum) {
        if (minimum != null && KafkaExpansionPlan.heapBytes(minimum) > KafkaExpansionPlan.heapBytes(maximum))
            throw new IllegalArgumentException("Minimum heap cannot exceed maximum heap.");
    }
    private static void validatePort(Integer port, boolean monitoring) {
        if (port != null && (port < (monitoring ? 0 : 1024) || port > 65535))
            throw new IllegalArgumentException("Port must be within the allowed range.");
    }
    public static void approvedPath(String value) {
        if(value==null||!value.matches("/(?:opt|var|data|srv|app)/[A-Za-z0-9_./-]+")||value.endsWith("/")||!Path.of(value).normalize().toString().replace('\\','/').equals(value))throw new IllegalArgumentException("Path must be canonical and below /opt, /var, /data, /srv or /app: "+value);
    }
    private static boolean overlap(String a,String b){return a.equals(b)||a.startsWith(b+"/")||b.startsWith(a+"/");}
}

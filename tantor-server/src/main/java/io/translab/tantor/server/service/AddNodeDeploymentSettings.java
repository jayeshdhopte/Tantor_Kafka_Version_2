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
        validateProperties(brokerProperties);validateProperties(controllerProperties);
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
    private static void validateProperties(Map<String,String> properties) {
        if (properties==null) return;
        var permitted=Set.of("num.network.threads","num.io.threads");
        if(!permitted.containsAll(properties.keySet())||properties.values().stream().anyMatch(value->!value.matches("[1-9][0-9]{0,3}")||Integer.parseInt(value)>256))
            throw new IllegalArgumentException("Kafka thread overrides must be between 1 and 256 and use a supported property.");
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

import type { AddNodeRole } from './kafkaDeploymentRoles';

export type DeploymentSettings = {
  installPath: string; configDirectory?: string; javaHome?: string; runtimeUser?: string;
  brokerDataPaths: string[]; brokerMetadataPath: string; brokerLogPath: string; brokerHeapXmx: string;
  controllerDataPaths: string[]; controllerMetadataPath: string; controllerLogPath: string; controllerHeapXmx: string;
  artifactsDirectory?: string; brokerHeapXms?: string; controllerHeapXms?: string;
  brokerPort?: number; controllerPort?: number; brokerJmxPort?: number; controllerJmxPort?: number;
  brokerProperties?: Record<string, string>; controllerProperties?: Record<string, string>;
};

export function addNodeSettingsRequest(settings: DeploymentSettings, role: AddNodeRole) {
  const profile = { ...settings };
  delete profile.configDirectory;
  delete profile.javaHome;
  delete profile.runtimeUser;
  return {
    ...profile,
    artifactsDirectory: settings.artifactsDirectory || undefined,
    brokerHeapXms: role === 'controller' ? undefined : settings.brokerHeapXms || undefined,
    controllerHeapXms: role === 'broker' ? undefined : settings.controllerHeapXms || undefined,
    brokerPort: role === 'controller' ? undefined : settings.brokerPort,
    controllerPort: role === 'broker' ? undefined : settings.controllerPort,
    controllerJmxPort: role === 'broker' ? undefined : settings.controllerJmxPort,
    brokerJmxPort: role === 'controller' ? undefined : settings.brokerJmxPort,
    brokerProperties: role === 'controller' ? undefined : settings.brokerProperties,
    controllerProperties: role === 'broker' ? undefined : settings.controllerProperties,
  };
}

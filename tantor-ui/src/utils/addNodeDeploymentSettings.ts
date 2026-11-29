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

export function packageStageAvailable(status: string | undefined, checks: { code: string; status: string }[]) {
  return status === 'BLOCKED'
    && ['C09', 'C12', 'C13'].every(code => checks.some(check => check.code === code && check.status === 'PASS'))
    && checks.some(check => (check.code === 'C14' || check.code === 'B10') && check.status === 'FAIL');
}

export function selectedProcesses(role: AddNodeRole): ('broker' | 'controller')[] {
  return role === 'separate' ? ['broker', 'controller'] : [role];
}

export type PortSettings = Pick<DeploymentSettings, 'brokerPort' | 'controllerPort' | 'brokerJmxPort' | 'controllerJmxPort'>;

export function inheritedPortSettings(config?: Record<string, unknown>): PortSettings {
  const port = (...keys: string[]) => keys.map(key => Number(config?.[key] ?? NaN))
    .find(value => Number.isInteger(value) && value >= 0 && value <= 65535);
  return {
    brokerPort: port('broker_port', 'listener_port'),
    controllerPort: port('controller_port'),
    brokerJmxPort: port('jmx_port', 'broker_jmx_port'),
    controllerJmxPort: port('controller_jmx_port'),
  };
}

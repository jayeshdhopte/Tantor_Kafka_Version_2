import type { ReactNode } from 'react';
import type { AddNodeRole } from '../utils/kafkaDeploymentRoles';

export type DeploymentSettings = {
  installPath: string; configDirectory: string; javaHome: string; runtimeUser: string;
  brokerDataPaths: string[]; brokerMetadataPath: string; brokerLogPath: string; brokerHeapXmx: string;
  controllerDataPaths: string[]; controllerMetadataPath: string; controllerLogPath: string; controllerHeapXmx: string;
};

export function AddNodeDeploymentSettings({ value, onChange, disabled, role, children }: {
  value: DeploymentSettings; onChange: (value: DeploymentSettings) => void; disabled: boolean; role: AddNodeRole; children?: ReactNode;
}) {
  const field = (key: keyof DeploymentSettings, label: string, help?: string) => <label key={key}>{label}
    <input aria-label={label} value={Array.isArray(value[key]) ? (value[key] as string[]).join(',') : value[key]}
      disabled={disabled} onChange={event => onChange({ ...value, [key]: key.endsWith('DataPaths') ? event.target.value.split(',') : event.target.value })} />
    {help && <small>{help}</small>}
  </label>;
  return <details className="add-node-identity">
    <summary>Deployment settings</summary>
    <fieldset disabled={disabled} className="add-node-deployment-settings">
      <p>These settings apply to the new host. Use approved absolute paths.</p>
      <div className="add-node-fields">
        {field('installPath', 'Install directory')}
        {field('configDirectory', 'Configuration directory')}
        {field('javaHome', 'JAVA_HOME')}
        {field('runtimeUser', 'Runtime user')}
        {role !== 'controller' && <>
          {field('brokerDataPaths', 'Broker data directory', 'Separate multiple paths with commas.')}
          {field('brokerMetadataPath', 'Broker metadata directory', 'Defaults to the first data directory.')}
          {field('brokerLogPath', 'Broker log directory')}
          {field('brokerHeapXmx', 'Broker maximum heap')}
        </>}
        {role !== 'broker' && <>
          {field('controllerDataPaths', 'Controller data directory', 'Separate multiple paths with commas.')}
          {field('controllerMetadataPath', 'Controller metadata directory')}
          {field('controllerLogPath', 'Controller log directory')}
          {field('controllerHeapXmx', 'Controller maximum heap')}
        </>}
        {children}
      </div>
    </fieldset>
  </details>;
}

export function AddNodeConfigurationSummary({ value, role }: { value: DeploymentSettings; role: AddNodeRole }) {
  return <>
    <dt>Install directory</dt><dd>{value.installPath}</dd>
    <dt>Configuration directory</dt><dd>{value.configDirectory}</dd>
    <dt>Runtime</dt><dd>{value.runtimeUser} · {value.javaHome}</dd>
    {role !== 'controller' && <><dt>Broker</dt><dd><strong>broker.service · broker.properties</strong><small>Data {value.brokerDataPaths.join(', ')} · logs {value.brokerLogPath} · heap {value.brokerHeapXmx}</small></dd></>}
    {role !== 'broker' && <><dt>Controller</dt><dd><strong>controller.service · controller.properties</strong><small>Data {value.controllerDataPaths.join(', ')} · metadata {value.controllerMetadataPath} · logs {value.controllerLogPath} · heap {value.controllerHeapXmx}</small></dd></>}
  </>;
}

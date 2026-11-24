import { useEffect, useRef, useState, type ReactNode } from 'react';
import { FileText } from 'lucide-react';
import type { AddNodeRole } from '../utils/kafkaDeploymentRoles';

import type { DeploymentSettings } from '../utils/addNodeDeploymentSettings';

function ProfileFields({ value, onChange, role, config = false }: {
  value: DeploymentSettings; onChange: (settings: DeploymentSettings) => void; role: AddNodeRole; config?: boolean;
}) {
  const field = (key: Exclude<keyof DeploymentSettings, 'brokerProperties' | 'controllerProperties'>, label: string, options: { port?: boolean; placeholder?: string } = {}) => <label>{label}
    <input type={options.port ? 'number' : 'text'} placeholder={options.placeholder} value={Array.isArray(value[key]) ? value[key].join(',') : value[key] ?? ''}
      onChange={event => {
        const text = event.target.value;
        onChange({ ...value, [key]: options.port ? text === '' ? undefined : Number(text) : key.endsWith('DataPaths') ? text.split(',') : text });
      }} />
  </label>;
  const processes: ('broker' | 'controller')[] = role === 'separate' ? ['broker', 'controller'] : [role];
  return <>
    <div className="add-node-fields">
      {field('installPath', 'Install Directory')}
      {field('artifactsDirectory', 'Artifacts Directory', { placeholder: 'Use the host’s cached artifact' })}
    </div>
    {processes.map(process => {
      const roleName = process === 'broker' ? 'Broker' : 'Controller';
      const propertiesKey = process === 'broker' ? 'brokerProperties' : 'controllerProperties';
      return <fieldset key={process} className="add-node-process-settings">
        <legend>{roleName}</legend>
        <div className="add-node-fields">
          {field(`${process}DataPaths`, `${roleName} Data Directory`)}
          {field(`${process}LogPath`, `${roleName} Log Directory`)}
          {field(`${process}HeapXms`, `${roleName} Min Heap`, { placeholder: 'JVM default' })}
          {field(`${process}HeapXmx`, `${roleName} Max Heap`)}
          {field(`${process}Port`, `${roleName} Port`, { port: true, placeholder: 'Inherit' })}
          {field(`${process}JmxPort`, `${roleName} JMX Port`, { port: true, placeholder: 'Inherit' })}
          {config && field(`${process}MetadataPath`, `${roleName} Metadata Directory`)}
          {config && ['num.network.threads', 'num.io.threads'].map(property => <label key={property}>{property}
            <input type="number" min={1} max={256} placeholder="Inherit" value={value[propertiesKey]?.[property] ?? ''} onChange={event => {
              const overrides = { ...value[propertiesKey] };
              if (event.target.value) overrides[property] = event.target.value;
              else delete overrides[property];
              onChange({ ...value, [propertiesKey]: Object.keys(overrides).length ? overrides : undefined });
            }} />
          </label>)}
        </div>
      </fieldset>;
    })}
  </>;
}
export function AddNodeDeploymentSettings({ value, onChange, disabled, role, children }: {
  value: DeploymentSettings; onChange: (value: DeploymentSettings) => void; disabled: boolean; role: AddNodeRole; children?: ReactNode;
}) {
  const [draft, setDraft] = useState<DeploymentSettings | null>(null);
  const dialog = useRef<HTMLDialogElement>(null);
  useEffect(() => { if (draft && dialog.current && !dialog.current.open) dialog.current.showModal(); }, [draft]);
  return <fieldset disabled={disabled} className="add-node-deployment-settings">
    <div className="add-node-settings-heading">
      <h3>Deployment Paths</h3>
      <button type="button" className="add-node-button" onClick={() => setDraft(value)}><FileText size={16} /> Config</button>
    </div>
    <ProfileFields value={value} onChange={onChange} role={role} />
    {children && <details className="add-node-identity"><summary>Host and artifact options</summary><div className="add-node-fields">{children}</div></details>}
    {draft && <dialog aria-label="Kafka configuration" className="add-node-config-dialog" ref={dialog} onCancel={() => setDraft(null)}>
      <h3>Kafka configuration</h3>
      <p>Configuration files are written under <code>{draft.installPath}/config</code>.</p>
      <ProfileFields value={draft} onChange={setDraft} role={role} config />
      <div className="add-node-footer">
        <button type="button" className="add-node-button" onClick={() => setDraft(null)}>Cancel</button>
        <button type="button" className="add-node-button primary" onClick={() => { onChange(draft); setDraft(null); }}>Save</button>
      </div>
    </dialog>}
  </fieldset>;
}

export function AddNodeConfigurationSummary({ value, role }: { value: DeploymentSettings; role: AddNodeRole }) {
  const processes: ('broker' | 'controller')[] = role === 'separate' ? ['broker', 'controller'] : [role];
  return <>
    <dt>Install Directory</dt><dd>{value.installPath}</dd>
    <dt>Configuration</dt><dd>{value.installPath}/config</dd>
    <dt>Artifacts Directory</dt><dd>{value.artifactsDirectory || 'Host cache'}</dd>
    {processes.map(process => <ProcessSummary key={process} process={process} value={value} />)}
  </>;
}

function ProcessSummary({ process, value }: { process: 'broker' | 'controller'; value: DeploymentSettings }) {
  return <>
    <dt>{process === 'broker' ? 'Broker' : 'Controller'}</dt>
    <dd><strong>{process}.service · {process}.properties</strong>
      <small>Data {value[`${process}DataPaths`].join(', ')} · logs {value[`${process}LogPath`]}</small>
      <small>Heap {value[`${process}HeapXms`] || 'JVM default'} to {value[`${process}HeapXmx`]} · port {value[`${process}Port`] ?? 'Inherited'} · JMX {value[`${process}JmxPort`] ?? 'Inherited'}</small>
    </dd>
  </>;
}

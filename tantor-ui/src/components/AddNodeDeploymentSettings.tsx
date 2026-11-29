import { validateServiceHeap } from './serviceConfiguration';
import { defaultCommonRows } from '../utils/kafkaConfiguration';
import { useEffect, useRef, useState, type ReactNode } from 'react';
import { FileText, Settings2, X } from 'lucide-react';
import { KafkaPropertyTable, type PropertyRow } from './KafkaPropertyTable';
import { ADD_NODE_ROLES, type AddNodeRole } from '../utils/kafkaDeploymentRoles';
import { selectedProcesses, type DeploymentSettings } from '../utils/addNodeDeploymentSettings';
import '../pages/ClusterDeployment.css';

// Topic placement and quorum identities must continue to follow the existing cluster.
const CLUSTER_PROPERTIES = new Set([
  'default.replication.factor', 'min.insync.replicas', 'offsets.topic.replication.factor',
  'offsets.topic.num.partitions', 'transaction.state.log.replication.factor', 'transaction.state.log.min.isr',
]);
const THREAD_PROPERTIES = new Set(['num.network.threads', 'num.io.threads']);

type Process = 'broker' | 'controller';

type CandidateAddress = {
  registered: string;
  value: string;
  onChange: (value: string) => void;
};

export function AddNodeDeploymentSettings({
  value, onChange, disabled, role, hostName, candidateAddress, children, nodeActions,
}: {
  value: DeploymentSettings;
  onChange: (value: DeploymentSettings) => void;
  disabled: boolean;
  role: AddNodeRole;
  hostName?: string;
  candidateAddress?: CandidateAddress;
  children?: ReactNode;
  nodeActions?: ReactNode;
}) {
  const [draft, setDraft] = useState<{ settings: DeploymentSettings; address: string } | null>(null);
  const [editor, setEditor] = useState<'properties' | 'node'>('properties');
  const [configError, setConfigError] = useState('');
  const [tab, setTab] = useState<Process>(selectedProcesses(role)[0]);
  const dialog = useRef<HTMLDialogElement>(null);
  useEffect(() => {
    if (draft && dialog.current && !dialog.current.open) dialog.current.showModal();
  }, [draft]);

  const open = (mode: typeof editor) => {
    setEditor(mode);
    setConfigError('');
    setTab(selectedProcesses(role)[0]);
    setDraft({ settings: value, address: candidateAddress?.value ?? '' });
  };

  return <fieldset disabled={disabled} className="add-node-deployment-settings">
    <div className="add-node-settings-heading">
      <h3>Deployment Paths</h3>
    </div>
    <div className="add-node-fields">
      <label>Install Directory<input value={value.installPath} onChange={event => onChange({ ...value, installPath: event.target.value })} /></label>
      <label>Artifacts Directory<input placeholder="Use the host’s cached artifact" value={value.artifactsDirectory ?? ''}
        onChange={event => onChange({ ...value, artifactsDirectory: event.target.value })} /></label>
    </div>
    {selectedProcesses(role).map(process => {
      const label = process === 'broker' ? 'Broker' : 'Controller';
      return <fieldset key={process} className="add-node-process-settings">
        <legend>{label}</legend>
        <div className="add-node-fields">
          <label>{label} Data Directory<input value={value[`${process}DataPaths`].join(',')}
            onChange={event => onChange({ ...value, [`${process}DataPaths`]: event.target.value.split(',') })} /></label>
          <label>{label} Log Directory<input value={value[`${process}LogPath`]}
            onChange={event => onChange({ ...value, [`${process}LogPath`]: event.target.value })} /></label>
        </div>
      </fieldset>;
    })}
    {children && <details className="add-node-identity"><summary>Artifact options</summary><div className="add-node-fields">{children}</div></details>}
    <div className="add-node-config-action">
      <button type="button" className="cd-secondary-btn compact" disabled={!hostName}
        onClick={() => open('properties')}>
        <FileText size={16} /> Config
      </button>
      {nodeActions}
      <button type="button" className="cd-secondary-btn compact" disabled={!hostName} onClick={() => open('node')}>
        <Settings2 size={16} /> Node Configuration
      </button>
    </div>
    {draft && <dialog aria-label={editor === 'properties' ? 'Kafka configuration' : 'Node configuration'} className={'cd-config-modal add-node-service-config' + (editor === 'properties' ? ' common' : '')} ref={dialog} onCancel={() => setDraft(null)}>
      <form onSubmit={event => {
        event.preventDefault();
        for (const process of editor === 'node' ? selectedProcesses(role) : []) {
          const max = draft.settings[`${process}HeapXmx`];
          const min = draft.settings[`${process}HeapXms`] || max;
          const error = validateServiceHeap(min, max, process === 'broker' ? 'Broker' : 'Controller');
          if (error) {
            setTab(process);
            setConfigError(error);
            return;
          }
        }
        if (editor === 'node') {
          const ports = selectedProcesses(role).flatMap(process =>
            [draft.settings[`${process}Port`], draft.settings[`${process}JmxPort`]].filter(port => port !== undefined && port !== 0));
          if (new Set(ports).size !== ports.length) {
            setConfigError('Listener and JMX ports must be different on this host.');
            return;
          }
        }
        onChange(draft.settings);
        if (candidateAddress && draft.address !== candidateAddress.value) candidateAddress.onChange(draft.address);
        setDraft(null);
      }}>
        <div className="cd-config-modal-header">
          <div>
            <h2>{editor === 'properties' ? 'Kafka Properties' : 'Node Configuration'}</h2>
            <p>{hostName} · {ADD_NODE_ROLES.find(option => option.id === role)?.label}</p>
          </div>
          <button type="button" className="cd-icon-btn" onClick={() => setDraft(null)} aria-label="Close configuration"><X size={16} /></button>
        </div>
        <div className="cd-config-modal-body">
          {editor === 'properties' && <div className="cd-config-tabs" role="group" aria-label="Kafka properties files">
            {selectedProcesses(role).map(process => <button type="button" key={process}
              className={tab === process ? 'active' : ''} aria-pressed={tab === process} onClick={() => setTab(process)}>
              {process}.properties
            </button>)}
          </div>}
          {selectedProcesses(role).filter(process => editor === 'node' || process === tab).map(process => {
            const label = process === 'broker' ? 'Broker' : 'Controller';
            const propertiesKey = `${process}Properties` as const;
            const properties: PropertyRow[] = [
              ...defaultCommonRows(process, 'kraft').filter(row => row.key !== 'broker.rack').map(({ key }) => {
                const readOnly = CLUSTER_PROPERTIES.has(key);
                return {
                  key, value: readOnly ? 'Inherited from cluster' : draft.settings[propertiesKey]?.[key] ?? '',
                  placeholder: 'Inherit', useHostIp: false, readOnly,
                  ...(THREAD_PROPERTIES.has(key) ? { min: 1, max: 256 } : {}),
                };
              }),
            ];
            const setSetting = (key: keyof DeploymentSettings, value: string | number | undefined) =>
              setDraft({ ...draft, settings: { ...draft.settings, [key]: value } });
            return editor === 'node' ? <section className="cd-node-config-editor" key={process} aria-label={label + ' node settings'}>
              <div className="cd-node-config-top">
                <h3>{label}</h3>
                <div className="cd-config-controls">
                  <label className="cd-heap-field"><span>Min Heap</span>
                    <input aria-label={`${label} Min Heap`} placeholder="JVM default" value={draft.settings[`${process}HeapXms`] ?? ''}
                      onChange={event => setSetting(`${process}HeapXms`, event.target.value)} />
                  </label>
                  <label className="cd-heap-field"><span>Max Heap</span>
                    <input aria-label={`${label} Max Heap`} required value={draft.settings[`${process}HeapXmx`]}
                      onChange={event => setSetting(`${process}HeapXmx`, event.target.value)} />
                  </label>
                </div>
              </div>
              <div className="cd-node-port-grid">
                {([{ suffix: 'Port', label: 'Port', min: 1024 }, { suffix: 'JmxPort', label: 'JMX Port', min: 0 }] as const).map(port => {
                  const key = `${process}${port.suffix}` as const;
                  return <label className="cd-node-port-field" key={key}>
                    <span>{label} {port.label}</span>
                    <input type="number" min={port.min} max={65535} placeholder="Inherit" value={draft.settings[key] ?? ''}
                      onChange={event => setSetting(key, event.target.value === '' ? undefined : Number(event.target.value))} />
                  </label>;
                })}
              </div>
              <div className="cd-node-port-grid">
                {candidateAddress && process === selectedProcesses(role)[0] && <label className="cd-node-port-field">
                  <span>Candidate address</span>
                  <input required value={draft.address} onChange={event => setDraft({ ...draft, address: event.target.value })} />
                  {candidateAddress.registered && draft.address !== candidateAddress.registered &&
                    <button type="button" className="cd-secondary-btn compact" onClick={() => setDraft({ ...draft, address: candidateAddress.registered })}>
                      Use {candidateAddress.registered}
                    </button>}
                </label>}
                <label className="cd-node-port-field">
                  <span>{label} Metadata Directory</span>
                  <input value={draft.settings[`${process}MetadataPath`]} placeholder={process === 'broker' ? 'First data directory' : undefined}
                    onChange={event => setSetting(`${process}MetadataPath`, event.target.value)} />
                </label>
              </div>
            </section> : <section key={process} aria-label={process + '.properties'}><KafkaPropertyTable rows={properties}
              onChange={(key, value) => {
                const overrides = { ...draft.settings[propertiesKey] };
                if (value) overrides[key] = value;
                else delete overrides[key];
                setDraft({ ...draft, settings: { ...draft.settings, [propertiesKey]: Object.keys(overrides).length ? overrides : undefined } });
              }} /></section>;
          })}
        </div>
        {configError && <p role="alert" className="cd-node-port-error">{configError}</p>}
        <div className="cd-config-modal-footer">
          <button type="button" className="cd-secondary-btn" onClick={() => setDraft(null)}>Cancel</button>
          <button type="submit" className="cd-primary-btn">Save</button>
        </div>
      </form>
    </dialog>}
  </fieldset>;
}

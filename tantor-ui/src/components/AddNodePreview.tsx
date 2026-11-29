import { ChevronLeft } from 'lucide-react';
import type { ReactNode, Ref } from 'react';
import { ADD_NODE_ROLES, type AddNodeRole } from '../utils/kafkaDeploymentRoles';
import { selectedProcesses, type DeploymentSettings, type PortSettings } from '../utils/addNodeDeploymentSettings';
import { DeploymentPreviewNode } from './DeploymentPreviewNode';

export function AddNodePreview({ host, address, role, cluster, settings, inherited, artifactId, status }: {
  host: string;
  address?: string;
  role: AddNodeRole;
  cluster: { name: string; id: string; version?: string; mode?: string; environment?: string; controllerCount?: number };
  settings?: DeploymentSettings | null;
  inherited?: PortSettings;
  artifactId?: string;
  status: string;
}) {
  const selection = ADD_NODE_ROLES.find(option => option.id === role);
  return <>
    <section className="cd-panel cd-kraft-validation" aria-label="Cluster topology">
      <div className="cd-panel-title"><h2>Cluster Topology</h2></div>
      <div className="cd-kraft-facts">
        <div><span>Cluster</span><strong>{cluster.name}</strong></div>
        <div><span>Kafka cluster ID</span><strong>{cluster.id}</strong></div>
        <div><span>Kafka version</span><strong>{cluster.version || 'Not reported'}</strong></div>
        <div><span>Metadata mode</span><strong>{cluster.mode?.toLowerCase() === 'kraft' ? 'KRaft' : cluster.mode || 'Not reported'}</strong></div>
        {cluster.environment && <div><span>Environment</span><strong>{cluster.environment}</strong></div>}
        {cluster.controllerCount !== undefined && <div><span>Existing controllers</span><strong>{cluster.controllerCount}</strong></div>}
      </div>
    </section>
    <section className="cd-panel" aria-label="Nodes Selected for Deployment">
      <div className="cd-panel-title"><h2>Nodes Selected for Deployment</h2></div>
      <div className="cd-preview-list">
        <DeploymentPreviewNode host={host} address={address} role={selection?.label || role} detail={selection?.detail} status={status} />
      </div>
    </section>
    {settings && <section className="cd-panel" aria-label="Deployment Configuration">
      <div className="cd-panel-title"><h2>Deployment Configuration</h2></div>
      <div className="cd-kraft-facts">
        <div><span>Install Directory</span><strong>{settings.installPath}</strong></div>
        {settings.artifactsDirectory && <div><span>Artifacts Directory</span><strong>{settings.artifactsDirectory}</strong></div>}
        {artifactId?.trim() && <div><span>Approved artifact ID</span><strong>{artifactId}</strong></div>}
      </div>
      <div className="cd-kraft-table-wrap">
        <table className="cd-kraft-table">
          <thead><tr><th>Process</th><th>Directories</th><th>Heap</th><th>Ports</th></tr></thead>
          <tbody>{selectedProcesses(role).map(process => {
            const name = process === 'broker' ? 'Broker' : 'Controller';
            const listener = settings[`${process}Port`] ?? inherited?.[`${process}Port`];
            const jmx = settings[`${process}JmxPort`] ?? inherited?.[`${process}JmxPort`];
            return <tr key={process}>
              <td><strong>{name}</strong><small>{process}.properties</small></td>
              <td><small>Data {settings[`${process}DataPaths`].join(', ')}</small><small>Logs {settings[`${process}LogPath`]}</small>
                {settings[`${process}MetadataPath`] && <small>Metadata {settings[`${process}MetadataPath`]}</small>}</td>
              <td><small>Min {settings[`${process}HeapXms`] || 'JVM default'}</small><small>Max {settings[`${process}HeapXmx`]}</small></td>
              <td><small>Listener {listener ?? 'Inherited'}</small><small>JMX {jmx === 0 ? 'Off' : jmx ?? 'Inherited'}</small></td>
            </tr>;
          })}</tbody>
        </table>
      </div>
      {selectedProcesses(role).map(process => {
        const properties = Object.entries(settings[`${process}Properties`] || {});
        return properties.length > 0 && <details className="cd-prereq-card add-node-property-preview" key={process}>
          <summary>{process}.properties overrides</summary>
          <dl>{properties.map(([key, value]) => <div key={key}><dt>{key}</dt><dd>{value}</dd></div>)}</dl>
        </details>;
      })}
    </section>}
  </>;
}

export function AddNodePreviewHeader({ id, heading, onBack, backDisabled, actions }: {
  id: string;
  heading: Ref<HTMLHeadingElement>;
  onBack: () => void;
  backDisabled?: boolean;
  actions?: ReactNode;
}) {
  return <header className="cd-header add-node-preview-header">
    <div>
      <div className="add-node-preview-title">
        <button type="button" className="cd-icon-btn" aria-label="Edit node details" onClick={onBack} disabled={backDisabled}>
          <ChevronLeft size={24} />
        </button>
        <h1 id={id} ref={heading} tabIndex={-1}>Topology &amp; Configuration Preview</h1>
      </div>
      <p>Review the selected node and run prerequisites before deploying.</p>
    </div>
    <div className="cd-header-side">
      <div className="cd-stage-tabs" aria-label="Add Node steps">
        <button type="button" onClick={onBack} disabled={backDisabled}>Details</button>
        <span className="active" aria-current="step">Preview</span>
      </div>
      {actions}
    </div>
  </header>;
}

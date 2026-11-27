import { ADD_NODE_ROLES, type AddNodeRole } from '../utils/kafkaDeploymentRoles';
import type { DeploymentSettings } from '../utils/addNodeDeploymentSettings';
import { AddNodeConfigurationSummary } from './AddNodeDeploymentSettings';

export function AddNodePreview({ host, address, role, clusterId, settings, artifactId }: {
  host: string; address?: string; role: AddNodeRole; clusterId: string; settings?: DeploymentSettings | null; artifactId?: string;
}) {
  const process = ADD_NODE_ROLES.find(option => option.id === role);
  return <section className="cd-panel" aria-label="Nodes Selected for Deployment">
    <div className="cd-panel-title"><h2>Nodes Selected for Deployment</h2></div>
    <div className="cd-preview-list">
      <div className="cd-preview-row add-node-preview-row">
        <div className="cd-node-main"><strong>{host}</strong><span>{address}</span></div>
        <div className="cd-role-copy"><strong>{process?.label}</strong><span>{process?.detail}</span></div>
      </div>
    </div>
    <dl className="add-node-review">
      <dt>Cluster ID</dt><dd><code>{clusterId}</code></dd>
      {artifactId?.trim() && <><dt>Approved artifact ID</dt><dd>{artifactId}</dd></>}
      {settings && <AddNodeConfigurationSummary value={settings} role={role} />}
    </dl>
  </section>;
}

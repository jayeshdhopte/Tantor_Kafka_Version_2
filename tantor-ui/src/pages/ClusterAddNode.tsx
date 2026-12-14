import { AddNodePortCheck } from '../components/AddNodePortCheck';
import { AddNodePackageStage } from '../components/AddNodePackageStage';
import { AddNodePreview, AddNodePreviewHeader } from '../components/AddNodePreview';
import { DowntimeContext, ControllerPrecheckContext, useControllerPrecheck } from '../components/ControllerPrecheckState';
import { AddNodePrecheckStatus } from '../components/AddNodePrecheckStatus';
import { packageStageAvailable, inheritedPortSettings, addNodeSettingsRequest, type DeploymentSettings } from '../utils/addNodeDeploymentSettings';
import { AgentConnectivityModal } from '../components/AgentConnectivityModal';
import { useEffect, useRef, useState } from 'react';
import { Link, useParams } from 'react-router-dom';
import { ArrowLeft, ArrowRight, CircleAlert, Info, Loader2, Plus, RefreshCw, ShieldCheck } from 'lucide-react';
import { usePermissions } from '../hooks/usePermissions';
import { useActiveClusterJobs } from '../hooks/useActiveClusterJobs';
import { useAddNodeReadiness } from '../hooks/useAddNodeReadiness';
import './ClusterAddNode.css';
import { AddNodeDeploymentSettings } from '../components/AddNodeDeploymentSettings';
import { BrokerAdditionPlanReview } from '../components/BrokerAdditionPlanReview';
import { ControllerAdditionPlanReview } from '../components/ControllerAdditionPlanReview';
import { SeparateProcessAdditionPlanReview } from '../components/SeparateProcessAdditionPlanReview';

import { AddNodeRolePicker } from '../components/AddNodeRolePicker';
import { ADD_NODE_STEPS, observedControllerCount, type AddNodeRole } from '../utils/kafkaDeploymentRoles';

type Host = {
  id: string;
  hostname?: string;
  ipAddresses?: string;
  ipAddress?: string;
  status?: string;
  available?: boolean;
  availabilityReason?: string;
  agentType?: string;
  deployable?: boolean;
  clusterId?: string;
  clusterName?: string;
};

type Cluster = {
  id: string;
  name: string;
  mode: string;
  status: string;
  kafkaVersion?: string;
  kafkaClusterId?: string;
  controllerCount?: number;
  environment?: string;
  bootstrapServers?: string;
  hosts?: { hostId?: string }[];
  config?: Record<string, unknown>;
};

type Inventory = { cluster: Cluster; hosts: Host[] };
function hostAddress(host: Host) {
  if (host.ipAddress) return host.ipAddress;
  if (!host.ipAddresses) return 'Address not reported';
  try {
    const addresses: unknown = JSON.parse(host.ipAddresses);
    if (Array.isArray(addresses)) return addresses.filter(value => typeof value === 'string').join(', ') || 'Address not reported';
  } catch { /* Older agents may report an address as plain text. */ }
  return host.ipAddresses;
}

function unavailableReason(host: Host, cluster: Cluster) {
  if (host.clusterId || cluster.hosts?.some(member => member.hostId === host.id)) {
    return host.clusterName ? `Assigned to ${host.clusterName}` : 'Already assigned to a cluster';
  }
  if (host.agentType === 'KAFKA_DISCOVERY' || host.deployable === false) return 'A deployment agent is required';
  if (host.deployable !== true) return 'Deployment eligibility not reported';
  if (host.available !== true) return host.availabilityReason || `Unavailable (${host.status || 'status unknown'})`;
  if (!['AVAILABLE', 'ONLINE'].includes(host.status?.toUpperCase() || '')) return 'Agent availability not confirmed';
  return '';
}

async function readJson<T>(path: string, signal: AbortSignal): Promise<T> {
  const response = await fetch(path, { signal, cache: 'no-store' });
  const body = await response.json().catch(() => null);
  if (!response.ok) throw new Error(body?.message || body?.error || `Could not load inventory (${response.status}).`);
  if (body === null) throw new Error('The server returned an empty inventory response.');
  return body as T;
}

export function ClusterAddNode() {
  const { id } = useParams<{ id: string }>();
  return <AddNodeWizard key={id} clusterId={id || ''} />;
}

function AddNodeWizard({ clusterId }: { clusterId: string }) {
  const { canManage } = usePermissions();
  const activeJobs = useActiveClusterJobs();
  const [inventory, setInventory] = useState<Inventory | null>(null);
  const [error, setError] = useState('');
  const [revision, setRevision] = useState(0);
  const [hostId, setHostId] = useState('');
  const [enrolling, setEnrolling] = useState(false);
  const [deploymentSettings, setDeploymentSettings] = useState<DeploymentSettings | null>(null);
  const [step, setStep] = useState(1);
  const [checkingPorts, setCheckingPorts] = useState(false);
  const [stagingPackage, setStagingPackage] = useState(false);
  const [previewRevision, setPreviewRevision] = useState(0);
  const [acknowledgedControllerCount, setAcknowledgedControllerCount] = useState<number>();
  const [role, setRole] = useState<AddNodeRole>('broker');
  const readiness = useAddNodeReadiness(clusterId, hostId, previewRevision, deploymentSettings && addNodeSettingsRequest(deploymentSettings, role), role === 'broker' ? undefined : role);
  const heading = useRef<HTMLHeadingElement>(null);

  useEffect(() => {
    if (!canManage || !clusterId) return;
    const abort = new AbortController();
    const load = async () => {
      try {
        const [cluster, hosts, settings] = await Promise.all([
          readJson<Cluster>(`/api/v1/ui/clusters/${encodeURIComponent(clusterId)}`, abort.signal),
          readJson<Host[]>('/api/v1/ui/hosts', abort.signal),
          readJson<DeploymentSettings>(`/api/v1/ui/clusters/${encodeURIComponent(clusterId)}/add-node/previews/deployment-settings`, abort.signal),
        ]);
        if (cluster.id !== clusterId || !cluster.name || !cluster.mode || !cluster.status
          || !Array.isArray(hosts) || hosts.some(host => !host || typeof host.id !== 'string')) {
          throw new Error('The server returned an invalid cluster or host inventory.');
        }
        if (!abort.signal.aborted) { setInventory({ cluster, hosts }); setDeploymentSettings(settings); }
      } catch (failure) {
        if (!abort.signal.aborted) setError(failure instanceof Error ? failure.message : 'Could not load inventory.');
      }
    };
    void load();
    return () => abort.abort();
  }, [clusterId, canManage, revision]);

  useEffect(() => { heading.current?.focus(); }, [step]);

  const refreshInventory = () => {
    setInventory(null);
    setError('');
    setHostId('');
    setStagingPackage(false);
    setRole('broker');
    setStep(1);
    setPreviewRevision(value => value + 1);
    setAcknowledgedControllerCount(undefined);
    setRevision(value => value + 1);
  };

  const closeEnrollment = () => {
    setEnrolling(false);
    void fetch('/api/v1/ui/hosts', { cache: 'no-store' })
      .then(async response => {
        if (!response.ok) throw new Error('Could not refresh enrolled hosts.');
        const hosts: Host[] = await response.json();
        if (Array.isArray(hosts)) setInventory(current => current && { ...current, hosts });
      })
      .catch(() => setError('Could not refresh enrolled hosts.'));
  };

  const cluster = inventory?.cluster;
  const selectedHost = inventory?.hosts.find(host => host.id === hostId);
  const blockingJob = activeJobs.find(job => job.clusterId === clusterId);
  const clusterBlocker = cluster && cluster.mode.toLowerCase() !== 'kraft'
    ? 'This Add Node flow supports managed KRaft clusters only. External and ZooKeeper clusters are unavailable.'
    : cluster && cluster.status.toUpperCase() !== 'SUCCESS'
      ? `The cluster is not available for node addition (status: ${cluster.status}).`
      : '';
  const canPreview = Boolean(canManage && cluster && selectedHost && !unavailableReason(selectedHost, cluster) && !clusterBlocker && !blockingJob);
  const reported = (value: unknown) => (typeof value === 'string' && value.trim()) || (typeof value === 'number' && Number.isFinite(value)) ? String(value) : 'Not reported';
  const liveControllerCount = readiness.fresh ? observedControllerCount(readiness.preview?.checks) : undefined;
  const inventoryControllerCount = typeof cluster?.controllerCount === 'number' && cluster.controllerCount > 0 ? cluster.controllerCount : undefined;
  const controllerCount = liveControllerCount ?? inventoryControllerCount;
  const confirmationRequired = controllerCount === 1 || controllerCount === 2;
  const needsPlan = step === 2 && role !== 'broker' && canPreview;
  const [planRevision, setPlanRevision] = useState(0);
  const [mode, setMode] = useState<'STATIC' | 'DYNAMIC' | 'ERROR'>();
  const [confirmed, setConfirmed] = useState(false);
  const [confirmedAtStart, setConfirmedAtStart] = useState(false);
  useEffect(() => {
    setMode(undefined);
    setConfirmed(false);
    setConfirmedAtStart(false);
    if (!needsPlan) return;
    const abort = new AbortController();
    const url = '/api/v1/ui/clusters/' + encodeURIComponent(clusterId) + '/add-node/controller-plan?' + new URLSearchParams({ hostId });
    void readJson<{ hostId: string; clusterId: string; quorumMode: string }>(url, abort.signal).then(plan => {
      if (abort.signal.aborted) return;
      if (plan.hostId !== hostId || plan.clusterId !== clusterId || (plan.quorumMode !== 'STATIC' && plan.quorumMode !== 'DYNAMIC')) {
        setMode('ERROR');
      } else setMode(plan.quorumMode);
    }).catch(() => { if (!abort.signal.aborted) setMode('ERROR'); });
    return () => abort.abort();
  }, [needsPlan, clusterId, hostId, role, planRevision]);
  const downtimeReady = !needsPlan || mode === 'DYNAMIC' || (mode === 'STATIC' && confirmed);
  const canPrecheck = canPreview && (!confirmationRequired || acknowledgedControllerCount === controllerCount);
  const controllerChecksPassed = ['B05', 'B10'].every(code =>
    readiness.preview?.checks.some(check => check.code === code && check.status === 'PASS'));
  const precheckPassed = readiness.commonPassed && (role === 'controller' ? controllerChecksPassed : readiness.brokerPassed);
  const controller = useControllerPrecheck(role !== 'broker' && canPrecheck && precheckPassed);
  const running = readiness.running || controller.running;
  const runPrecheck = () => { if (canPrecheck && downtimeReady && !running) {
    setConfirmedAtStart(mode === 'STATIC' && confirmed);
    void readiness.run();
  } };
  const selectRole = (value: typeof role) => {
    setRole(value);
    setPreviewRevision(current => current + 1);
    setAcknowledgedControllerCount(undefined);
  };
  const backToDetails = () => {
    setStagingPackage(false);
    setStep(1);
    setPreviewRevision(value => value + 1);
    setAcknowledgedControllerCount(undefined);
  };
  const refreshButton = canManage && <button className="add-node-button" onClick={refreshInventory} disabled={!inventory && !error}><RefreshCw size={16} /> Refresh inventory</button>;
  return <section className="add-node-page animate-fade-in" aria-labelledby="add-node-title">
    <nav className="add-node-breadcrumb" aria-label="Breadcrumb">
      <Link to="/clusters">Cluster</Link><span>/</span>
      <Link to={`/clusters/${encodeURIComponent(clusterId)}/nodes`}>{cluster?.name || 'Cluster nodes'}</Link><span>/</span>
      <span aria-current="page">Add Node</span>
    </nav>
    {step === 2 ? <AddNodePreviewHeader id="add-node-title" heading={heading} onBack={backToDetails} actions={refreshButton} />
      : <header className="cd-header add-node-header">
      <div><h1 id="add-node-title">Add Node</h1><p>Add a broker, controller, or separate broker and controller processes to an existing managed Kafka cluster.</p></div>
      {refreshButton}
    </header>}
    <div className="add-node-notice"><Info size={18} /><span><strong>Add Node readiness.</strong> Enter the host and process settings, review the topology, and run prechecks before deployment.</span></div>

    {!canManage ? <div className="add-node-notice error" role="alert"><CircleAlert size={18} /><span>Administrator access is required to prepare a node addition.</span></div>
      : !clusterId ? <div className="add-node-notice error" role="alert">Select a cluster from the cluster inventory first.</div>
        : error ? <div className="add-node-notice error" role="alert"><CircleAlert size={18} /><span>{error} Use Refresh inventory to try again.</span></div>
          : !inventory || !cluster ? <div className="add-node-loading" role="status"><Loader2 size={20} className="spin" /> Loading cluster and registered hosts…</div>
            : <>
              {step === 1 && <dl className="add-node-summary">
                <div><dt>Cluster</dt><dd>{cluster.name}</dd></div>
                <div><dt>Kafka</dt><dd>{reported(cluster.kafkaVersion)}</dd></div>
                <div><dt>Mode</dt><dd>{cluster.mode.toLowerCase() === 'kraft' ? 'KRaft' : cluster.mode}</dd></div>
                <div><dt>Environment</dt><dd>{reported(cluster.environment)}</dd></div>
              </dl>}
              {clusterBlocker && <div className="add-node-notice warning" role="alert"><CircleAlert size={18} /><span>{clusterBlocker}</span></div>}
              {blockingJob && <div className="add-node-notice warning" role="status"><CircleAlert size={18} /><span>A cluster operation is active. <Link to={`/jobs/${blockingJob.id}`}>View job</Link> before preparing another operation.</span></div>}

              {step === 1 && <ol className="add-node-steps" aria-label="Add Node steps">
                {ADD_NODE_STEPS.map((label, index) => <li key={label} className={index + 1 === step ? 'current' : index + 1 < step ? 'visited' : ''} aria-current={index + 1 === step ? 'step' : undefined}>
                  <span>{index + 1}</span>{label}
                </li>)}
              </ol>}

              <section className={step === 2 ? 'cd-layout add-node-preview' : 'cd-panel add-node-panel'} aria-labelledby={step === 2 ? 'add-node-title' : 'add-node-step-heading'}>
                {step === 1 && <h2 id="add-node-step-heading" ref={heading} tabIndex={-1}>{ADD_NODE_STEPS[0]}</h2>}
                {step === 1 && <>
                  <p>Cluster settings are used as defaults. Selecting a host does not assign it to this cluster.</p>
                  <div className="cd-grid-2 add-node-fields">
                    <label>Cluster<input readOnly value={cluster.name} /></label>
                    <label>Kafka version<input readOnly value={reported(cluster.kafkaVersion)} /></label>
                    <label>Cluster ID<input readOnly value={reported(cluster.kafkaClusterId)} /></label>
                    <label className="cd-field full">Target host<select aria-label="Target host" aria-describedby="add-node-host-help" value={hostId} disabled={Boolean(clusterBlocker || blockingJob)} onChange={event => { setHostId(event.target.value); setRole('broker'); setAcknowledgedControllerCount(undefined); }}>
                      <option value="">Select a registered host</option>
                      {inventory.hosts.map(host => {
                        const reason = unavailableReason(host, cluster);
                        return <option key={host.id} value={host.id} disabled={Boolean(reason)}>{host.hostname || host.id} — {hostAddress(host)}{reason ? ` · ${reason}` : ''}</option>;
                      })}
                    </select><small id="add-node-host-help">Only available hosts with a deployment agent can be selected. Review the configuration before running live prechecks.</small></label>
                  </div>
                  <button type="button" className="add-node-button" onClick={() => setEnrolling(true)}><Plus size={16} /> Add Host</button>
                  {enrolling && <AgentConnectivityModal onClose={closeEnrollment} />}
                  <AddNodeRolePicker role={role} onChange={selectRole} disabled={!canPreview} />
                  {deploymentSettings && <AddNodeDeploymentSettings value={deploymentSettings} role={role}
                    hostName={selectedHost && (selectedHost.hostname || selectedHost.id)}
                    nodeActions={<AddNodePortCheck hostId={hostId} role={role} settings={deploymentSettings}
                      inherited={inheritedPortSettings(cluster.config)} disabled={!canPreview} onBusy={setCheckingPorts} />}
                    onChange={settings => { setDeploymentSettings(settings); setAcknowledgedControllerCount(undefined); }} disabled={Boolean(clusterBlocker || blockingJob)} />}
                  {!inventory.hosts.some(host => !unavailableReason(host, cluster)) && <div className="add-node-notice warning">No eligible hosts are currently reported. Enroll or release a host in <Link to="/hosts">Hosts</Link>, then refresh inventory.</div>}
                </>}

                {step === 2 && <>
                  <AddNodePreview host={selectedHost?.hostname || hostId} address={selectedHost && hostAddress(selectedHost)}
                    role={role} cluster={{ name: cluster.name, id: reported(cluster.kafkaClusterId), version: cluster.kafkaVersion,
                      mode: cluster.mode, environment: cluster.environment, controllerCount }} settings={deploymentSettings}
                    inherited={inheritedPortSettings(cluster.config)}
                    status={running ? 'RUNNING' : precheckPassed ? (role === 'broker' ? 'SUCCESS' : controller.phase) : readiness.preview || readiness.error ? 'FAILED' : 'IDLE'} />
                  {confirmationRequired && <div className={canPrecheck ? 'add-node-risk' : 'add-node-risk warning'}>
                    {!canPrecheck && <p>The existing quorum has {controllerCount} {controllerCount === 1 ? 'controller' : 'controllers'} and cannot tolerate the loss of a controller.</p>}
                      <label className="cd-risk-ack"><input type="checkbox" disabled={running} checked={acknowledgedControllerCount === controllerCount}
                        onChange={event => setAcknowledgedControllerCount(event.target.checked ? controllerCount : undefined)} />
                        I understand the current controller topology has reduced availability and want to continue.</label>
                  </div>}
                  {needsPlan && !mode && <p role="status">Checking quorum mode…</p>}
                  {needsPlan && mode === 'ERROR' && <div className="add-node-notice warning" role="alert">
                    Could not confirm the quorum mode. <button className="cd-prereqs-check-btn" onClick={() => setPlanRevision(v => v + 1)}>Retry</button>
                  </div>}
                  {needsPlan && mode === 'STATIC' && <label className="cd-risk-ack">
                    <input type="checkbox" disabled={running} checked={confirmed} onChange={event => setConfirmed(event.target.checked)} />
                    I have scheduled downtime for the existing brokers and controllers.
                  </label>}
                  <section className="cd-panel add-node-prerequisites" aria-label="Prerequisites">
                  <div className="cd-panel-title"><h2>Prerequisites</h2>
                  <button className="cd-prereqs-check-btn" disabled={!canPrecheck || !downtimeReady || running || stagingPackage} onClick={runPrecheck}><ShieldCheck size={16} /> {readiness.preview || readiness.error ? 'Run Precheck Again' : 'Run Precheck'}</button></div>
                  <AddNodePrecheckStatus running={readiness.running} passed={precheckPassed}
                    expired={readiness.expired || ['EXPIRED', 'STALE'].includes(readiness.preview?.status ?? '')} error={readiness.error}
                    checks={readiness.preview?.checks.filter(check => role !== 'controller' || check.phase === 'COMMON' || ['B05', 'B10'].includes(check.code))} commonOnly={role !== 'broker'} />
                  {readiness.preview && <AddNodePackageStage key={readiness.preview.previewId}
                    base={`/api/v1/ui/clusters/${encodeURIComponent(clusterId)}/add-node/previews`}
                    previewId={readiness.preview.previewId}
                    eligible={!readiness.expired && packageStageAvailable(readiness.preview.status, readiness.preview.checks)}
                    disabled={!canPrecheck || !downtimeReady || running} onReady={runPrecheck} onBusy={setStagingPackage} />}
                  <DowntimeContext.Provider value={{ confirmedAtStart, confirmed }}>
                  <ControllerPrecheckContext.Provider value={controller.report} key={readiness.preview?.previewId}>
                  {canPrecheck && precheckPassed && role === 'separate' && <SeparateProcessAdditionPlanReview clusterId={clusterId} hostId={hostId} brokerRack={String(readiness.preview?.brokerPlan.brokerRack || '')} commonPreview={readiness.preview} acknowledgedControllerCount={acknowledgedControllerCount} />}
                  {canPrecheck && precheckPassed && role === 'controller' && <ControllerAdditionPlanReview clusterId={clusterId} hostId={hostId} commonPreview={readiness.preview} acknowledgedControllerCount={acknowledgedControllerCount} />}
                  </ControllerPrecheckContext.Provider>
                  </DowntimeContext.Provider>
                  {canPrecheck && role === 'broker' && precheckPassed && readiness.preview && <BrokerAdditionPlanReview key={readiness.preview.previewId} clusterId={clusterId} preview={readiness.preview} acknowledgedControllerCount={acknowledgedControllerCount} />}
                  {(!canPrecheck || !precheckPassed) && <button className="cd-primary-btn" disabled>{role === 'broker' ? 'Deploy Node' : role === 'controller' ? 'Deploy controller' : 'Deploy broker and controller'}</button>}
                  </section>
                </>}

                {!canPreview && step > 1 && <div className="add-node-notice warning" role="alert">This selection is no longer available. Return to host selection or refresh inventory.</div>}
                <footer className={step === 2 ? 'cd-footer-actions' : 'add-node-footer'}>
                  {step === 1 ? <Link className="add-node-button" to={`/clusters/${encodeURIComponent(clusterId)}/nodes`}><ArrowLeft size={16} /> Cancel</Link>
                    : <button className="add-node-button" onClick={backToDetails}><ArrowLeft size={16} /> Back</button>}
                  {step === 1 && <button className="cd-primary-btn" disabled={!canPreview || checkingPorts} onClick={() => setStep(2)}>Preview <ArrowRight size={16} /></button>}
                </footer>
              </section>
            </>}
  </section>;
}

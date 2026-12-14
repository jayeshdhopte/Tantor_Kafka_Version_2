import { AddNodePortCheck } from '../components/AddNodePortCheck';
import { AddNodePackageStage } from '../components/AddNodePackageStage';
import { AddNodePreview, AddNodePreviewHeader } from '../components/AddNodePreview';
import { ControllerPrecheckContext, useControllerPrecheck } from '../components/ControllerPrecheckState';
import { AddNodePrecheckStatus } from '../components/AddNodePrecheckStatus';
import { packageStageAvailable, addNodeSettingsRequest, type DeploymentSettings } from '../utils/addNodeDeploymentSettings';
import { useEffect, useRef, useState } from 'react';
import { Link, useParams } from 'react-router-dom';
import { ArrowLeft, ArrowRight, CircleAlert, Info, Loader2, Plus, RefreshCw, ShieldCheck } from 'lucide-react';
import { usePermissions } from '../hooks/usePermissions';
import { useActiveClusterJobs } from '../hooks/useActiveClusterJobs';
import { AddNodeDeploymentSettings } from '../components/AddNodeDeploymentSettings';
import { ExternalControllerReview } from '../components/ExternalControllerReview';
import { newRequestKey } from '../utils/addNodeRequestKey';
import { AddNodeRolePicker } from '../components/AddNodeRolePicker';
import { ADD_NODE_STEPS, type AddNodeRole } from '../utils/kafkaDeploymentRoles';
import './ClusterAddNode.css';

type ExternalCluster = {
  id: string; name: string; clusterId?: string; kafkaVersion?: string; kafkaMode?: string;
  environment?: string; bootstrapServers?: string; managementLabel?: string;
};
type ExternalHost = {
  id: string; hostname?: string; agentName?: string; ipAddresses?: string;
  version?: string; canExecuteTasks?: boolean; clusterId?: string | null;
  lastHeartbeat?: string; fresh?: boolean; status?: string;
};
type Inventory = { cluster: ExternalCluster | null; hosts: ExternalHost[] };
type ReadinessCheck = { code: string; name: string; status: string; expected: unknown; observed: unknown; remedy: string };
type BrokerReview = { previewId: string; contextHash: string; expiresAt: string; planDigest: string; executionEnabled: boolean; blockers: string[]; proposedPlan: { nodeId: number; kafkaClusterId: string; kafkaVersion: string; brokerRack: string } };
type Accepted = { operationId: string; jobId: string; state: string; inventoryPublished?: boolean; error?: string };
type Readiness = { id: string; contextHash?: string; status: string; expiresAt: string; checks: ReadinessCheck[]; deploymentEnabled: false; controllerCommonPassed?: boolean };
const initialSettings: DeploymentSettings = { installPath: '/opt/tantor/kafka', artifactsDirectory: '/opt/tantor/parcels', brokerPort: 9092, controllerPort: 9093, brokerDataPaths: ['/opt/tantor-broker-storage/data'], brokerMetadataPath: '', brokerLogPath: '/opt/tantor-broker-storage/logs', brokerHeapXmx: '1G', controllerDataPaths: ['/opt/tantor-controller-storage/data'], controllerMetadataPath: '/opt/tantor-controller-storage/metadata', controllerLogPath: '/opt/tantor-controller-storage/logs', controllerHeapXmx: '1G' };

async function read<T>(url: string, signal: AbortSignal): Promise<T> {
  const response = await fetch(url, { signal, cache: 'no-store' });
  const body = await response.json().catch(() => null);
  if (!response.ok) throw new Error(body?.message || body?.error || `Could not load inventory (${response.status}).`);
  return body as T;
}
function address(host: ExternalHost) {
  try { const values: unknown = JSON.parse(host.ipAddresses || '[]'); return Array.isArray(values) ? values.filter(value => typeof value === 'string').join(', ') || 'Not reported' : 'Not reported'; }
  catch { return 'Not reported'; }
}
function registeredAddress(host: ExternalHost) {
  const addresses = address(host);
  return addresses === 'Not reported' ? '' : addresses.split(', ')[0];
}
function unavailable(host: ExternalHost) {
  if (host.clusterId) return 'Already linked to an external cluster';
  if (host.fresh !== true || host.status !== 'ONLINE') return 'External agent heartbeat is stale or offline';
  if (!host.lastHeartbeat || !Number.isFinite(Date.parse(host.lastHeartbeat))) return 'Heartbeat not reported';
  return '';
}

export function ExternalClusterAddNode() {
  const { id } = useParams<{ id: string }>();
  return <ExternalWizard key={id} clusterId={id || ''} />;
}

function ExternalWizard({ clusterId }: { clusterId: string }) {
  const { canManage } = usePermissions();
  const jobs = useActiveClusterJobs();
  const [inventory, setInventory] = useState<Inventory | null>(null);
  const [error, setError] = useState('');
  const [revision, setRevision] = useState(0);
  const [hostId, setHostId] = useState('');
  const [enrolling, setEnrolling] = useState(false);
  const [step, setStep] = useState(1);
  const [checkingPorts, setCheckingPorts] = useState(false);
  const [stagingPackage, setStagingPackage] = useState(false);
  const [role, setRole] = useState<AddNodeRole>('broker');
  const [controllerAccepted, setControllerAccepted] = useState(false);
  const heading = useRef<HTMLHeadingElement>(null);
  const [settings, setSettings] = useState<DeploymentSettings>(initialSettings);
  const [hostIp, setHostIp] = useState('');
  const [artifactId, setArtifactId] = useState('');
  const [readiness, setReadiness] = useState<Readiness | null>(null);
  const [readinessError, setReadinessError] = useState('');
  const [review, setReview] = useState<BrokerReview | null>(null);
  const [reviewError, setReviewError] = useState('');
  const [submitting, setSubmitting] = useState(false);
  const [accepted, setAccepted] = useState<Accepted | null>(null);
  const [submissionUnknown, setSubmissionUnknown] = useState(false);
  const submissionKey = useRef('');
  const submissionAbort = useRef<AbortController | null>(null);
  const [checking, setChecking] = useState(false);
  const [now, setNow] = useState(() => Date.now());
  const requestRef = useRef<AbortController | null>(null);
  const readinessUrl = `/api/v1/ui/external-clusters/${encodeURIComponent(clusterId)}/add-node/readiness`;
  const invalidate = () => { setStagingPackage(false); requestRef.current?.abort(); setReadiness(null); setReadinessError(''); setChecking(false); setReview(null); setReviewError(''); setSubmissionUnknown(false); if (!submitting) { submissionKey.current = ''; setAccepted(null); } };
  useEffect(() => { const timer = window.setInterval(() => setNow(Date.now()), 1000); return () => window.clearInterval(timer); }, []);
  useEffect(() => () => { requestRef.current?.abort(); submissionAbort.current?.abort(); }, []);
  const acceptedId = accepted?.operationId;
  const acceptedState = accepted?.state;
  useEffect(() => {
    if (!acceptedId || acceptedState === 'SUCCEEDED' || acceptedState === 'CANCELLED_SAFE') return;
    const abort = new AbortController();
    const timer = window.setInterval(() => {
      void read<Accepted>(`/api/v1/ui/external-clusters/${encodeURIComponent(clusterId)}/add-node/broker-operations/${encodeURIComponent(acceptedId)}`, abort.signal).then(value => {
        if (!abort.signal.aborted && value.operationId === acceptedId && value.jobId) setAccepted(value);
      }).catch(failure => { if (!abort.signal.aborted) setReviewError(failure instanceof Error ? failure.message : 'Track the existing job; operation refresh is unavailable.'); });
    }, 3000);
    return () => { window.clearInterval(timer); abort.abort(); };
  }, [acceptedId, acceptedState, clusterId]);
  const previewId = readiness?.id;
  const previewContext = readiness?.contextHash;
  const previewStatus = readiness?.status;
  const readinessExpired = Boolean(readiness && (Date.parse(readiness.expiresAt) <= now || ['EXPIRED', 'STALE'].includes(readiness.status)));
  useEffect(() => {
    if (!previewId || readinessExpired) return;
    let pending = false;
    const abort = new AbortController();
    const timer = window.setInterval(() => {
      if (pending) return;
      pending = true;
      void read<Readiness>(`${readinessUrl}/${encodeURIComponent(previewId)}`, abort.signal).then(value => {
        if (value?.id !== previewId || !Array.isArray(value.checks) || !Number.isFinite(Date.parse(value.expiresAt)) || value.deploymentEnabled !== false) throw new Error('Invalid readiness refresh. Rerun checks.');
        if (!abort.signal.aborted) setReadiness(value);
      }).catch(failure => { if (!abort.signal.aborted) { setReadiness(null); setReadinessError(failure instanceof Error ? failure.message : 'Readiness refresh failed.'); } }).finally(() => { pending = false; });
    }, 5000);
    return () => { window.clearInterval(timer); abort.abort(); };
  }, [previewId, previewStatus, readinessUrl, readinessExpired]);
  const runChecks = async () => {
    invalidate(); const abort = new AbortController(); requestRef.current = abort; setChecking(true);
    try {
      const response = await fetch(readinessUrl, { method: 'POST', signal: abort.signal, headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ agentId: hostId, hostIp, parcelDir: settings.artifactsDirectory || initialSettings.artifactsDirectory, artifactId, brokerPort: role === 'controller' ? 9092 : settings.brokerPort ?? 9092, storageRole: role === 'broker' ? undefined : role, deploymentSettings: addNodeSettingsRequest(settings, role) }) });
      const body = await response.json().catch(() => null);
      if (!response.ok) throw new Error(body?.message || `Readiness could not run (${response.status}).`);
      if (!body?.id || !Array.isArray(body.checks) || !Number.isFinite(Date.parse(body.expiresAt)) || body.deploymentEnabled !== false) throw new Error('The server returned invalid external readiness evidence.');
      if (!abort.signal.aborted) { setReadiness(body); setNow(Date.now()); }
    } catch (failure) { if (!abort.signal.aborted) setReadinessError(failure instanceof Error ? failure.message : 'Readiness could not run.'); }
    finally { if (!abort.signal.aborted) setChecking(false); }
  };
  useEffect(() => {
    if (!canManage || !clusterId) return;
    const abort = new AbortController();
    void (async () => {
      try {
        const [clusters, hosts] = await Promise.all([
          read<ExternalCluster[]>('/api/v1/ui/external-clusters', abort.signal),
          read<ExternalHost[]>('/api/v1/ui/external-clusters/agents', abort.signal),
        ]);
        if (!Array.isArray(clusters) || clusters.some(c => !c?.id || !c.name) || !Array.isArray(hosts) || hosts.some(h => !h?.id)) throw new Error('The server returned invalid external cluster or host inventory.');
        if (!abort.signal.aborted) setInventory({ cluster: clusters.find(c => c.id === clusterId) || null, hosts });
      } catch (failure) { if (!abort.signal.aborted) setError(failure instanceof Error ? failure.message : 'Could not load external inventory.'); }
    })();
    return () => abort.abort();
  }, [clusterId, canManage, revision]);
  useEffect(() => { heading.current?.focus(); }, [step]);
  const cluster = inventory?.cluster;
  const host = inventory?.hosts.find(candidate => candidate.id === hostId);
  const activeJob = jobs.find(job => job.clusterId === clusterId);
  const supportedMode = cluster?.kafkaMode?.toLowerCase() === 'kraft';
  const canNavigate = Boolean(canManage && cluster && supportedMode && host && !unavailable(host) && !activeJob);
  const freshPass = Boolean(readiness?.status === 'PASS' && Date.parse(readiness.expiresAt) > now && readiness.checks.length > 0 && readiness.checks.every(check => check.status === 'PASS') && !activeJob);
  const commonFresh = freshPass || Boolean(readiness?.controllerCommonPassed && readiness.expiresAt && Date.parse(readiness.expiresAt) > now && ['PASS', 'BLOCKED'].includes(readiness.status) && !activeJob);
  const commonPassed = role === 'controller' ? commonFresh : freshPass;
  const controller = useControllerPrecheck(role !== 'broker' && commonPassed);
  const readinessRunning = checking || (readiness?.status === 'CHECKING' && !readinessExpired);
  useEffect(() => {
    if (role !== 'broker' || step !== 2 || !previewId || !freshPass || accepted) return;
    const abort = new AbortController();
    void read<BrokerReview>(`/api/v1/ui/external-clusters/${encodeURIComponent(clusterId)}/add-node/broker-review/${encodeURIComponent(previewId)}`, abort.signal).then(value => {
      if (!value?.proposedPlan || value.previewId !== previewId || value.contextHash !== previewContext || !value.planDigest?.match(/^[a-f0-9]{64}$/) || !Number.isFinite(Date.parse(value.expiresAt)) || typeof value.executionEnabled !== 'boolean') throw new Error('Invalid broker review. Run fresh checks.');
      if (!abort.signal.aborted) { setReview(value); setReviewError(''); }
    }).catch(failure => { if (!abort.signal.aborted) setReviewError(failure instanceof Error ? failure.message : 'Broker review unavailable.'); });
    return () => abort.abort();
  }, [step, previewId, previewContext, freshPass, clusterId, accepted, role]);
  const deployBroker = async () => {
    if (!review || !freshPass || !review.executionEnabled || Date.parse(review.expiresAt) <= now || accepted || submitting) return;
    if (!submissionKey.current) submissionKey.current = newRequestKey();
    const abort = new AbortController(); submissionAbort.current = abort; setSubmitting(true); setReviewError('');
    let uncertain = true;
    try {
      const response = await fetch(`/api/v1/ui/external-clusters/${encodeURIComponent(clusterId)}/add-node/broker-operations`, { method: 'POST', signal: abort.signal, headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ previewId: review.previewId, contextHash: review.contextHash, planDigest: review.planDigest, requestKey: submissionKey.current }) });
      const body = await response.json().catch(() => null);
      if (!response.ok) { uncertain = response.status >= 500; throw new Error(body?.message || `Broker submission failed (${response.status}).`); }
      if (!body?.jobId || !body.operationId || !body.state) throw new Error('Submission response was incomplete. Check submission status before creating another operation.');
      if (!abort.signal.aborted) { setAccepted(body); setSubmissionUnknown(false); }
    } catch (failure) { if (!abort.signal.aborted) { setSubmissionUnknown(uncertain); setReviewError(failure instanceof Error ? failure.message : 'Broker submission could not be confirmed. Check submission status before creating another operation.'); } }
    finally { if (!abort.signal.aborted) setSubmitting(false); }
  };
  const confirmSubmission = async () => {
    const abort = new AbortController(); submissionAbort.current = abort; setSubmitting(true);
    try {
      const outcome = await read<Accepted>(`/api/v1/ui/external-clusters/${encodeURIComponent(clusterId)}/add-node/broker-operations/request/${encodeURIComponent(submissionKey.current)}`, abort.signal);
      if (!outcome?.jobId || !outcome.operationId) throw new Error('Submission status is incomplete. Check again before creating another operation.');
      if (!abort.signal.aborted) { setAccepted(outcome); setSubmissionUnknown(false); setReviewError(''); }
    } catch (failure) { if (!abort.signal.aborted) setReviewError(failure instanceof Error ? failure.message : 'Submission status unavailable.'); }
    finally { if (!abort.signal.aborted) setSubmitting(false); }
  };
  const refresh = () => { invalidate(); setHostIp(''); setInventory(null); setError(''); setHostId(''); setRole('broker'); setStep(1); setRevision(value => value + 1); };
  const locked = submitting || submissionUnknown || controllerAccepted || Boolean(accepted);
  const backToDetails = () => { invalidate(); setStep(1); };
  const refreshButton = canManage && <button className="add-node-button" onClick={refresh} disabled={locked || (!inventory && !error)}><RefreshCw size={16} /> Refresh inventory</button>;
  return <section className="add-node-page animate-fade-in" aria-labelledby="external-add-node-title">
    <nav className="add-node-breadcrumb" aria-label="Breadcrumb"><Link to="/clusters">Cluster</Link><span>/</span><span>{cluster?.name || 'External cluster'}</span><span>/</span><span aria-current="page">Add Node</span></nav>
    {step === 2 ? <AddNodePreviewHeader id="external-add-node-title" heading={heading} onBack={backToDetails} backDisabled={locked} actions={refreshButton} />
      : <header className="cd-header add-node-header"><div><h1 id="external-add-node-title">Add Node</h1><p>Add Node for an external Kafka cluster.</p></div>
      {refreshButton}
    </header>}
    <div className="add-node-notice"><Info size={18} /><span><strong>External Add Node.</strong> The approved Kafka package must be cached on the selected host.</span></div>
    {!canManage ? <p className="add-node-notice error" role="alert">Administrator access is required to prepare a node addition.</p>
      : !clusterId ? <p role="alert">Select an external cluster first.</p>
        : error ? <p className="add-node-notice error" role="alert">{error} Use Refresh inventory to retry.</p>
          : !inventory ? <p className="add-node-loading" role="status"><Loader2 size={18} className="spin" /> Loading external cluster and enrolled hosts…</p>
            : !cluster ? <div className="add-node-notice warning" role="status"><CircleAlert size={18} /><span>This external cluster is not in the current inventory. <Link to="/external-clusters">Connect an external cluster</Link> before preparing Add Node. No cluster was created.</span></div>
              : <>
                {step === 1 && <dl className="add-node-summary"><div><dt>Cluster</dt><dd>{cluster.name}</dd></div><div><dt>Kafka</dt><dd>{cluster.kafkaVersion || 'Not reported'}</dd></div><div><dt>Mode</dt><dd>{cluster.kafkaMode || 'Not reported'}</dd></div><div><dt>Environment</dt><dd>{cluster.environment || 'Not reported'}</dd></div></dl>}
                {!supportedMode && <p className="add-node-notice warning" role="alert">External Add Node currently targets KRaft clusters. The mode must be reported before this preview can continue.</p>}
                {activeJob && <p className="add-node-notice warning" role="status">A cluster operation is active. <Link to={`/jobs/${encodeURIComponent(activeJob.id)}`}>View job</Link> before preparing another operation.</p>}
                {step === 1 && <ol className="add-node-steps" aria-label="Add Node steps">{ADD_NODE_STEPS.map((label, i) => <li key={label} className={step === i + 1 ? 'current' : step > i + 1 ? 'visited' : ''} aria-current={step === i + 1 ? 'step' : undefined}><span>{i + 1}</span>{label}</li>)}</ol>}
                <section className={step === 2 ? 'cd-layout add-node-preview' : 'cd-panel add-node-panel'} aria-labelledby={step === 2 ? 'external-add-node-title' : 'external-add-node-step-heading'}>
                  {step === 1 && <h2 id="external-add-node-step-heading" ref={heading} tabIndex={-1}>{ADD_NODE_STEPS[0]}</h2>}
                  {step === 1 && <>
                    <p>Cluster identity and Kafka version come from the connected external cluster. Selecting a host does not assign it.</p>
                    <div className="cd-grid-2 add-node-fields"><label>Cluster<input readOnly value={cluster.name} /></label><label>Kafka version<input readOnly value={cluster.kafkaVersion || 'Not reported'} /></label>
                      <label>Cluster ID<input readOnly value={cluster.clusterId || 'Not reported'} /></label>
                      <label className="cd-field full">Target external host<select aria-label="Target external host" value={hostId} disabled={!supportedMode || Boolean(activeJob)} onChange={event => { invalidate(); setHostId(event.target.value); const selected = inventory.hosts.find(h => h.id === event.target.value); setHostIp(selected ? registeredAddress(selected) : ''); }}><option value="">Select an enrolled external host</option>
                        {inventory.hosts.map(candidate => <option key={candidate.id} value={candidate.id} disabled={Boolean(unavailable(candidate))}>{candidate.hostname || candidate.agentName || candidate.id} — {address(candidate)}{unavailable(candidate) ? ` · ${unavailable(candidate)}` : ''}</option>)}
                      </select><small>Only online, unlinked external agents can be selected. Run the checks after reviewing the candidate profile.</small></label>
                    </div>
                    <button type="button" className="add-node-button" onClick={() => setEnrolling(true)}><Plus size={16} /> Add Host</button>
                    {enrolling && <ExternalHostEnrollment onClose={() => setEnrolling(false)} onSelect={candidate => {
                      invalidate();
                      setInventory({ cluster, hosts: [...inventory.hosts.filter(item => item.id !== candidate.id), candidate] });
                      setHostId(candidate.id);
                      setHostIp(registeredAddress(candidate));
                      setEnrolling(false);
                    }} />}
                    <AddNodeRolePicker role={role} disabled={!canNavigate} external onChange={value => { invalidate(); setRole(value); }} />
                    <AddNodeDeploymentSettings value={settings} role={role} disabled={!canNavigate}
                      hostName={host && (host.hostname || host.agentName || host.id)}
                      candidateAddress={host && { registered: registeredAddress(host), value: hostIp, onChange: setHostIp }}
                      nodeActions={<AddNodePortCheck hostId={hostId} role={role} settings={settings}
                        external={{ clusterId, hostIp }} disabled={!canNavigate} onBusy={setCheckingPorts} />}
                      onChange={value => { invalidate(); setSettings(value); }}>
                      <label>Approved artifact ID (optional)<input aria-label="Approved artifact ID" value={artifactId} onChange={event => { invalidate(); setArtifactId(event.target.value); }} /></label>
                    </AddNodeDeploymentSettings>
                    {!inventory.hosts.some(candidate => !unavailable(candidate)) && <p className="add-node-notice warning" role="status">No eligible external host is currently enrolled. Enroll a host or restore its heartbeat, then refresh inventory.</p>}
                  </>}
                  {step === 2 && <>
                    <AddNodePreview host={host?.hostname || hostId} address={hostIp} role={role}
                      cluster={{ name: cluster.name, id: cluster.clusterId || 'Not reported', version: cluster.kafkaVersion,
                        mode: cluster.kafkaMode, environment: cluster.environment }} settings={settings} artifactId={artifactId}
                      status={readinessRunning ? 'RUNNING' : commonPassed ? (role === 'broker' ? 'SUCCESS' : controller.phase)
                        : readiness || readinessError ? 'FAILED' : 'IDLE'} />
                    <section className="cd-panel add-node-prerequisites" aria-label="Prerequisites">
                    <div className="cd-panel-title"><h2>Prerequisites</h2>
                    <button className="cd-prereqs-check-btn" disabled={!canNavigate || controller.running || readinessRunning || stagingPackage || submitting || submissionUnknown || controllerAccepted || Boolean(accepted)} onClick={() => void runChecks()}><ShieldCheck size={16} /> {readinessRunning || controller.running ? 'Running precheck…' : readiness || readinessError ? 'Run Precheck Again' : 'Run Precheck'}</button></div>
                    <AddNodePrecheckStatus running={readinessRunning} passed={role === 'controller' ? commonFresh : freshPass}
                      expired={readinessExpired} error={readinessError} commonOnly={role !== 'broker'}
                      checks={readiness?.checks.filter(check => role !== 'controller' || ['B05', 'B09', 'B10'].includes(check.code) || !check.code.startsWith('B'))} />
                    {previewId && readiness && <AddNodePackageStage key={previewId} base={readinessUrl}
                      previewId={previewId} eligible={!readinessExpired && packageStageAvailable(readiness.status, readiness.checks)}
                      disabled={!canNavigate || controller.running || readinessRunning} onReady={() => void runChecks()} onBusy={setStagingPackage} />}
                    {role !== 'broker' && <ControllerPrecheckContext.Provider value={controller.report}><ExternalControllerReview key={role} separateProcesses={role === 'separate'} clusterId={clusterId} commonPreviewId={previewId || ''} commonFresh={role === 'controller' ? commonFresh : freshPass} onLockChange={setControllerAccepted} settings={settings} /></ControllerPrecheckContext.Provider>}
                  {role === 'broker' && <>
                    {review?.blockers.map(blocker => <p key={blocker} className="add-node-notice warning">{blocker}</p>)}{reviewError && <p role="alert" className="add-node-notice error">{reviewError}</p>}{accepted ? <p role="status">Broker operation {accepted.state}. <Link to={`/jobs/${encodeURIComponent(accepted.jobId)}`}>Track broker execution</Link>. {accepted.state === 'SUCCEEDED' ? <>Broker registration, stable health and inventory publication verified. <Link to={`/clusters/${encodeURIComponent(clusterId)}/nodes`}>View cluster nodes</Link>.</> : <>Startup alone does not confirm a verified addition. {accepted.error && <span>{accepted.error}</span>}</>}</p> : submissionUnknown ? <button className="add-node-button" disabled={submitting} onClick={() => void confirmSubmission()}>Check submission status</button> : <button className="cd-primary-btn" disabled={!freshPass || !review?.executionEnabled || Date.parse(review.expiresAt) <= now || submitting || review.contextHash !== readiness?.contextHash} onClick={() => void deployBroker()}>{submitting ? 'Submitting broker operation…' : 'Deploy broker'}</button>}</>}
                    </section>
                  </>}
                  {!canNavigate && step > 1 && <p className="add-node-notice warning" role="alert">This selection is no longer available. Return to host selection or refresh inventory.</p>}
                  <footer className={step === 2 ? 'cd-footer-actions' : 'add-node-footer'}>{step === 1 ? <Link className="add-node-button" to={`/clusters/${encodeURIComponent(clusterId)}/nodes`}><ArrowLeft size={16} /> Cancel</Link> : <button className="add-node-button" disabled={locked} onClick={backToDetails}><ArrowLeft size={16} /> Back</button>}
                    {step === 1 && <button className="cd-primary-btn" disabled={!canNavigate || checkingPorts} onClick={() => setStep(2)}>Preview <ArrowRight size={16} /></button>}
                  </footer>
                </section>
              </>}
  </section>;
}

function ExternalHostEnrollment({ onClose, onSelect }: { onClose: () => void; onSelect: (host: ExternalHost) => void }) {
  const dialog = useRef<HTMLDialogElement>(null);
  const [hosts, setHosts] = useState<ExternalHost[]>([]);
  const [error, setError] = useState('');
  useEffect(() => {
    if (!dialog.current?.open) dialog.current?.showModal();
    const abort = new AbortController();
    const refresh = () => {
      void read<ExternalHost[]>('/api/v1/ui/external-clusters/agents', abort.signal)
        .then(agents => { if (!abort.signal.aborted) { setHosts(agents.filter(host => !unavailable(host))); setError(''); } })
        .catch(() => { if (!abort.signal.aborted) setError('Unable to refresh enrolled external agents.'); });
    };
    refresh();
    const timer = window.setInterval(refresh, 5000);
    return () => { abort.abort(); window.clearInterval(timer); };
  }, []);
  return <dialog ref={dialog} className="add-node-config-dialog" aria-label="Add external host" onCancel={onClose}>
    <h3>Add Host</h3>
    <p>Start the external discovery agent on the target host with its approved credentials and Add Node inspection enabled.</p>
    <dl><dt>Management server</dt><dd><code>{window.location.origin}</code></dd></dl>
    {error && <p role="alert">{error}</p>}
    {hosts.length === 0 ? <p role="status">Waiting for an online external agent.</p> : <ul>
      {hosts.map(host => <li key={host.id}><button className="add-node-button" onClick={() => onSelect(host)}>{host.hostname || host.id} · {address(host)}</button></li>)}
    </ul>}
    <button type="button" className="add-node-button" onClick={onClose}>Close</button>
  </dialog>;
}

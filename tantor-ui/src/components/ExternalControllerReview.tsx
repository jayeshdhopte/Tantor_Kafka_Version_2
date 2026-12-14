import { ControllerPhase } from './ControllerPrecheckState';
import { AddNodePrecheckProgress } from './AddNodePrecheckStatus';
import type { DeploymentSettings } from '../utils/addNodeDeploymentSettings';
import { useEffect, useEffectEvent, useRef, useState } from 'react';
import { Link } from 'react-router-dom';
import { newRequestKey } from '../utils/addNodeRequestKey';
type Preview = { previewId: string; contextHash: string; expiresAt: string; status: string; proposedControllerId: number | null; kafkaClusterId: string; kafkaVersion: string; serviceName: string; configPath: string; executionEnabled: boolean; blockers: string[]; planDigest: string; separateProcesses?: boolean; proposedBrokerId?: number; brokerServiceName?: string; brokerConfigPath?: string; processes?: { role: string; nodeId: number; serviceName: string; configPath: string; port: number; jmxPort: number; dataPaths: string[]; metadataPath: string; logPath: string; heapXmx: string }[]; participants: { serviceId: string; agentId: string; role: string; nodeId: number; status: string }[] };
type Operation = { operationId: string; jobId: string; state: string; error?: string; inventoryPublished?: boolean };
class ControllerRequestError extends Error { status: number; constructor(message: string, status: number) { super(message); this.status = status; } }
async function request<T>(url: string, signal: AbortSignal, body?: unknown): Promise<T> {
  const response = await fetch(url, { method: body === undefined ? 'GET' : 'POST', signal, headers: body === undefined ? {} : { 'Content-Type': 'application/json' }, ...(body === undefined ? {} : { body: JSON.stringify(body) }), cache: 'no-store' });
  const value = await response.json().catch(() => null);
  if (!response.ok) throw new ControllerRequestError(value?.message || value?.error || 'Controller request unavailable. Preserve the current operation.', response.status);
  return value as T;
}
export function ExternalControllerReview({ clusterId, commonPreviewId, commonFresh, onLockChange, settings, separateProcesses = false }: { separateProcesses?: boolean; settings: DeploymentSettings; clusterId: string; commonPreviewId: string; commonFresh: boolean; onLockChange: (locked: boolean) => void }) {
  const base = `/api/v1/ui/external-clusters/${encodeURIComponent(clusterId)}/add-node`;
  const [result, setResult] = useState<{ commonId: string; preview: Preview } | null>(null);
  const preview = result?.commonId === commonPreviewId ? result.preview : null;
  const setPreview = (value: Preview | null) => setResult(value ? { commonId: commonPreviewId, preview: value } : null);
  const [operation, setOperation] = useState<Operation | null>(null);
  const [parcels, setParcels] = useState('{}');
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState('');
  const [unknown, setUnknown] = useState(false);
  const [now, setNow] = useState(Date.now);
  const key = useRef('');
  const abort = useRef<AbortController | null>(null);
  useEffect(() => () => abort.current?.abort(), []);
  useEffect(() => { const timer = window.setInterval(() => setNow(Date.now()), 1000); return () => window.clearInterval(timer); }, []);
  const previewId = preview?.previewId;
  const checking = commonFresh && !error && preview?.status === 'CHECKING' && Date.parse(preview.expiresAt) > now;
  useEffect(() => {
    if (!previewId || !checking || operation) return;
    const controller = new AbortController();
    let pending = false;
    const timer = window.setInterval(async () => {
      if (pending) return;
      pending = true;
      try {
        const value = await request<Preview>(base + '/controller-previews/' + encodeURIComponent(previewId), controller.signal);
        if (value?.previewId !== previewId || !Number.isFinite(Date.parse(value.expiresAt))) {
          throw new Error('Mismatched controller preview. Run precheck again.');
        }
        if (!controller.signal.aborted) setResult({ commonId: commonPreviewId, preview: value });
      } catch (failure) {
        if (!controller.signal.aborted) setError(failure instanceof Error ? failure.message : 'Controller checks unavailable.');
      } finally {
        pending = false;
      }
    }, 2000);
    return () => { window.clearInterval(timer); controller.abort(); };
  }, [base, previewId, checking, operation, commonPreviewId]);
  const operationId = operation?.operationId;
  const operationState = operation?.state;
  useEffect(() => {
    if (!operationId || ['SUCCEEDED', 'CANCELLED_SAFE'].includes(operationState || '')) return;
    const controller = new AbortController();
    const timer = window.setInterval(() => { void request<Operation>(`${base}/controller-operations/${encodeURIComponent(operationId)}`, controller.signal).then(setOperation).catch(failure => { if (!controller.signal.aborted) setError(failure instanceof Error ? failure.message : 'Track the existing controller job.'); }); }, 3000);
    return () => { window.clearInterval(timer); controller.abort(); };
  }, [base, operationId, operationState]);
  const run = useEffectEvent(async () => {
    setBusy(true); setError(''); setPreview(null); key.current = '';
    const controller = new AbortController(); abort.current?.abort(); abort.current = controller;
    try {
      const directories: unknown = JSON.parse(parcels);
      if (!directories || Array.isArray(directories) || typeof directories !== 'object' || Object.values(directories).some(value => typeof value !== 'string')) throw new Error('Participant parcel directories must be a JSON object mapping agent IDs to approved paths.');
      const next = await request<Preview>(`${base}/controller-previews`, controller.signal, { commonPreviewId, controllerPort: settings.controllerPort ?? 9093, participantParcelDirs: directories, separateProcesses, ...(settings.controllerJmxPort === undefined ? {} : { controllerJmxPort: settings.controllerJmxPort }), ...(settings.brokerJmxPort === undefined ? {} : { brokerJmxPort: settings.brokerJmxPort }) });
      if (!next?.previewId || !Number.isFinite(Date.parse(next.expiresAt))) throw new Error('Invalid controller preview.');
      if (!controller.signal.aborted) setPreview(next);
    } catch (failure) { if (!controller.signal.aborted) setError(failure instanceof Error ? failure.message : 'Controller checks failed.'); }
    finally { if (!controller.signal.aborted) setBusy(false); }
  });
  const checkedCommon = useRef('');
  useEffect(() => {
    if (!commonPreviewId) {
      setError(''); setBusy(false);
      checkedCommon.current = '';
      abort.current?.abort();
      return;
    }
    if (!commonFresh || checkedCommon.current === commonPreviewId || operation || unknown) return;
    const start = setTimeout(() => {
      checkedCommon.current = commonPreviewId;
      void run();
    }, 0);
    return () => clearTimeout(start);
  }, [commonPreviewId, commonFresh, operation, unknown]);
  const deploy = async () => {
    if (!commonFresh || !preview?.executionEnabled || preview.status !== 'PASS' || Date.parse(preview.expiresAt) <= Date.now() || operation || unknown || busy) return;
    key.current ||= newRequestKey(); setBusy(true); setError(''); onLockChange(true);
    const controller = new AbortController(); abort.current = controller;
    try {
      const outcome = await request<Operation>(`${base}/controller-operations`, controller.signal, { previewId: preview.previewId, contextHash: preview.contextHash, planDigest: preview.planDigest, requestKey: key.current });
      if (!outcome.operationId || !outcome.jobId || !outcome.state) throw new Error('Controller submission outcome is incomplete. Confirm the original request.');
      setOperation(outcome); onLockChange(true);
    } catch (failure) { if (!controller.signal.aborted) { const uncertain = !(failure instanceof ControllerRequestError && [400, 403, 404, 409, 422].includes(failure.status)); setUnknown(uncertain); if (!uncertain) { key.current = ''; onLockChange(false); } setError(failure instanceof Error ? failure.message : 'Controller submission outcome is unknown.'); } }
    finally { if (!controller.signal.aborted) setBusy(false); }
  };
  const confirm = async () => {
    setBusy(true); setError(''); const controller = new AbortController(); abort.current = controller;
    try {
      const outcome = await request<Operation>(`${base}/controller-operations/request/${encodeURIComponent(key.current)}`, controller.signal);
      if (!outcome.operationId || !outcome.jobId) throw new Error('Controller submission has not been confirmed. Keep the original request key.');
      setOperation(outcome); setUnknown(false); onLockChange(true);
    } catch (failure) { if (!controller.signal.aborted) setError(failure instanceof Error ? failure.message : 'Controller submission remains unconfirmed.'); }
    finally { if (!controller.signal.aborted) setBusy(false); }
  };
  const current = commonFresh && Boolean(preview);
  const frozen = commonFresh && (busy || checking) || Boolean(operation) || unknown;
  return <div>
    {commonFresh && <ControllerPhase value={error ? 'FAILED' : checking || (!preview && busy) ? 'RUNNING'
      : !preview ? 'IDLE' : preview.status === 'PASS' && Date.parse(preview.expiresAt) > now ? 'SUCCESS' : 'FAILED'} />}
    <details className="add-node-identity">
      <summary>Participant parcel settings</summary>
    <div className="add-node-fields">
      <label className="full">Participant cached parcel directories<textarea aria-label="Participant cached parcel directories" value={parcels} disabled={frozen} onChange={event => { setParcels(event.target.value); setPreview(null); }} /><small>Use {'{}'} when participants use the same cached parcel directory as the candidate. Otherwise map enrolled agent IDs to their actual approved parcel directories.</small></label>
    </div>
    </details>
    <AddNodePrecheckProgress running={commonFresh && (checking || (busy && !preview))} />
    {preview && current && !checking && !error && <>
      <p role="status">{separateProcesses ? 'Separate-process readiness' : 'Controller readiness'}: {Date.parse(preview.expiresAt) <= now ? 'EXPIRED' : preview.status}.</p>
      {preview.blockers.map(blocker => <p className="add-node-notice warning" key={blocker}>{blocker}</p>)}
    </>}
    {error && (commonFresh || operation || unknown) && <p role="alert" className="add-node-notice error">{error}</p>}
    {operation ? <p role="status">{separateProcesses ? 'Broker + Controller operation' : 'Controller operation'} {operation.state}. <Link to={`/jobs/${encodeURIComponent(operation.jobId)}`}>{separateProcesses ? 'Track broker and controller execution' : 'Track controller execution'}</Link>. {operation.state === 'SUCCEEDED' ? <>{separateProcesses ? 'Both process identities, voter membership, unfenced broker registration, stable health and atomic inventory publication verified.' : 'Voter identity, stable health and inventory publication verified.'} <Link to={`/clusters/${encodeURIComponent(clusterId)}/nodes`}>View cluster nodes</Link>.</> : <>{separateProcesses ? 'Controller admission alone does not confirm broker registration or publication of both processes.' : 'Observer startup alone does not confirm voter admission.'} {operation.error}</>}</p>
      : unknown ? <button className="add-node-button" disabled={busy} onClick={() => void confirm()}>{separateProcesses ? 'Check separate-process submission status' : 'Check controller submission status'}</button>
        : <button className="cd-primary-btn" disabled={!current || busy || checking || !preview?.executionEnabled || preview.status !== 'PASS' || Date.parse(preview.expiresAt) <= now} onClick={() => void deploy()}>{separateProcesses ? 'Deploy broker and controller' : 'Deploy controller'}</button>}
  </div>;
}

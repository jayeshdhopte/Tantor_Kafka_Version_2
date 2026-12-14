import { ControllerPhase } from './ControllerPrecheckState';
import { AddNodePrecheckProgress } from './AddNodePrecheckStatus';
import { useEffect, useEffectEvent, useRef, useState } from 'react';
import { useNavigate } from 'react-router-dom';
import type { ReadinessPreview } from '../hooks/useAddNodeReadiness';

export type ExpansionAcknowledgement = { acknowledgedControllerCount?: number };

type Props = { clusterId: string; hostId: string; layout: 'CONTROLLER' | 'SEPARATE'; brokerRack?: string;
  commonPreview: ReadinessPreview | null; runtimeTaskIds: string[]; expectedParticipants: number; maintenanceRequired: boolean; planContextHash?: string } & ExpansionAcknowledgement;
type Review = { schemaVersion: string; previewId: string; clusterId: string; hostId: string; contextHash: string;
  status: 'RUNNING' | 'PASS' | 'BLOCKED' | 'EXPIRED' | 'STALE'; expiresAt: string; executionEnabled: boolean; message: string;
  proposedPlan: { layout: string; quorumMode: string; kafkaVersion: string; kafkaClusterId: string;
    deploymentSettings?: { configDirectory: string; installPath: string }; processes: { role: string; nodeId: number; dataPaths: string[]; metadataPath: string; logPath: string; port: number; heapXmx: string }[] } };

export function QuorumExpansionExecution(props: Props) {
  const context = JSON.stringify([props.clusterId, props.hostId, props.layout, props.brokerRack, props.commonPreview?.previewId,
    props.commonPreview?.contextHash, [...props.runtimeTaskIds].sort(), props.maintenanceRequired, props.planContextHash]);
  return <ExecutionSession key={context} {...props} />;
}

function ExecutionSession({ clusterId, hostId, layout, brokerRack = '', commonPreview, runtimeTaskIds, expectedParticipants, maintenanceRequired, acknowledgedControllerCount }: Props) {
  const navigate = useNavigate();
  const [acknowledged, setAcknowledged] = useState(false);
  const [review, setReview] = useState<Review | null>(null);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState('');
  const [now, setNow] = useState(Date.now);
  const idempotencyKey = useRef(crypto.randomUUID());
  const request = useRef<AbortController | null>(null);
  const base = `/api/v1/ui/clusters/${encodeURIComponent(clusterId)}/add-node/expansions`;
  useEffect(() => () => request.current?.abort(), []);
  useEffect(() => { const timer = setInterval(() => setNow(Date.now()), 1000); return () => clearInterval(timer); }, []);
  const validReview = (value: Review) => value?.schemaVersion === 'add-quorum-review/v1' && value.clusterId === clusterId
    && value.hostId === hostId && /^[a-f0-9-]{36}$/.test(value.previewId) && /^[a-f0-9]{64}$/.test(value.contextHash)
    && Number.isFinite(Date.parse(value.expiresAt)) && ['RUNNING', 'PASS', 'BLOCKED', 'EXPIRED', 'STALE'].includes(value.status)
    && typeof value.executionEnabled === 'boolean' && typeof value.message === 'string' && value.proposedPlan?.layout === layout && value.proposedPlan.quorumMode === (maintenanceRequired ? 'STATIC' : 'DYNAMIC')
    && Array.isArray(value.proposedPlan.processes) && value.proposedPlan.processes.length === (layout === 'SEPARATE' ? 2 : 1);
  const previewId = review?.previewId;
  const polling = review?.status === 'RUNNING' && Date.parse(review.expiresAt) > now && !error;
  useEffect(() => {
    if (!previewId || !polling) return;
    const abort = new AbortController(); let timer: ReturnType<typeof setTimeout> | undefined;
    const poll = async () => {
      try {
        const response = await fetch(`${base}/previews/${encodeURIComponent(previewId)}`, { signal: abort.signal, cache: 'no-store' });
        const body = await response.json();
        if (!response.ok) throw new Error(body?.message || 'Expansion checks could not be read.');
        if (!validReview(body) || body.previewId !== previewId) throw new Error('Expansion evidence does not match this review.');
        if (abort.signal.aborted) return;
        setReview(body); setError('');
        if (body.status === 'RUNNING' && Date.parse(body.expiresAt) > Date.now()) timer = setTimeout(() => void poll(), 1500);
      } catch (failure) { if (!abort.signal.aborted) setError(failure instanceof Error ? failure.message : 'Expansion checks failed.'); }
    };
    void poll(); return () => { abort.abort(); if (timer) clearTimeout(timer); };
    // The keyed session freezes the selected host, layout and evidence references.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [base, previewId, polling]);
  const commonFresh = Boolean(commonPreview && !['RUNNING', 'STALE', 'EXPIRED'].includes(commonPreview.status) && Date.parse(commonPreview.expiresAt) > now
    && commonPreview.checks.filter(check => check.phase === 'COMMON').length === 21
    && commonPreview.checks.filter(check => check.phase === 'COMMON').every(check => check.status === 'PASS'));
  const brokerChecksPassed = layout !== 'SEPARATE' || commonPreview?.status === 'PASS';
  const readyToCheck = commonFresh && brokerChecksPassed && expectedParticipants > 0 && runtimeTaskIds.length === expectedParticipants;
  const check = useEffectEvent(async () => {
    if (!readyToCheck || busy || !commonPreview) return;
    const abort = new AbortController(); request.current = abort; setBusy(true); setError(''); setReview(null);
    try {
      const response = await fetch(`${base}/previews`, { method: 'POST', signal: abort.signal, headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ hostId, layout, commonPreviewId: commonPreview.previewId, runtimeTaskIds, brokerRack }) });
      const body = await response.json();
      if (!response.ok) throw new Error(body?.message || 'Expansion preflight could not be requested.');
      if (!validReview(body)) throw new Error('Unmatched expansion preflight response.');
      if (!abort.signal.aborted) { idempotencyKey.current = crypto.randomUUID(); setReview(body); }
    } catch (failure) { if (!abort.signal.aborted) setError(failure instanceof Error ? failure.message : 'Expansion preflight failed.'); }
    finally { if (!abort.signal.aborted) setBusy(false); }
  });
  const checkStarted = useRef(false);
  useEffect(() => {
    if (!readyToCheck || checkStarted.current) return;
    const start = setTimeout(() => {
      checkStarted.current = true;
      void check();
    }, 0);
    return () => clearTimeout(start);
  }, [readyToCheck]);
  const fresh = Boolean(review && Date.parse(review.expiresAt) > now);
  const remainingSeconds = review ? Math.max(0, Math.ceil((Date.parse(review.expiresAt) - now) / 1000)) : 0;
  const passed = fresh && review?.status === 'PASS' && readyToCheck;
  const canDeploy = passed && review?.executionEnabled && (!maintenanceRequired || acknowledged);
  const deploy = async () => {
    if (!review || !canDeploy || busy || Date.parse(review.expiresAt) <= Date.now()) return;
    const abort = new AbortController(); request.current = abort; setBusy(true); setError('');
    try {
      const response = await fetch(base, { method: 'POST', signal: abort.signal,
        headers: { 'Content-Type': 'application/json', 'Idempotency-Key': idempotencyKey.current },
        body: JSON.stringify({ previewId: review.previewId, contextHash: review.contextHash, acknowledgedControllerCount, maintenanceAcknowledged: acknowledged }) });
      const body = await response.json();
      if (!response.ok) throw new Error(body?.message || 'Expansion could not be submitted.');
      if (!/^[a-f0-9-]{36}$/.test(body?.jobId) || !/^[a-f0-9-]{36}$/.test(body?.operationId)) throw new Error('The deployment response is incomplete. Retry to recover the same operation.');
      if (!abort.signal.aborted) navigate(`/jobs/${encodeURIComponent(body.jobId)}`);
    } catch (failure) { if (!abort.signal.aborted) setError(failure instanceof Error ? failure.message : 'Submission failed. Retry uses the same operation key.'); }
    finally { if (!abort.signal.aborted) setBusy(false); }
  };
  const phase = error || !commonFresh || (review && !fresh) ? 'FAILED'
    : !readyToCheck ? 'FAILED'
    : !review || polling ? 'RUNNING' : review.status === 'PASS' ? 'SUCCESS' : 'FAILED';
  return <section aria-label="Expansion execution review">
    <ControllerPhase value={phase} />
    {maintenanceRequired && passed && <label className="cd-risk-ack">
      <input type="checkbox" disabled={busy} checked={acknowledged} onChange={event => setAcknowledged(event.target.checked)} />
      <span>I have scheduled downtime for the existing brokers and controllers.</span>
    </label>}
    <AddNodePrecheckProgress running={phase === 'RUNNING'} />
    {review && !error && !(polling && fresh) && <><p role="status">{fresh && review.status === 'PASS' ? 'Precheck successful' : fresh ? review.status : 'EXPIRED'} · {fresh ? review.message : 'Run precheck again before deploying.'}</p>
      {passed && <p role="timer">Precheck valid for {Math.floor(remainingSeconds / 60)}m {remainingSeconds % 60}s</p>}
      {passed && !review.executionEnabled && <p>Execution remains held until release acceptance is complete.</p>}
    </>}
    {error && <p role="alert" className="add-node-notice error">{error}</p>}
    <button className="cd-primary-btn" disabled={busy || !canDeploy} onClick={() => void deploy()}>Deploy {layout === 'SEPARATE' ? 'broker and controller' : 'controller'}</button>
  </section>;
}

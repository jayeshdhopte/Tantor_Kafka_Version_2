import { ControllerPhase } from './ControllerPrecheckState';
import { useEffect, useState } from 'react';
import { QuorumExpansionExecution, type ExpansionAcknowledgement } from './QuorumExpansionExecution';
import type { ReadinessPreview } from '../hooks/useAddNodeReadiness';
import { useParticipantRuntimeChecks, type InspectionParticipant } from './useParticipantRuntimeChecks';
import { AddNodePrecheckProgress } from './AddNodePrecheckStatus';

type Process = {
  role: 'controller' | 'broker'; nodeId: number | null; processRoles: string; configurationFile: string;
  serviceName: string; listenerPort: number | null; requiredDirectories: string[]; evidenceStatus: 'NOT_INSPECTED';
};
type Review = {
  schemaVersion: string; clusterId: string; hostId: string; kafkaClusterId: string; kafkaVersion: string;
  quorumMode: 'STATIC' | 'DYNAMIC' | 'UNKNOWN'; brokerRack: string; expiresAt: string;
  executionEnabled: false; status: 'PLANNING_ONLY'; maintenanceRequired: boolean; processes: Process[];
  steps: { code: string; name: string; scope: string; script: string }[];
  checks: { code: string; name: string; phase: string; status: string; expected: string; observed: string }[];
  recoveryRules: { checkpoint: string; requirement: string }[]; blockers: string[];
  contextHash: string; participants: InspectionParticipant[];
};

export function SeparateProcessAdditionPlanReview(props: { clusterId: string; hostId: string; brokerRack: string; commonPreview: ReadinessPreview | null } & ExpansionAcknowledgement) {
  return <SeparateReviewSession key={`${props.clusterId}:${props.hostId}:${props.brokerRack}`} {...props} />;
}

function SeparateReviewSession({ clusterId, hostId, brokerRack, commonPreview, acknowledgedControllerCount }: { clusterId: string; hostId: string; brokerRack: string; commonPreview: ReadinessPreview | null } & ExpansionAcknowledgement) {
  const [review, setReview] = useState<Review | null>(null);
  const [error, setError] = useState('');
  const [expired, setExpired] = useState(false);
  useEffect(() => {
    const abort = new AbortController();
    let timer: ReturnType<typeof setTimeout> | undefined;
    void (async () => {
      try {
        const params = new URLSearchParams({ hostId, brokerRack });
        const response = await fetch(`/api/v1/ui/clusters/${encodeURIComponent(clusterId)}/add-node/separate-plan?${params}`, { signal: abort.signal, cache: 'no-store' });
        const body = await response.json();
        if (!response.ok) throw new Error(body?.message || 'Separate-process planning is unavailable.');
        if (!validReview(body, clusterId, hostId, brokerRack)) throw new Error('Unmatched separate-process planning response.');
        if (abort.signal.aborted) return;
        setReview(body);
        const remaining = Date.parse(body.expiresAt) - Date.now();
        setExpired(remaining <= 0);
        if (remaining > 0) timer = setTimeout(() => setExpired(true), Math.min(remaining, 2147483647));
      } catch (failure) {
        if (!abort.signal.aborted) setError(failure instanceof Error ? failure.message : 'Separate-process review failed.');
      }
    })();
    return () => { abort.abort(); if (timer) clearTimeout(timer); };
  }, [clusterId, hostId, brokerRack]);

  if (error || expired) return <p role="alert" className="add-node-notice warning"><ControllerPhase value="FAILED" />{error || 'Planning review expired. Run precheck again.'}</p>;
  if (!review) return <AddNodePrecheckProgress running />;
  if (review.quorumMode === 'UNKNOWN') return <p role="alert" className="add-node-notice warning"><ControllerPhase value="FAILED" />The existing controller quorum could not be verified. Run precheck again.</p>;
  return <LayoutChecks key={review.contextHash} review={review} clusterId={clusterId} hostId={hostId} commonPreview={commonPreview}
    brokerRack={brokerRack} acknowledgedControllerCount={acknowledgedControllerCount} />;
}

function LayoutChecks({ review, clusterId, hostId, commonPreview, brokerRack, acknowledgedControllerCount }: {
  review: Review; clusterId: string; hostId: string; commonPreview: ReadinessPreview | null;
  brokerRack: string; acknowledgedControllerCount?: number;
}) {
  const evidence = useParticipantRuntimeChecks(clusterId, review.contextHash, review.participants);
  if (!evidence) return <AddNodePrecheckProgress running />;
  if (evidence.error) return <p role="alert" className="add-node-notice warning"><ControllerPhase value="FAILED" />{evidence.error}</p>;
  return <QuorumExpansionExecution clusterId={clusterId} hostId={hostId} layout="SEPARATE" commonPreview={commonPreview}
    brokerRack={brokerRack} runtimeTaskIds={evidence.taskIds} expectedParticipants={review.participants.length}
    maintenanceRequired={review.maintenanceRequired} planContextHash={review.contextHash} acknowledgedControllerCount={acknowledgedControllerCount} />;
}

function validReview(value: unknown, clusterId: string, hostId: string, brokerRack: string): value is Review {
  if (!value || typeof value !== 'object') return false;
  const body = value as Review;
  return body.schemaVersion === 'add-separate-review/v1' && body.clusterId === clusterId && body.hostId === hostId
    && typeof body.kafkaClusterId === 'string' && typeof body.kafkaVersion === 'string'
    && body.brokerRack === brokerRack && body.executionEnabled === false && body.status === 'PLANNING_ONLY'
    && ['STATIC', 'DYNAMIC', 'UNKNOWN'].includes(body.quorumMode) && body.maintenanceRequired === (body.quorumMode === 'STATIC')
    && Number.isFinite(Date.parse(body.expiresAt)) && Array.isArray(body.processes) && body.processes.length === 2
    && body.processes.every((process, index) => process && process.role === (index === 0 ? 'controller' : 'broker')
      && process.processRoles === process.role && process.configurationFile === `${process.role}.properties`
      && (process.nodeId === null || Number.isSafeInteger(process.nodeId) && process.nodeId > 0)
      && (process.listenerPort === null || Number.isInteger(process.listenerPort) && process.listenerPort > 0 && process.listenerPort <= 65535)
      && typeof process.serviceName === 'string' && Array.isArray(process.requiredDirectories) && process.requiredDirectories.every(path => typeof path === 'string') && process.evidenceStatus === 'NOT_INSPECTED')
    && Array.isArray(body.steps) && body.steps.every(step => step && typeof step.code === 'string' && typeof step.name === 'string' && typeof step.scope === 'string' && typeof step.script === 'string')
    && Array.isArray(body.checks) && body.checks.every(check => check && typeof check.code === 'string' && typeof check.name === 'string' && typeof check.phase === 'string' && typeof check.status === 'string')
    && Array.isArray(body.recoveryRules) && body.recoveryRules.every(rule => rule && typeof rule.checkpoint === 'string' && typeof rule.requirement === 'string')
    && Array.isArray(body.blockers) && body.blockers.every(blocker => typeof blocker === 'string');
}

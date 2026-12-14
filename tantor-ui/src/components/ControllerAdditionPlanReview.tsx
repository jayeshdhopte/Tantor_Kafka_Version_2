import { ControllerPhase } from './ControllerPrecheckState';
import { useEffect, useState } from 'react';
import { QuorumExpansionExecution, type ExpansionAcknowledgement } from './QuorumExpansionExecution';
import type { ReadinessPreview } from '../hooks/useAddNodeReadiness';
import { useParticipantRuntimeChecks, type InspectionParticipant } from './useParticipantRuntimeChecks';
import { AddNodePrecheckProgress } from './AddNodePrecheckStatus';

type Review = {
  schemaVersion: string; clusterId: string; hostId: string; kafkaClusterId: string; kafkaVersion: string;
  quorumMode: 'STATIC' | 'DYNAMIC' | 'UNKNOWN'; proposedControllerId: number | null; maintenanceRequired: boolean;
  executionEnabled: false; status: string; expiresAt: string; contextHash: string;
  participants: InspectionParticipant[];
  steps: { code: string; name: string; scope: string; script: string }[]; blockers: string[];
};

export function ControllerAdditionPlanReview(props: { clusterId: string; hostId: string; commonPreview: ReadinessPreview | null } & ExpansionAcknowledgement) {
  const { clusterId, hostId } = props;
  return <ControllerReviewSession key={`${clusterId}:${hostId}`} {...props} />;
}
function ControllerReviewSession({ clusterId, hostId, commonPreview, acknowledgedControllerCount }: { clusterId: string; hostId: string; commonPreview: ReadinessPreview | null } & ExpansionAcknowledgement) {
  const [review, setReview] = useState<Review | null>(null);
  const [error, setError] = useState('');
  const [expired, setExpired] = useState(false);
  useEffect(() => {
    const abort = new AbortController();
    let timer: ReturnType<typeof setTimeout> | undefined;
    void (async () => {
      try {
        const r = await fetch(`/api/v1/ui/clusters/${encodeURIComponent(clusterId)}/add-node/controller-plan?hostId=${encodeURIComponent(hostId)}`, { signal: abort.signal, cache: 'no-store' });
        const body = await r.json();
        if (!r.ok) throw new Error(body?.message || 'Controller planning is unavailable.');
        if (body?.schemaVersion !== 'add-controller-review/v1' || body.clusterId !== clusterId || body.hostId !== hostId
          || body.executionEnabled !== false || !['STATIC', 'DYNAMIC', 'UNKNOWN'].includes(body.quorumMode)
          || body.maintenanceRequired !== (body.quorumMode === 'STATIC') || !Array.isArray(body.steps) || !Array.isArray(body.participants)
          || !Array.isArray(body.blockers) || !Number.isFinite(Date.parse(body.expiresAt))) throw new Error('Unmatched controller planning response.');
        if (abort.signal.aborted) return;
        setReview(body);
        const remaining = Date.parse(body.expiresAt) - Date.now();
        setExpired(remaining <= 0);
        if (remaining > 0) timer = setTimeout(() => setExpired(true), Math.min(remaining, 2147483647));
      } catch (e) { if (!abort.signal.aborted) setError(e instanceof Error ? e.message : 'Controller review failed.'); }
    })();
    return () => { abort.abort(); if (timer) clearTimeout(timer); };
  }, [clusterId, hostId]);
  if (error || expired) return <p role="alert" className="add-node-notice warning"><ControllerPhase value="FAILED" />{error || 'Planning review expired. Run precheck again.'}</p>;
  if (!review) return <AddNodePrecheckProgress running />;
  if (review.quorumMode === 'UNKNOWN') return <p role="alert" className="add-node-notice warning"><ControllerPhase value="FAILED" />The existing controller quorum could not be verified. Run precheck again.</p>;
  return <LayoutChecks key={review.contextHash} review={review} clusterId={clusterId} hostId={hostId} commonPreview={commonPreview}
    acknowledgedControllerCount={acknowledgedControllerCount} />;
}

function LayoutChecks({ review, clusterId, hostId, commonPreview, acknowledgedControllerCount }: {
  review: Review; clusterId: string; hostId: string; commonPreview: ReadinessPreview | null;
  acknowledgedControllerCount?: number;
}) {
  const evidence = useParticipantRuntimeChecks(clusterId, review.contextHash, review.participants);
  if (!evidence) return <AddNodePrecheckProgress running />;
  if (evidence.error) return <p role="alert" className="add-node-notice warning"><ControllerPhase value="FAILED" />{evidence.error}</p>;
  return <QuorumExpansionExecution clusterId={clusterId} hostId={hostId} layout="CONTROLLER" commonPreview={commonPreview}
    runtimeTaskIds={evidence.taskIds} expectedParticipants={review.participants.length}
    maintenanceRequired={review.maintenanceRequired} planContextHash={review.contextHash} acknowledgedControllerCount={acknowledgedControllerCount} />;
}

import { useEffect, useState } from 'react';

export type InspectionParticipant = {
  hostId: string; role: string; nodeId: number; serviceName: string; configurationPath: string;
  evidenceStatus: string; serviceId?: string | null; inspectionAllowed?: boolean; runtimeInspectionAllowed?: boolean;
};
type Evidence = { schemaVersion: string; hostId: string; nodeId: number; role: string; serviceName: string; configPath: string;
  configSha256: string; unitSha256: string; pid: number; serviceActive: boolean; identityVerified: boolean;
  versionVerified: false; executionReady: false; observedAt: string; blockers: string[] };
type View = { taskId: string; serviceId: string; hostId: string; status: string; expiresAt: string;
  executionReady: false; message: string; evidence: Evidence | null; artifactVerified?: boolean; kafkaVersion?: string };

export function useParticipantRuntimeChecks(clusterId: string, contextHash: string, participants: InspectionParticipant[]) {
  const [result, setResult] = useState<{ contextHash: string; taskIds: string[]; error: string } | null>(null);
  useEffect(() => {
    const abort = new AbortController();
    const signal = abort.signal;
    let expiryTimer: ReturnType<typeof setTimeout> | undefined;
    const base = `/api/v1/ui/clusters/${encodeURIComponent(clusterId)}/add-node/runtime-inspections`;
    const check = async (url: string, participant: InspectionParticipant, taskId?: string) => {
      const response = await fetch(url, {
        signal, cache: 'no-store',
        ...(!taskId && { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ serviceId: participant.serviceId }) }),
      });
      const body = await response.json().catch(() => null);
      if (!response.ok) throw new Error(body?.message || 'Runtime inspection could not be completed.');
      const view = inspectionView(body, participant, taskId);
      if (!view) throw new Error('Runtime inspection returned mismatched evidence.');
      return view;
    };
    const observe = async (participant: InspectionParticipant) => {
      try {
        let view = await check(base, participant);
        while (view.status === 'RUNNING' && Date.parse(view.expiresAt) > Date.now()) {
          await new Promise(resolve => setTimeout(resolve, 1500));
          signal.throwIfAborted();
          view = await check(`${base}/${encodeURIComponent(view.taskId)}`, participant, view.taskId);
        }
        if (view.status !== 'OBSERVED' || !view.artifactVerified || Date.parse(view.expiresAt) <= Date.now()) {
          throw new Error(view.status === 'RUNNING' ? 'Runtime inspection expired.' : view.message);
        }
        return view;
      } catch (failure) {
        const reason = failure instanceof Error ? failure.message : 'Runtime inspection failed.';
        throw new Error(`${participant.hostId} (${participant.role}): ${reason}`, { cause: failure });
      }
    };
    void Promise.resolve().then(async () => {
      signal.throwIfAborted();
      const unavailable = participants.find(p => !p.serviceId || !p.inspectionAllowed || !p.runtimeInspectionAllowed);
      if (unavailable) throw new Error(`Runtime inspection is unavailable on ${unavailable.hostId} (${unavailable.role}). Verify the agent and recorded service path.`);
      if (!participants.length || new Set(participants.map(p => p.serviceId)).size !== participants.length) {
        throw new Error('Existing Kafka service inventory is incomplete. Refresh the cluster before rerunning precheck.');
      }
      const observations = await Promise.all(participants.map(observe));
      signal.throwIfAborted();
      const remaining = Math.min(...observations.map(view => Date.parse(view.expiresAt))) - Date.now();
      if (remaining <= 0) throw new Error('Runtime observations expired. Run precheck again.');
      setResult({ contextHash, taskIds: observations.map(view => view.taskId), error: '' });
      expiryTimer = setTimeout(() => setResult({ contextHash, taskIds: [], error: 'Runtime observations expired. Run precheck again.' }), remaining);
    }).catch(failure => {
      if (signal.aborted) return;
      abort.abort();
      setResult({ contextHash, taskIds: [], error: failure instanceof Error ? failure.message : 'Runtime inspection failed.' });
    });
    return () => { abort.abort(); if (expiryTimer) clearTimeout(expiryTimer); };
  }, [clusterId, contextHash, participants]);

  return result?.contextHash === contextHash ? result : null;
}

function inspectionView(value: unknown, participant: InspectionParticipant, taskId?: string): View | null {
  if (!value || typeof value !== 'object') return null;
  const input = value as View & { evidence: { schemaVersion?: string; identity?: Evidence; runtime?: { schemaVersion?: string; kafkaVersion?: string; archiveSha256?: string; classpathDigest?: string; proofSha256?: string; libraryCount?: number } } | null };
  if (input.evidence === null) return validView(input, participant, taskId) ? input : null;
  const report = input.evidence;
  const proof = report.runtime;
  if (report.schemaVersion !== 'add-node-runtime-inspection/v1' || !report.identity || !proof || proof.schemaVersion !== 'add-node-runtime/v1'
    || typeof proof.kafkaVersion !== 'string' || !/^4\.(1\.[012]|3\.0)$/.test(proof.kafkaVersion)
    || ![proof.archiveSha256, proof.classpathDigest, proof.proofSha256].every(hash => typeof hash === 'string' && /^[a-f0-9]{64}$/.test(hash))
    || !Number.isSafeInteger(proof.libraryCount) || (proof.libraryCount ?? 0) < 2 || (proof.libraryCount ?? 0) > 4096) return null;
  const normalized = { ...input, evidence: report.identity, artifactVerified: true, kafkaVersion: proof.kafkaVersion };
  return validView(normalized, participant, taskId) ? normalized : null;
}

function validView(value: unknown, p: InspectionParticipant, taskId?: string): value is View {
  if (!value || typeof value !== 'object') return false;
  const view = value as View;
  if (typeof view.taskId !== 'string' || !/^[a-f0-9-]{36}$/.test(view.taskId) || (taskId && view.taskId !== taskId)
    || view.serviceId !== p.serviceId || view.hostId !== p.hostId || view.executionReady !== false || typeof view.message !== 'string'
    || !['RUNNING', 'OBSERVED', 'BLOCKED', 'STALE', 'EXPIRED'].includes(view.status) || !Number.isFinite(Date.parse(view.expiresAt))) return false;
  if (view.evidence === null) return view.status !== 'OBSERVED';
  const e = view.evidence;
  return Boolean(e && e.schemaVersion === 'add-node-process/v1' && e.hostId === p.hostId && e.nodeId === p.nodeId && typeof e.role === 'string'
    && normalizedRole(e.role) === normalizedRole(p.role) && e.configPath === p.configurationPath
    && e.serviceName === (p.serviceName.endsWith('.service') ? p.serviceName : `${p.serviceName}.service`)
    && e.executionReady === false && e.versionVerified === false && Number.isSafeInteger(e.pid) && e.pid >= 0
    && typeof e.configSha256 === 'string' && typeof e.unitSha256 === 'string' && Number.isFinite(Date.parse(e.observedAt))
    && (view.status !== 'OBSERVED' || e.identityVerified === true && e.serviceActive === true));
}
function normalizedRole(role: string) { return (role === 'broker_controller' ? 'broker,controller' : role).split(',').map(value => value.trim()).sort().join(','); }

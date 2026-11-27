import { useEffect, useRef, useState } from 'react';
import { AddNodePrecheckProgress } from './AddNodePrecheckStatus';

type Stage = { id: string; status: string; message: string };

export function AddNodePackageStage({ base, previewId, eligible, disabled, onReady, onBusy }: {
  base: string; previewId: string; eligible: boolean; disabled: boolean; onReady: () => void; onBusy: (busy: boolean) => void;
}) {
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState('');
  const request = useRef<AbortController | null>(null);
  useEffect(() => () => request.current?.abort(), []);
  const start = async () => {
    if (busy || disabled || !eligible) return;
    const abort = new AbortController();
    request.current = abort;
    setError('');
    setBusy(true);
    onBusy(true);
    const read = async (path: string, method = 'GET'): Promise<Stage> => {
      const response = await fetch(path, { method, signal: abort.signal, cache: 'no-store' });
      const result = await response.json().catch(() => null);
      if (!response.ok) throw new Error(result?.message || 'Kafka package staging could not be requested.');
      if (typeof result?.id !== 'string' || !['PENDING', 'RUNNING', 'IN_PROGRESS', 'SUCCESS', 'FAILED', 'EXPIRED'].includes(result?.status))
        throw new Error('Unexpected Kafka package staging response.');
      return result;
    };
    try {
      let result = await read(`${base}/${encodeURIComponent(previewId)}/stage-package`, 'POST');
      const taskId = result.id;
      const deadline = Date.now() + 13 * 60 * 1000;
      while (['PENDING', 'RUNNING', 'IN_PROGRESS'].includes(result.status)) {
        await new Promise(resolve => setTimeout(resolve, 2500));
        abort.signal.throwIfAborted();
        if (Date.now() >= deadline) throw new Error('Kafka package staging timed out.');
        result = await read(`${base}/package-stage/${encodeURIComponent(taskId)}`);
        if (result.id !== taskId) throw new Error('Kafka package staging returned a different task.');
      }
      if (result.status !== 'SUCCESS') throw new Error(result.message || 'Kafka package staging did not complete.');
      if (!abort.signal.aborted) onReady();
    } catch (failure) {
      if (!abort.signal.aborted) setError(failure instanceof Error ? failure.message : 'Kafka package staging failed.');
    } finally {
      if (!abort.signal.aborted) {
        setBusy(false);
        onBusy(false);
      }
    }
  };
  if (!eligible && !busy && !error) return null;
  return <div>
    {busy ? <><p role="status">Staging the approved Kafka package…</p><AddNodePrecheckProgress running /></>
      : eligible && <button className="cd-secondary-btn compact" disabled={disabled} onClick={() => void start()}>Stage Kafka package</button>}
    {error && <p role="alert" className="add-node-notice warning">{error}</p>}
  </div>;
}

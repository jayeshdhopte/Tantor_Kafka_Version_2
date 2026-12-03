import { CheckCircle2, Loader2, Play, XCircle } from 'lucide-react';
import { useEffect, useRef, useState } from 'react';
import { selectedProcesses, type DeploymentSettings, type PortSettings } from '../utils/addNodeDeploymentSettings';
import type { AddNodeRole } from '../utils/kafkaDeploymentRoles';

export function AddNodePortCheck({ hostId, role, settings, inherited, external, disabled, onBusy }: {
  hostId: string;
  role: AddNodeRole;
  settings: DeploymentSettings;
  inherited?: PortSettings;
  external?: { clusterId: string; hostIp: string };
  disabled: boolean;
  onBusy: (busy: boolean) => void;
}) {
  const [result, setResult] = useState<{ key: string; status: 'running' | 'success' | 'failed'; message: string }>();
  const request = useRef<AbortController | null>(null);
  const ports = selectedProcesses(role).flatMap(process =>
    (['Port', 'JmxPort'] as const).map(suffix => {
      const field = `${process}${suffix}` as const;
      return settings[field] ?? inherited?.[field];
    }));
  const requiredPorts = ports.filter(port => port !== undefined && port > 0);
  const inheritedUnknown = ports.some(port => port === undefined);
  const key = JSON.stringify([hostId, role, external?.hostIp, ports]);
  const visible = result?.key === key ? result : undefined;

  useEffect(() => () => {
    if (request.current) {
      request.current.abort();
      request.current = null;
      onBusy(false);
    }
  }, [key, onBusy]);

  const check = async () => {
    if (request.current) return;
    if (!requiredPorts.length || new Set(requiredPorts).size !== requiredPorts.length) {
      setResult({ key, status: 'failed', message: requiredPorts.length
        ? 'Listener and JMX ports must be different on this host.'
        : 'Set a listener port in Node Configuration before checking ports.' });
      return;
    }
    const abort = new AbortController();
    request.current = abort;
    onBusy(true);
    setResult({ key, status: 'running', message: 'Checking TCP ports on the selected host…' });
    const externalBase = external && `/api/v1/ui/external-clusters/${encodeURIComponent(external.clusterId)}/add-node/port-checks`;
    const managedBase = `/api/v1/ui/hosts/${encodeURIComponent(hostId)}`;
    const read = async (path: string, payload?: object) => {
      const response = await fetch(path, {
        signal: abort.signal, cache: 'no-store',
        ...(payload && { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(payload) }),
      });
      const data = await response.json().catch(() => null);
      if (!response.ok || !data) throw new Error(data?.message || data?.error || 'Port check is unavailable.');
      return data;
    };
    try {
      const initial = externalBase ? await read(externalBase, { agentId: hostId, hostIp: external?.hostIp, ports: requiredPorts })
        : await read(managedBase + '/check-ports', { required_ports: requiredPorts.join(',') });
      const id = externalBase ? initial.id : initial.taskId;
      if (typeof id !== 'string' || !id) throw new Error('The server did not return a port check task.');
      const statusUrl = (externalBase || managedBase + '/check-prerequisites') + '/' + encodeURIComponent(id);
      const deadline = Date.now() + (externalBase ? 65000 : 135000);
      while (!abort.signal.aborted && Date.now() < deadline) {
        await new Promise(resolve => setTimeout(resolve, 1500));
        abort.signal.throwIfAborted();
        const data = await read(statusUrl);
        if (['PENDING', 'RUNNING', 'IN_PROGRESS', 'QUEUED'].includes(data.status)) continue;
        if (data.status !== 'SUCCESS') throw new Error(data.message || data.errorMsg || 'The host did not pass the port check.');
        const unavailable: number[] = data.unavailablePorts || [];
        if (unavailable.length) throw new Error(`Ports unavailable: ${unavailable.join(', ')}.`);
        setResult({ key, status: 'success', message: `Ports available: ${requiredPorts.join(', ')}.${inheritedUnknown ? ' Full precheck resolves default ports.' : ''}` });
        return;
      }
      if (!abort.signal.aborted) throw new Error('The host agent did not return a port check in time.');
    } catch (error) {
      if (!abort.signal.aborted) setResult({ key, status: 'failed', message: error instanceof Error ? error.message : 'Port check failed.' });
    } finally {
      if (request.current === abort) { request.current = null; onBusy(false); }
    }
  };

  return <div className="add-node-port-check">
    <button type="button" className="cd-figma-action-btn" disabled={disabled || visible?.status === 'running'} onClick={() => void check()}>
      <span>{visible?.status === 'running' ? 'Checking...'
        : visible?.status === 'success' ? 'Ports OK'
          : visible?.status === 'failed' ? 'Ports Failed' : 'Check Ports'}</span>
      {visible?.status === 'running' ? <Loader2 size={12} className="spin" />
        : visible?.status === 'success' ? <CheckCircle2 size={14} color="#069B68" />
          : visible?.status === 'failed' ? <XCircle size={14} color="#E15252" />
            : <Play size={10} fill="currentColor" />}
    </button>
    {visible && <span role={visible.status === 'failed' ? 'alert' : 'status'} className={visible.status === 'failed' ? 'cd-node-port-error' : undefined}>{visible.message}</span>}
  </div>;
}

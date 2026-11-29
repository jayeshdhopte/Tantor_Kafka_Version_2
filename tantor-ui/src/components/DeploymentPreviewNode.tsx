import { AlertTriangle, Loader2, XCircle } from 'lucide-react';

export function DeploymentPreviewNode({ host, address, role, detail, status }: {
  host: string; address?: string; role: string; detail?: string; status: string;
}) {
  return <div className="cd-preview-row">
    <div className="cd-node-main"><strong>{host}</strong><span>{address}</span></div>
    <div className="cd-role-copy"><strong>{role}</strong><span>{detail}</span></div>
    <DeploymentStatusBadge status={status} />
  </div>;
}

export function DeploymentStatusBadge({ status }: { status: string }) {
  const normalized = status || 'IDLE';
  const icon = normalized === 'SUCCESS'
    ? null
    : normalized === 'FAILED'
      ? <XCircle size={13} />
      : normalized === 'REBOOT_REQUIRED'
        ? <AlertTriangle size={13} />
        : normalized === 'RUNNING' || normalized === 'QUEUED'
          ? <Loader2 size={13} className="spin" />
          : null;

  let text;
  if (normalized === 'IDLE') {
    text = 'Idle';
  } else if (normalized === 'SUCCESS') {
    text = 'Success';
  } else if (normalized === 'FAILED') {
    text = 'Failed';
  } else if (normalized === 'RUNNING') {
    text = 'Running';
  } else if (normalized === 'QUEUED') {
    text = 'Queued';
  } else if (normalized === 'REBOOT_REQUIRED') {
    text = 'Reboot Required';
  } else {
    text = normalized;
  }

  return <span className={`cd-status ${normalized.toLowerCase()}`}>{icon}{text}</span>;
}

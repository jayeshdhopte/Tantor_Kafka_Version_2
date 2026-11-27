type Check = { code: string; name: string; status: string; remedy?: string };

export function AddNodePrecheckProgress({ running }: { running: boolean }) {
  return running && <div className="add-node-precheck-progress">
    <p role="status">Running precheckâ€¦</p>
    <div className="cd-progress" role="progressbar" aria-label="Add Node precheck"><span /></div>
  </div>;
}

export function AddNodePrecheckStatus({ running, passed, expired, error, checks, commonOnly }: {
  running: boolean; passed: boolean; expired: boolean; error: string;
  checks?: Check[]; commonOnly?: boolean;
}) {
  if (running) return <AddNodePrecheckProgress running />;
  if (error) return <p role="alert" className="add-node-notice error">{error}</p>;
  if (expired) return <p role="status" className="add-node-notice warning">Precheck expired. Run it again before deploying.</p>;
  if (passed) return commonOnly ? null : <p role="status">Precheck passed.</p>;
  if (!checks) return <p role="status">Precheck has not run.</p>;

  const visible = checks.filter(check => !['B01', 'B02'].includes(check.code));
  const blocker = visible.find(check => check.status === 'FAIL') ?? visible.find(check => check.status !== 'PASS');
  return <p role="alert" className="add-node-notice warning">
    Precheck blocked. {blocker ? <>{blocker.name}. {blocker.remedy || 'Resolve the issue and rerun the precheck.'}</>
      : 'Review the host and storage settings, then rerun the precheck.'}
  </p>;
}

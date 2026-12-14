import { createContext, useContext, useLayoutEffect, useState } from 'react';

type Phase = 'IDLE' | 'RUNNING' | 'SUCCESS' | 'FAILED';
export const DowntimeContext = createContext({ confirmedAtStart: false, confirmed: false });
export const ControllerPrecheckContext = createContext<((phase: Phase) => void) | null>(null);

// Common checks start planning. Only the final review can report success.
export function useControllerPrecheck(active: boolean) {
  const [phase, report] = useState<Phase>('RUNNING');
  return { report, phase: active ? phase : 'IDLE', running: active && phase === 'RUNNING' };
}

export function ControllerPhase({ value }: { value: Phase }) {
  const report = useContext(ControllerPrecheckContext);
  useLayoutEffect(() => {
    report?.(value);
    return () => report?.('RUNNING');
  }, [report, value]);
  return null;
}

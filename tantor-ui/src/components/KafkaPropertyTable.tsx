export type PropertyRow = {
  key: string;
  value: string;
  required?: boolean;
  locked?: boolean;
  readOnly?: boolean;
  useHostIp?: boolean;
  placeholder?: string;
  min?: number;
  max?: number;
};

export function KafkaPropertyTable({
  rows,
  hostIp,
  onUseHostIp,
  onChange,
}: {
  rows: PropertyRow[];
  hostIp?: string;
  onUseHostIp?: (key: string) => void;
  onChange: (key: string, value: string) => void;
}) {
  const showAction = Boolean(hostIp && onUseHostIp);
  return (
    <div className="cd-property-table-wrap">
      <table className="cd-property-table">
        <thead>
          <tr>
            <th style={{ width: showAction ? '33.33%' : '64%' }}>Key</th>
            <th style={{ width: showAction ? '33.33%' : '36%' }}>Value</th>
            {showAction && <th style={{ width: '33.33%' }}>Action</th>}
          </tr>
        </thead>
        <tbody>
          {rows.map(row => (
            <tr key={row.key} className={row.required && !row.value.trim() ? 'required-missing' : ''}>
              <td>
                <span className="cd-prop-key">{row.key}</span>
                {row.required && <small><b>*</b> Required</small>}
              </td>
              <td>
                <div style={{ display: 'flex', alignItems: 'center', gap: '24px' }}>
                  <input
                    aria-label={row.key}
                    type={row.min !== undefined || row.max !== undefined ? 'number' : 'text'}
                    min={row.min}
                    max={row.max}
                    readOnly={row.readOnly}
                    required={row.required}
                    value={row.value}
                    onChange={e => onChange(row.key, e.target.value)}
                    placeholder={row.placeholder ?? (row.required ? 'Required before preview' : '')}
                    style={{ flex: 1 }}
                  />
                </div>
              </td>
              {hostIp && onUseHostIp && (
                <td>
                  {row.useHostIp !== false && <button type="button" onClick={() => onUseHostIp(row.key)} style={{ display: 'inline-flex', alignItems: 'center', justifyContent: 'center', height: '40px', boxSizing: 'border-box', background: '#FFFFFF', border: '1px solid #CCCCCC', borderRadius: '8px', padding: '10px 16px', color: '#332849', fontSize: '14px', fontFamily: 'Satoshi, sans-serif', fontWeight: 400, whiteSpace: 'nowrap' }}>
                    Use {hostIp}
                  </button>}
                </td>
              )}
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

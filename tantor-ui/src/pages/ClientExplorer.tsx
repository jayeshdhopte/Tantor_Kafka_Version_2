import { Fragment, useEffect, useRef, useState } from 'react';
import { Link, useLocation, useNavigate } from 'react-router-dom';
import { ChevronDown, ChevronRight, Download, RefreshCw, X } from 'lucide-react';
import './ClientExplorer.css';

type Cluster = { id: string; name?: string; clusterName?: string; status?: string };
type Partition = { topic: string; partition: number; currentOffset: number; lag: number };
type Member = { memberId: string; clientId: string; host: string; partitions: Partition[] };
type Group = { cluster: Cluster; groupId: string; state: string; membersCount: number; totalLag: number; coordinatorId?: number | null; members: Member[] };
type Client = { cluster: Cluster; topic: string; ip: string; client: string; lastSeen?: string; group?: Group; partition?: Partition; memberId?: string };
type Row = { key: string; cells: (string | number)[]; clients: Client[]; group?: Group };
const name = (c: Cluster) => c.name || c.clusterName || c.id;
const ip = (host: string) => host.replace(/^\//, '');
const unique = (values: string[]) => [...new Set(values)].sort();
const date = (value?: string) => value ? new Date(value).toLocaleString('en-IN', { timeZone: 'Asia/Kolkata', hour12: false }) : 'Unavailable';
async function pool<T>(items: T[], work: (item: T) => Promise<void>) {
  let next = 0;
  await Promise.all(Array.from({ length: Math.min(4, items.length) }, async () => { while (next < items.length) await work(items[next++]); }));
}
export function ClientExplorer() {
  const location = useLocation(), navigate = useNavigate();
  const consumers = location.pathname === '/consumers';
  const [clusters, setClusters] = useState<Cluster[]>([]), [clients, setClients] = useState<Client[]>([]), [groups, setGroups] = useState<Group[]>([]);
  const [cluster, setCluster] = useState(''), [topic, setTopic] = useState(''), [client, setClient] = useState(''), [address, setAddress] = useState(''), [group, setGroup] = useState('');
  const [mode, setMode] = useState(0), [page, setPage] = useState(1), [expanded, setExpanded] = useState<Set<string>>(new Set());
  const [loading, setLoading] = useState(true), [errors, setErrors] = useState<string[]>([]), [scan, setScan] = useState<string>(), [refresh, setRefresh] = useState(0), [selected, setSelected] = useState<Group>();
  const dialog = useRef<HTMLDialogElement>(null);
  useEffect(() => { setMode(0); setPage(1); setExpanded(new Set()); setTopic(''); setGroup(''); setSelected(undefined); }, [consumers]);
  useEffect(() => { setPage(1); setExpanded(new Set()); }, [cluster, topic, client, address, group, mode]);
  useEffect(() => { if (selected) dialog.current?.showModal(); }, [selected]);
  useEffect(() => {
    const controller = new AbortController();
    let busy = false;
    const read = async (url: string) => {
      const response = await fetch(url, { signal: controller.signal, cache: 'no-store' });
      if (!response.ok) throw new Error(`HTTP ${response.status}`);
      return response.json();
    };
    const pages = async <T,>(url: string): Promise<T[]> => {
      const result: T[] = [];
      for (let page = 0; ; page++) {
        const data = await read(`${url}?page=${page}&size=100`);
        result.push(...data.content);
        if (!data.hasNext) return result;
      }
    };
    const load = async () => {
      if (busy) return;
      busy = true;
      const warnings: string[] = [], observed: Client[] = [], collected: Group[] = [];
      try {
        const inventory: Cluster[] = await read('/api/v1/ui/clusters');
        const available = inventory.filter(c => !['DELETED', 'DELETING'].includes(c.status || ''));
        const targets = available.filter(c => !cluster || c.id === cluster);
        await pool(targets, async c => {
          const base = `/api/v1/clusters/${encodeURIComponent(c.id)}`;
          try {
            if (consumers) {
              const summaries = await pages<Omit<Group, 'cluster' | 'members'>>(base + '/consumer-groups');
              // Process sequentially per cluster: at most four requests in flight across clusters.
              for (const summary of summaries) {
                try {
                  const detail = await read(base + '/consumer-groups/' + encodeURIComponent(summary.groupId));
                  const g: Group = { ...summary, ...detail, cluster: c, members: detail.members || [] };
                  collected.push(g);
                  for (const member of g.members) {
                    const assigned = member.partitions.length ? member.partitions : [undefined];
                    for (const p of assigned) observed.push({ cluster: c, topic: p?.topic || '', ip: ip(member.host || ''), client: member.clientId, group: g, partition: p, memberId: member.memberId });
                  }
                } catch (error) { warnings.push(`${name(c)} / ${summary.groupId}: ${String(error)}`); }
              }
            } else {
              const topics = await pages<{ name: string }>(base + '/topics');
              let unavailable = 0;
              for (const t of topics) {
                try {
                  const snapshot = await read(base + '/topics/' + encodeURIComponent(t.name) + '/producers');
                  if (snapshot.status !== 'AVAILABLE') unavailable++;
                  for (const row of snapshot.producers || []) observed.push({ cluster: c, topic: t.name, ip: row.clientIp, client: row.clientId, lastSeen: row.lastSeen });
                } catch (error) { warnings.push(`${name(c)} / ${t.name}: ${String(error)}`); }
              }
              if (unavailable) warnings.push(`${name(c)}: producer telemetry is incomplete or stale for ${unavailable} topic(s).`);
            }
          } catch (error) { warnings.push(`${name(c)}: ${String(error)}`); }
        });
        if (!controller.signal.aborted) { setClusters(available); setClients(observed); setGroups(collected); setScan(new Date().toISOString()); setErrors(warnings); }
      } catch (error) { if (!controller.signal.aborted) setErrors([`Could not load clients: ${String(error)}`]); }
      finally { busy = false; if (!controller.signal.aborted) setLoading(false); }
    };
    setLoading(true); setClients([]); setGroups([]); setScan(undefined); setErrors([]);
    void load();
    const timer = setInterval(() => void load(), 30000);
    return () => { controller.abort(); clearInterval(timer); };
  }, [consumers, cluster, refresh]);
  const filtered = clients.filter(r => (!topic || r.topic === topic) && r.ip.includes(address.trim()) && r.client.toLowerCase().includes(client.trim().toLowerCase()) && (!group || r.group?.groupId === group));
  let headers: string[], rows: Row[];
  if (!consumers && mode === 0) {
    headers = ['Cluster', 'Topic', 'Client IP', 'Client ID', 'Last seen (IST)'];
    rows = filtered.map(r => ({ key: JSON.stringify([r.cluster.id, r.topic, r.ip, r.client]), cells: [name(r.cluster), r.topic, r.ip, r.client, date(r.lastSeen)], clients: [r] }));
  } else if (consumers && mode === 0) {
    headers = ['Cluster', 'Consumer group ID', 'State', 'Members', topic ? 'Topic lag' : 'Total lag', 'Coordinator ID'];
    rows = groups.filter(g => (!group || g.groupId === group) && ((!topic && !client && !address) || filtered.some(r => r.group === g))).map(g => {
      const matching = filtered.filter(r => r.group === g);
      // Lag is per partition, not per member row; use Kafka’s group total unless a topic is selected.
      const lag = topic ? [...new Map(g.members.flatMap(m => m.partitions).filter(p => p.topic === topic).map(p => [p.topic + ':' + p.partition, p])).values()].reduce((sum, p) => sum + Math.max(0, p.lag), 0) : g.totalLag;
      return { key: JSON.stringify([g.cluster.id, g.groupId]), cells: [name(g.cluster), g.groupId, g.state, g.membersCount, lag, g.coordinatorId ?? 'Unavailable'], clients: matching, group: g };
    });
  } else {
    headers = consumers ? ['Cluster', 'Client IP', 'Client ID', 'Consumer group ID', 'Assigned topics', 'Partitions'] : ['Cluster', 'Client IP', 'Client ID', 'Associated topics', 'Last seen (IST)'];
    const grouped = new Map<string, Client[]>();
    for (const r of filtered) { const key = JSON.stringify([r.cluster.id, r.ip, r.client, r.group?.groupId]); grouped.set(key, [...(grouped.get(key) || []), r]); }
    rows = [...grouped].map(([key, list]) => {
      const r = list[0], topics = unique(list.map(x => x.topic).filter(Boolean));
      return { key, clients: list, cells: consumers ? [name(r.cluster), r.ip || 'Unavailable', r.client, r.group!.groupId, topics.length, new Set(list.filter(x => x.partition).map(x => JSON.stringify([x.topic, x.partition!.partition]))).size] : [name(r.cluster), r.ip, r.client, topics.length, date(list.map(x => x.lastSeen).filter((x): x is string => !!x).sort().at(-1))] };
    });
  }
  rows.sort((a,b) => a.key.localeCompare(b.key));
  const count = Math.max(1, Math.ceil(rows.length / 10)), current = Math.min(page, count);
  const topicLink = (r: Client) => r.topic ? <Link to={`/clusters/${encodeURIComponent(r.cluster.id)}/topics/${encodeURIComponent(r.topic)}?tab=${consumers ? 'consumers' : 'producers'}`}>{r.topic}</Link> : 'Unassigned';
  const details = (list: Client[]) => <table><thead><tr>{(consumers ? ['Client IP', 'Client ID', 'Assigned topic', 'Partition ID', 'Committed offset', 'Lag'] : ['Associated topic', 'Last seen (IST)']).map(h => <th key={h}>{h}</th>)}</tr></thead><tbody>{list.map((r,i) => <tr key={i}>{consumers ? <><td>{r.ip || 'Unavailable'}</td><td>{r.client}</td><td>{topicLink(r)}</td><td>{r.partition?.partition ?? '—'}</td><td>{r.partition && r.partition.currentOffset >= 0 ? r.partition.currentOffset : 'Uncommitted'}</td><td>{r.partition && r.partition.lag >= 0 ? r.partition.lag : 'Unavailable'}</td></> : <><td>{topicLink(r)}</td><td>{date(r.lastSeen)}</td></>}</tr>)}</tbody></table>;
  const exportCSV = () => {
    const csv = [headers, ...rows.map(r => r.cells)].map(r => r.map(value => { const text = String(value); return '"' + (/^[=+\-@\t\r]/.test(text) ? "'" : '') + text.replace(/"/g, '""') + '"'; }).join(',')).join('\r\n');
    const url = URL.createObjectURL(new Blob([csv], { type: 'text/csv;charset=utf-8' }));
    const a = document.createElement('a'); a.href = url; a.download = `${consumers ? 'consumers' : 'producers'}.csv`; a.click(); URL.revokeObjectURL(url);
  };
  return <section className="client-explorer">
    <div className="ce-crumb"><Link to="/clusters">Cluster</Link> / Client Explorer</div>
    <h1>Client Explorer</h1><p className="ce-subtitle">Explore producer and consumer clients across Kafka clusters.</p>
    <nav className="ce-tabs" aria-label="Client type">{['Producers', 'Consumers'].map((label,i) => <button key={label} className={consumers === !!i ? 'active' : ''} aria-current={consumers === !!i ? 'page' : undefined} onClick={() => navigate(i ? '/consumers' : '/producers')}>{label}</button>)}</nav>
    <div className="ce-filters">
      <label>Cluster<select value={cluster} onChange={e => { setCluster(e.target.value); setTopic(''); setGroup(''); }}><option value="">All clusters</option>{clusters.map(c => <option key={c.id} value={c.id}>{name(c)}</option>)}</select></label>
      <label>Topic<select value={topic} onChange={e => setTopic(e.target.value)}><option value="">All topics</option>{unique(clients.map(r => r.topic).filter(Boolean)).map(t => <option key={t}>{t}</option>)}</select></label>
      {consumers && <label>Consumer group<select value={group} onChange={e => setGroup(e.target.value)}><option value="">All consumer groups</option>{unique(groups.map(g => g.groupId)).map(g => <option key={g}>{g}</option>)}</select></label>}
      <label>Client ID<input value={client} onChange={e => setClient(e.target.value)} placeholder="Search client ID" /></label>
      <label>Client IP<input value={address} onChange={e => setAddress(e.target.value)} placeholder="Search client IP" /></label>
    </div>
    <div className="ce-toolbar"><div className="ce-segments">{(consumers ? ['By Group', 'By Consumer'] : ['By Topic', 'By Producer']).map((label,i) => <button key={label} className={mode === i ? 'active' : ''} aria-pressed={mode === i} onClick={() => setMode(i)}>{label}</button>)}</div><span className="ce-scan">{loading ? 'Loading live clients…' : `Last scan · ${date(scan)} IST`}</span><button onClick={() => setRefresh(r => r+1)} disabled={loading}><RefreshCw size={15} /> Refresh</button><button onClick={exportCSV} disabled={loading || !rows.length}><Download size={15} /> Export CSV</button></div>
    {!!errors.length && <div className="ce-warning" role="status"><strong>Some data could not be loaded.</strong> {errors.slice(0,6).join(' ')}{errors.length > 6 && ` (${errors.length - 6} more)`}</div>}
    <div className="ce-tablewrap"><table><thead><tr>{headers.map(h => <th key={h}>{h}</th>)}</tr></thead><tbody>{rows.slice((current-1)*10,current*10).map(row => <Fragment key={row.key}><tr>{row.cells.map((value,i) => <td key={i}>{i === 0 && (consumers || mode === 1) && <button className="ce-expand" aria-label={`${expanded.has(row.key) ? 'Collapse' : 'Expand'} ${row.cells.slice(0,3).join(' ')}`} aria-expanded={expanded.has(row.key)} onClick={() => setExpanded(old => { const next = new Set(old); if (next.has(row.key)) next.delete(row.key); else next.add(row.key); return next; })}>{expanded.has(row.key) ? <ChevronDown size={15}/> : <ChevronRight size={15}/>}</button>}{i === 1 && !consumers && mode === 0 ? topicLink(row.clients[0]) : i === 1 && row.group ? <button className="ce-link" onClick={() => setSelected(row.group)}>{value}</button> : value}</td>)}</tr>{expanded.has(row.key) && <tr><td colSpan={headers.length} className="ce-detail">{row.clients.length ? details(row.clients) : 'No live member assignments.'}</td></tr>}</Fragment>)}{!rows.length && <tr><td colSpan={headers.length} className="ce-empty">{loading ? 'Loading live clients…' : 'No matching clients.'}</td></tr>}</tbody></table></div>
    <footer className="ce-footer"><span>{rows.length} matching records</span><div><button aria-label="Previous page" disabled={current === 1} onClick={() => setPage(current-1)}>‹</button><span>{current} / {count}</span><button aria-label="Next page" disabled={current === count} onClick={() => setPage(current+1)}>›</button></div></footer>
    <p className="ce-notice">Live data · refreshes every 30 seconds. Producer records are recent observations, not guaranteed active connections. Consumer addresses describe live group members.</p>
    <dialog ref={dialog} className="ce-dialog" onCancel={() => setSelected(undefined)} onClose={() => setSelected(undefined)}>{selected && <><header><h2>Consumer Group Details</h2><button aria-label="Close group details" onClick={() => { dialog.current?.close(); setSelected(undefined); }}><X size={18}/></button></header><p>{name(selected.cluster)} / {selected.groupId}</p><div className="ce-summary"><div>State<strong>{selected.state}</strong></div><div>Members<strong>{selected.membersCount}</strong></div><div>Total lag<strong>{selected.totalLag}</strong></div><div>Coordinator ID<strong>{selected.coordinatorId ?? 'Unavailable'}</strong></div></div><h3>Members &amp; partition assignments</h3><div className="ce-tablewrap">{details(selected.members.flatMap(m => (m.partitions.length ? m.partitions : [undefined]).map(p => ({ cluster: selected.cluster, topic: p?.topic || '', ip: ip(m.host || ''), client: m.clientId, partition: p }))))}</div></>}</dialog>
  </section>;
}

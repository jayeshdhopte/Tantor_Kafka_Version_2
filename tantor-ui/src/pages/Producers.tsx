import { useState } from 'react';
import { useParams } from 'react-router-dom';
import { Radio } from 'lucide-react';
import { TopicProducers } from './TopicDetails';
import './Producers.css';
import './TopicDetails.css';
export function Producers() {
 const { id } = useParams<{ id: string }>();
 const [draft, setDraft] = useState('');
 const [selection, setSelection] = useState({ cluster: '', topic: '' });
 const topic = selection.cluster === id ? selection.topic : '';
 return <section className="producers-tab" aria-labelledby="producers-heading">
  <header className="producers-heading"><Radio size={22} aria-hidden="true" /><div><h2 id="producers-heading">Producers</h2><p>View producer observations for a topic in this cluster.</p></div></header>
  <form className="producers-topic-form" onSubmit={event => { event.preventDefault(); if (id && draft.trim()) setSelection({ cluster: id, topic: draft.trim() }); }}>
   <label htmlFor="producer-topic">Topic name</label>
   <input id="producer-topic" value={draft} onChange={event => setDraft(event.target.value)} required placeholder="Enter a topic name" />
   <button type="submit" disabled={!id || !draft.trim()}>View producers</button>
  </form>
  {topic && id ? <TopicProducers key={JSON.stringify([id, topic])} baseUrl={'/api/v1/clusters/' + encodeURIComponent(id) + '/topics/' + encodeURIComponent(topic)} /> : <p role="status">Enter a topic name to view its producer client IPs, client IDs and last-seen times.</p>}
 </section>;
}

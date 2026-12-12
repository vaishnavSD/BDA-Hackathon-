import { AlertCircle, RefreshCw } from 'lucide-react'
import { useEffect, useState } from 'react'
import { getJson } from '../services/api'

export function DataPanel({ title, endpoint, emptyTitle, emptyText, plantId }) {
  const [state, setState] = useState({ loading: true, error: '', data: null })
  const load = async () => {
    setState({ loading: true, error: '', data: null })
    const isPlantScoped = endpoint === '/machines' || endpoint === '/metrics/live'
    const scopedEndpoint = isPlantScoped && plantId
      ? `${endpoint}?plant_id=${encodeURIComponent(plantId)}`
      : endpoint
    try { setState({ loading: false, error: '', data: await getJson(scopedEndpoint) }) }
    catch (error) { setState({ loading: false, error: error.message, data: null }) }
  }
  useEffect(() => { load() }, [endpoint, plantId])
  return <section className="panel data-panel">
    <div className="panel-heading"><div><span className="eyebrow">FACTORYPULSE DATA</span><h2>{title}</h2></div><button className="icon-button" onClick={load} aria-label={`Refresh ${title}`}><RefreshCw size={16} /></button></div>
    {state.loading ? <div className="state-block"><span className="spinner" /><strong>Loading {title.toLowerCase()}</strong></div>
      : state.error ? <div className="state-block error-state"><AlertCircle size={22} /><strong>Could not load data</strong><p>{state.error}</p><button className="button-secondary" onClick={load}>Try again</button></div>
      : state.data?.available && state.data.items?.length ? <div className="data-list">{state.data.items.map((item, index) => <pre key={item.event_id || item.machine_id || index}>{JSON.stringify(item, null, 2)}</pre>)}</div>
      : <div className="state-block empty-state"><span className="empty-icon"><AlertCircle size={20} /></span><strong>{emptyTitle}</strong><p>{state.data?.message || emptyText}</p><span className="source-note">Data will appear when the pipeline is connected.</span></div>}
  </section>
}

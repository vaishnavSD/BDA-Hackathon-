import { AlertCircle, RefreshCw } from 'lucide-react'
import { useCallback, useEffect, useState } from 'react'
import { getJson } from '../services/api'

export function DataPanel({ title, endpoint, emptyTitle, emptyText, plantId }) {
  const [state, setState] = useState({ loading: true, error: '', data: null })
  const load = useCallback(async () => {
    setState(previous => ({ ...previous, loading: true, error: '' }))
    const scoped = (endpoint === '/machines' || endpoint === '/metrics/live' || endpoint === '/analytics/historical') && plantId
      ? `${endpoint}?plant_id=${encodeURIComponent(plantId)}` : endpoint
    try { setState({ loading: false, error: '', data: await getJson(scoped) }) }
    catch (error) { setState({ loading: false, error: error.message, data: null }) }
  }, [endpoint, plantId])
  useEffect(() => { load() }, [load])
  useEffect(() => {
    const onLive = event => {
      const type = event.detail?.type
      if ((endpoint === '/metrics/live' && type === 'telemetry') ||
          (endpoint === '/alerts' && type === 'alert') ||
          (endpoint === '/analytics/production' && type === 'production') ||
          (endpoint === '/predictions' && type === 'prediction')) load()
    }
    window.addEventListener('factorypulse:live', onLive)
    return () => window.removeEventListener('factorypulse:live', onLive)
  }, [endpoint, load])
  return <section className="panel data-panel">
    <div className="panel-heading"><div><span className="eyebrow">FACTORYPULSE DATA</span><h2>{title}</h2></div><button className="icon-button" onClick={load} aria-label={`Refresh ${title}`}><RefreshCw size={16} /></button></div>
    {state.loading ? <div className="state-block"><span className="spinner" /><strong>Loading {title.toLowerCase()}</strong></div>
      : state.error ? <div className="state-block error-state"><AlertCircle size={22} /><strong>Could not load data</strong><p>{state.error}</p><button className="button-secondary" onClick={load}>Try again</button></div>
      : state.data?.available && state.data.items?.length ? <div className="data-list">{state.data.items.map((item, index) => endpoint === '/predictions'
        ? <article className="insight-card" key={item.event_id || index}><div><strong>{item.machine_id}</strong><span className={`risk-badge risk-${String(item.risk_level || 'low').toLowerCase()}`}>{item.risk_level} · {(Number(item.risk_score) * 100).toFixed(1)}%</span></div><p>{item.recommendation}</p><small>Model {item.model_version} · {Number(item.inference_ms).toFixed(2)} ms inference</small></article>
        : endpoint === '/alerts'
          ? <article className="insight-card alert-insight" key={item.event_id || index}><div><strong>{item.machine_id}</strong><span className="risk-badge risk-high">{item.severity}</span></div><p>{item.message}</p>{item.risk_score != null && <small>Predicted risk: {(Number(item.risk_score) * 100).toFixed(1)}%</small>}</article>
          : <pre key={item.event_id || item.machine_id || index}>{JSON.stringify(item, null, 2)}</pre>)}</div>
      : <div className="state-block empty-state"><span className="empty-icon"><AlertCircle size={20} /></span><strong>{emptyTitle}</strong><p>{state.data?.message || emptyText}</p><span className="source-note">Data will appear when the pipeline is connected.</span></div>}
  </section>
}

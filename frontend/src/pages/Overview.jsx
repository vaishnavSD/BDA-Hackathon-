import { Activity, ArrowUpRight, Boxes, Gauge, ShieldAlert, Wrench } from 'lucide-react'
import { DataPanel } from '../components/DataPanel'

const metrics = [
  { label: 'Machines online', value: '—', note: 'Awaiting machine registry', icon: Boxes },
  { label: 'Production output', value: '—', note: 'Awaiting production events', icon: Gauge },
  { label: 'Active alerts', value: '—', note: 'Awaiting alert stream', icon: ShieldAlert },
  { label: 'Maintenance risk', value: '—', note: 'Awaiting ML inference', icon: Wrench },
]

export function Overview({ plantId }) {
  return <>
    <div className="page-intro"><div><span className="eyebrow">PLANT 01 / LIVE OVERVIEW</span><h1>Operations overview</h1><p>Monitor factory health, production, and emerging machine issues.</p></div><div className="date-chip"><Activity size={15} /> Live operations</div></div>
    <div className="metric-grid">{metrics.map(({ label, value, note, icon: Icon }) => <article className="metric-card" key={label}><div className="metric-top"><span>{label}</span><span className="metric-icon"><Icon size={17} /></span></div><strong className="metric-value">{value}</strong><span className="metric-note"><span className="note-mark" />{note}</span></article>)}</div>
    <div className="section-row"><div><span className="eyebrow">AT A GLANCE</span><h2>Factory activity</h2></div><span className="section-caption"><ArrowUpRight size={15} /> Live data connection</span></div>
    <div className="content-grid"><DataPanel title="Machine status" endpoint="/machines" plantId={plantId} emptyTitle="No machine data yet" emptyText="The machine registry has not been connected." /><div className="right-stack"><DataPanel title="Recent alerts" endpoint="/alerts" emptyTitle="No alert feed yet" emptyText="Alerts will show here when Spark streaming is connected." /><DataPanel title="Live telemetry" endpoint="/metrics/live" plantId={plantId} emptyTitle="Waiting for telemetry" emptyText="Live machine metrics will appear when Kafka and Spark outputs are connected." /></div></div>
  </>
}

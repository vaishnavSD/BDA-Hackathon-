import { DataPanel } from '../components/DataPanel'

const definitions = {
  machines: { title: 'Machine monitoring', eyebrow: 'ASSET HEALTH', endpoint: '/machines', emptyTitle: 'Machine registry is not connected', emptyText: 'Machine details will appear once the backend is connected to the agreed machine data source.' },
  analytics: { title: 'Production analytics', eyebrow: 'THROUGHPUT & EFFICIENCY', endpoint: '/analytics/production', emptyTitle: 'Production data is not connected', emptyText: 'Charts will be populated from the batch and streaming outputs after their contract is agreed.' },
  maintenance: { title: 'Predictive maintenance', eyebrow: 'RISK & RELIABILITY', endpoint: '/predictions', emptyTitle: 'Prediction service is not connected', emptyText: 'No risk scores are generated until the ML inference output is integrated.' },
  alerts: { title: 'Alerts & notifications', eyebrow: 'ATTENTION REQUIRED', endpoint: '/alerts', emptyTitle: 'Alert stream is not connected', emptyText: 'Alerts will appear when the streaming processor publishes its output.' },
}

export function SectionPage({ section, plantId }) {
  const page = definitions[section]
  return <><div className="page-intro"><div><span className="eyebrow">{page.eyebrow}</span><h1>{page.title}</h1><p>Factory data is shown as it becomes available from the connected services.</p></div></div><DataPanel title={page.title} endpoint={page.endpoint} plantId={plantId} emptyTitle={page.emptyTitle} emptyText={page.emptyText} /></>
}

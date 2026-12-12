import { NavLink } from 'react-router-dom'
import { Activity, Bell, Factory, Gauge, LayoutDashboard, Radio, Wrench } from 'lucide-react'

const links = [
  { to: '/', label: 'Overview', icon: LayoutDashboard, end: true },
  { to: '/machines', label: 'Machines', icon: Factory },
  { to: '/analytics', label: 'Production analytics', icon: Gauge },
  { to: '/maintenance', label: 'Predictive maintenance', icon: Wrench },
  { to: '/alerts', label: 'Alerts', icon: Bell },
]

export function Sidebar({ plant }) {
  return <aside className="sidebar">
    <a className="brand" href="/"><span className="brand-icon"><Activity size={20} /></span><span>Factory<span className="brand-light">Pulse</span><small>INDUSTRIAL INTELLIGENCE</small></span></a>
    <div className="nav-label">WORKSPACE</div>
    <nav>{links.map(({ to, label, icon: Icon, end }) => <NavLink key={to} to={to} end={end} className={({ isActive }) => `nav-link${isActive ? ' active' : ''}`}><Icon size={18} /><span>{label}</span>{label === 'Alerts' && <i className="nav-dot" />}</NavLink>)}</nav>
    <div className="sidebar-bottom"><div className="plant-card"><span className="plant-mark"><Factory size={17} /></span><div><strong>{plant?.name || 'Select a plant'}</strong><small>{plant?.plant_id || 'No plant selected'}</small></div><span className="plant-state" /></div><div className="user-row"><div className="avatar">FP</div><div><strong>Operations team</strong><small>FactoryPulse</small></div></div></div>
  </aside>
}

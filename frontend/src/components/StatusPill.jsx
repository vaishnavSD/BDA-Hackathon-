import { Wifi, WifiOff } from 'lucide-react'

export function StatusPill({ status }) {
  const live = status === 'connected'
  const label = status === 'waiting_for_pipeline' ? 'Awaiting pipeline' : status === 'reconnecting' || status === 'connecting' ? 'Connecting' : live ? 'Connected' : 'Offline'
  const Icon = live ? Wifi : WifiOff
  return <span className={`status-pill ${live ? 'is-live' : 'is-muted'}`}><Icon size={14} />{label}</span>
}

import { useEffect, useState } from 'react'
import { BrowserRouter, Route, Routes } from 'react-router-dom'
import { AlertCircle, Bell, ChevronDown, Clock3 } from 'lucide-react'
import { Sidebar } from './components/Sidebar'
import { StatusPill } from './components/StatusPill'
import { useLiveStatus } from './hooks/useLiveStatus'
import { getHealth, getJson } from './services/api'
import { Overview } from './pages/Overview'
import { SectionPage } from './pages/Sections'
import './styles.css'

function Shell() {
  const liveStatus = useLiveStatus()
  const [health, setHealth] = useState(null)
  const [plants, setPlants] = useState([])
  const [selectedPlantId, setSelectedPlantId] = useState(() => window.localStorage.getItem('factorypulse.plantId') || '')
  useEffect(() => {
    let active = true
    const refresh = () => getHealth().then(value => { if (active) setHealth(value) }).catch(() => { if (active) setHealth({ status: 'unavailable' }) })
    refresh()
    const timer = window.setInterval(refresh, 30000)
    return () => { active = false; window.clearInterval(timer) }
  }, [])
  useEffect(() => {
    let active = true
    getJson('/plants').then(result => {
      if (!active) return
      const availablePlants = result.items || []
      setPlants(availablePlants)
      const storedPlantIsAvailable = availablePlants.some(plant => plant.plant_id === selectedPlantId)
      const nextPlantId = storedPlantIsAvailable ? selectedPlantId : (availablePlants[0]?.plant_id || '')
      setSelectedPlantId(nextPlantId)
      if (nextPlantId) window.localStorage.setItem('factorypulse.plantId', nextPlantId)
    }).catch(() => { if (active) setPlants([]) })
    return () => { active = false }
  }, [])
  const selectedPlant = plants.find(plant => plant.plant_id === selectedPlantId) || null
  const selectPlant = event => {
    const plantId = event.target.value
    setSelectedPlantId(plantId)
    if (plantId) window.localStorage.setItem('factorypulse.plantId', plantId)
  }
  const hasUnavailableService = health && (health.status !== 'ok' || health.components?.pipeline?.status !== 'available')
  return <div className="app-shell"><Sidebar plant={selectedPlant} /><div className="main-shell"><header className="topbar"><div className="breadcrumb">Workspace <span>/</span><select className="plant-select" aria-label="Select plant" value={selectedPlantId} onChange={selectPlant} disabled={!plants.length}><option value="" disabled>Select a plant</option>{plants.map(plant => <option key={plant.plant_id} value={plant.plant_id}>{plant.name}</option>)}</select></div><div className="top-actions"><StatusPill status={liveStatus} /><span className="top-divider" /><button className="top-icon" aria-label="Notifications"><Bell size={18} /><i /></button><div className="top-user"><div className="avatar small-avatar">OP</div><span>Operations</span><ChevronDown size={14} /></div></div></header><main className="page-content"><Routes><Route path="/" element={<Overview plantId={selectedPlantId} />} /><Route path="/machines" element={<SectionPage section="machines" plantId={selectedPlantId} />} /><Route path="/analytics" element={<SectionPage section="analytics" plantId={selectedPlantId} />} /><Route path="/maintenance" element={<SectionPage section="maintenance" plantId={selectedPlantId} />} /><Route path="/alerts" element={<SectionPage section="alerts" plantId={selectedPlantId} />} /><Route path="*" element={<Overview plantId={selectedPlantId} />} /></Routes><div className={`integration-banner ${health?.status === 'unavailable' ? 'banner-error' : ''}`}><span className="banner-icon">{health?.status === 'unavailable' ? <AlertCircle size={17} /> : <Clock3 size={17} />}</span><span>{hasUnavailableService ? 'Pipeline integration pending. Dashboard values remain blank until connected services provide data.' : 'API health is being checked. Dashboard values are sourced only from connected services.'}</span></div></main></div></div>
}

export default function App() { return <BrowserRouter><Shell /></BrowserRouter> }

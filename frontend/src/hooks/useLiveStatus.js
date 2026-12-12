import { useEffect, useState } from 'react'
import { liveSocketUrl } from '../services/api'

export function useLiveStatus() {
  const [status, setStatus] = useState('connecting')
  const [events, setEvents] = useState([])
  useEffect(() => {
    let socket
    let timer
    let attempts = 0
    let stopped = false
    const connect = () => {
      if (stopped) return
      socket = new WebSocket(liveSocketUrl())
      socket.onopen = () => { attempts = 0; setStatus('connected') }
      socket.onmessage = (event) => {
        try {
          const message = JSON.parse(event.data)
          if (message.type === 'status') setStatus(message.state)
          else setEvents(previous => [message, ...previous].slice(0, 200))
        } catch { /* Ignore malformed frames. */ }
      }
      socket.onerror = () => socket.close()
      socket.onclose = () => {
        if (stopped) return
        setStatus('reconnecting')
        const delay = Math.min(1000 * (2 ** attempts), 15000)
        attempts += 1
        timer = window.setTimeout(connect, delay)
      }
    }
    connect()
    return () => { stopped = true; window.clearTimeout(timer); socket?.close() }
  }, [])
  return { status, events }
}

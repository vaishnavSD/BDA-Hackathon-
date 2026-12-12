const apiBase = (import.meta.env.VITE_API_BASE_URL || 'http://localhost:8000/api/v1').replace(/\/$/, '')
const healthBase = apiBase.replace(/\/api\/v1$/, '')

export async function getJson(path) {
  const response = await fetch(`${apiBase}${path}`, { headers: { Accept: 'application/json' } })
  if (!response.ok) {
    let message = `Request failed (${response.status})`
    try {
      const body = await response.json()
      message = body.detail || message
    } catch { /* Keep the HTTP status message. */ }
    throw new Error(message)
  }
  return response.json()
}

export async function getHealth() {
  const response = await fetch(`${healthBase}/health`, { headers: { Accept: 'application/json' } })
  if (!response.ok) throw new Error(`Health check failed (${response.status})`)
  return response.json()
}

export function liveSocketUrl() {
  const url = new URL(`${healthBase}/ws/live`)
  url.protocol = url.protocol === 'https:' ? 'wss:' : 'ws:'
  return url.toString()
}

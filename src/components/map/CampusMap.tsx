import { useEffect, useRef, useState } from 'react'
import mapboxgl from 'mapbox-gl'
import 'mapbox-gl/dist/mapbox-gl.css'

export interface MapPoint {
  name: string
  lat: number
  lng: number
  count: number
}

interface CampusMapProps {
  points: MapPoint[]
  theme: 'light' | 'dark'
}

const STYLE_URL: Record<'light' | 'dark', string> = {
  light: 'mapbox://styles/mapbox/light-v11',
  dark: 'mapbox://styles/mapbox/dark-v11',
}

export function CampusMap({ points, theme }: CampusMapProps) {
  const containerRef = useRef<HTMLDivElement>(null)
  const mapRef = useRef<mapboxgl.Map | null>(null)
  const markersRef = useRef<mapboxgl.Marker[]>([])
  const themeRef = useRef(theme)
  const [mapLoaded, setMapLoaded] = useState(false)
  const [mapError, setMapError] = useState<string | null>(null)
  const [retryVersion, setRetryVersion] = useState(0)

  const token = import.meta.env.VITE_MAPBOX_TOKEN

  useEffect(() => {
    if (!token || !containerRef.current || mapRef.current) return

    setMapLoaded(false)
    setMapError(null)
    mapboxgl.accessToken = token
    const map = new mapboxgl.Map({
      container: containerRef.current,
      style: STYLE_URL[theme],
      center: [-77.6, 40.9],
      zoom: 5.8,
      attributionControl: true,
    })
    mapRef.current = map
    map.addControl(new mapboxgl.NavigationControl({ showCompass: false }), 'top-right')

    const handleLoad = () => setMapLoaded(true)
    const handleError = (event: mapboxgl.ErrorEvent) => {
      if (!map.isStyleLoaded()) {
        setMapError(event.error.message || 'The map could not be loaded.')
      }
    }
    map.on('load', handleLoad)
    map.on('error', handleError)

    return () => {
      map.off('load', handleLoad)
      map.off('error', handleError)
      markersRef.current.forEach((marker) => marker.remove())
      markersRef.current = []
      map.remove()
      mapRef.current = null
    }
  }, [retryVersion, token])

  useEffect(() => {
    if (themeRef.current !== theme) {
      mapRef.current?.setStyle(STYLE_URL[theme])
      themeRef.current = theme
    }
  }, [theme])

  useEffect(() => {
    const map = mapRef.current
    if (!map || !mapLoaded || mapError) return

    markersRef.current.forEach((m) => m.remove())
    markersRef.current = []

    const max = Math.max(1, ...points.map((p) => p.count))

    points.forEach((point) => {
      const size = 14 + (point.count / max) * 26

      const el = document.createElement('div')
      el.style.width = `${size}px`
      el.style.height = `${size}px`
      el.style.borderRadius = '50%'
      el.style.background = 'var(--chart-accent)'
      el.style.opacity = '0.85'
      el.style.border = '2px solid white'
      el.style.boxShadow = '0 1px 4px rgba(0,0,0,0.35)'
      el.style.cursor = 'pointer'
      el.style.outline = 'none'
      el.setAttribute('role', 'button')
      el.setAttribute('tabindex', '0')
      el.setAttribute('aria-label', `${point.name}, ${point.count} incidents in the selected date range. Approximate campus center.`)

      const popupContent = document.createElement('div')
      popupContent.style.fontFamily = 'Inter, sans-serif'
      popupContent.style.fontSize = '12px'
      popupContent.style.color = '#1c1f26'
      const name = document.createElement('strong')
      name.textContent = point.name
      const count = document.createElement('p')
      count.textContent = `${point.count} incidents in the selected date range`
      count.style.margin = '4px 0 0'
      popupContent.append(name, count)

      const popup = new mapboxgl.Popup({ offset: size / 2 + 6, closeButton: false }).setDOMContent(popupContent)

      const marker = new mapboxgl.Marker({ element: el })
        .setLngLat([point.lng, point.lat])
        .setPopup(popup)
        .addTo(map)

      el.addEventListener('focus', () => { el.style.outline = '3px solid var(--focus-ring)' })
      el.addEventListener('blur', () => { el.style.outline = 'none' })
      el.addEventListener('keydown', (event) => {
        if (event.key === 'Enter' || event.key === ' ') {
          event.preventDefault()
          marker.togglePopup()
        }
      })

      markersRef.current.push(marker)
    })
  }, [mapError, mapLoaded, points])

  if (!token) {
    return (
      <div
        className="flex items-center justify-center h-[420px] rounded-card text-sm text-center px-6"
        style={{ background: 'var(--surface-sunken)', color: 'var(--text-muted)' }}
      >
        No Mapbox token found. Add VITE_MAPBOX_TOKEN to your .env file to enable the map.
      </div>
    )
  }

  return (
    <div
      className="relative h-[420px] w-full overflow-hidden rounded-card"
      role="region"
      aria-label="Map of Penn State campuses with markers sized by incident count"
    >
      <div ref={containerRef} className="h-full w-full" />
      {!mapLoaded && !mapError && (
        <div
          className="absolute inset-0 flex items-center justify-center text-sm"
          role="status"
          style={{ background: 'var(--surface-sunken)', color: 'var(--text-muted)' }}
        >
          Loading campus map…
        </div>
      )}
      {mapError && (
        <div
          className="absolute inset-0 flex flex-col items-center justify-center gap-2 px-6 text-center text-sm"
          role="alert"
          style={{ background: 'var(--surface-sunken)', color: 'var(--text-secondary)' }}
        >
          <p>Campus map failed to load: {mapError}</p>
          <button
            type="button"
            className="underline"
            onClick={() => setRetryVersion((version) => version + 1)}
          >
            Retry map
          </button>
        </div>
      )}
    </div>
  )
}

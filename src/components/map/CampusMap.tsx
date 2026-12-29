import { useEffect, useRef } from 'react'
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

  const token = import.meta.env.VITE_MAPBOX_TOKEN

  // Create the map once.
  useEffect(() => {
    if (!token || !containerRef.current || mapRef.current) return

    mapboxgl.accessToken = token
    mapRef.current = new mapboxgl.Map({
      container: containerRef.current,
      style: STYLE_URL[theme],
      center: [-77.6, 40.9],
      zoom: 5.8,
      attributionControl: true,
    })
    mapRef.current.addControl(new mapboxgl.NavigationControl({ showCompass: false }), 'top-right')

    return () => {
      mapRef.current?.remove()
      mapRef.current = null
    }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [token])

  // Swap style when theme changes.
  useEffect(() => {
    if (mapRef.current) {
      mapRef.current.setStyle(STYLE_URL[theme])
    }
  }, [theme])

  // Rebuild markers whenever the data changes.
  useEffect(() => {
    if (!mapRef.current) return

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
        .addTo(mapRef.current!)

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
  }, [points])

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
      ref={containerRef}
      className="h-[420px] w-full rounded-card overflow-hidden"
      role="region"
      aria-label="Map of Penn State campuses with markers sized by incident count"
    />
  )
}

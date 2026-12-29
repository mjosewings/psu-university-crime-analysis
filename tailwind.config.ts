import type { Config } from 'tailwindcss'

export default {
  darkMode: 'class',
  content: ['./index.html', './src/**/*.{ts,tsx}'],
  theme: {
    extend: {
      colors: {
        navy: {
          950: '#04101f',
          900: '#0a1628',
          800: '#0f1f38',
          700: '#162b4d',
        },
        psu: {
          navy: '#041e42',
          blue: '#1e407c',
          light: '#96bee6',
        },
        ink: {
          light: '#1c1f26',
          dark: '#e7ebf2',
        },
        amber: {
          accent: '#c98b2e',
        },
      },
      fontFamily: {
        display: ['"Source Serif 4"', 'Georgia', 'serif'],
        sans: ['"Inter"', 'system-ui', 'sans-serif'],
        mono: ['"IBM Plex Mono"', 'monospace'],
      },
      borderRadius: {
        card: '10px',
      },
    },
  },
  plugins: [],
} satisfies Config

import react from '@vitejs/plugin-react'
import { defineConfig } from 'vite'

// In development (`npm run dev`), Vite serves the site on :5173 with hot reload
// and forwards /api to the Go API on :8080. In production the Go API serves the
// built files itself, so there is only one server.
export default defineConfig({
  plugins: [react()],
  server: {
    proxy: { '/api': 'http://localhost:8080' },
  },
})

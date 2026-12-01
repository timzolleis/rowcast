import react from "@vitejs/plugin-react"
import { defineConfig } from "vite"

export default defineConfig({
  plugins: [react()],
  server: {
    port: 5211,
    strictPort: true,
    proxy: { "/rpc": "http://localhost:3211" },
  },
})

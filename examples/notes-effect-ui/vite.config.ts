import { defineConfig } from "vite"

export default defineConfig({
  server: {
    port: 5212,
    strictPort: true,
    proxy: { "/rpc": "http://localhost:3212" },
  },
})

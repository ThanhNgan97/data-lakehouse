import { defineConfig, loadEnv } from 'vite';
import react from '@vitejs/plugin-react';

// https://vitejs.dev/config/
export default defineConfig(({ mode }) => {
  const { VITE_API_URL } = loadEnv(mode, process.cwd());
  const apiUrl = new URL(VITE_API_URL || '/api', 'http://localhost:8000');

  return {
    plugins: [react()],
    server: {
      port: 3000,
      open: true,
      proxy: {
        '^/api(?:/|\\?|$)': {
          target: apiUrl.origin,
          changeOrigin: true,
          rewrite: (path) => path.replace(/^\/api(?=\/|\?|$)/, apiUrl.pathname.replace(/\/$/, '')),
        },
      },
    },
    build: {
      outDir: 'build',
    },
  };
});

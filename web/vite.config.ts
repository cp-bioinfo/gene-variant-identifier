import react from "@vitejs/plugin-react";
import { defineConfig } from "vite";

export default defineConfig({
  plugins: [react()],
  worker: {
    format: "es",
  },
  build: {
    target: "es2022",
    sourcemap: false,
    rollupOptions: {
      output: {
        manualChunks: {
          table: ["@tanstack/react-table", "@tanstack/react-virtual"],
          excel: ["exceljs"],
        },
      },
    },
  },
});

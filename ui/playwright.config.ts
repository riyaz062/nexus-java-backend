import { defineConfig } from "@playwright/test";
export default defineConfig({
  testDir: "tests",
  timeout: 65000,
  expect: { timeout: 25000 },
  workers: 1,
  outputDir: "../.local/browser",
  use: {
    baseURL: "http://127.0.0.1:3000",
    channel: process.env.CHROME_CHANNEL || undefined,
    viewport: { width: 1360, height: 930 },
  },
});

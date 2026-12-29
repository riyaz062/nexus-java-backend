// Record a short sequence of actual UI states after a successful checkout.
import { chromium } from "@playwright/test";
import { execFileSync } from "node:child_process";
import { mkdirSync } from "node:fs";
const browser = await chromium.launch({
  channel: process.env.CHROME_CHANNEL || undefined,
});
const page = await browser.newPage({ viewport: { width: 1280, height: 980 } });
let frame = 0;
const dir = "../.local/record";
mkdirSync(dir, { recursive: true });
mkdirSync("../docs", { recursive: true });
async function capture() {
  await page.screenshot({ path: dir + "/state" + frame++ + ".png" });
}
try {
  await page.goto("http://127.0.0.1:3000");
  await page.locator(".overview .CONFIRMED").waitFor();
  await page.getByText("Connected").waitFor();
  await capture();
  await page.locator(".decision").nth(1).click();
  await capture();
  await page.getByRole("button", { name: "What if?" }).click();
  await capture();
  await page.getByRole("button", { name: /Run simulation/ }).click();
  await page.getByText("ReverseDebit", { exact: false }).waitFor();
  await capture();
  await capture();
  await page.getByRole("button", { name: "Close", exact: true }).click();
  await page.getByRole("button", { name: "Live", exact: true }).click();
  await page.getByRole("button", { name: "Ledger" }).click();
  await page.getByText("DEBIT · demo").waitFor();
  await capture();
  execFileSync("ffmpeg", [
    "-loglevel",
    "error",
    "-y",
    "-framerate",
    "1/2",
    "-i",
    dir + "/state%d.png",
    "-filter_complex",
    "scale=1050:-1:flags=lanczos,split[a][b];[a]palettegen[p];[b][p]paletteuse=dither=bayer",
    "-frames:v",
    String(frame),
    "-loop",
    "0",
    "../docs/demo.gif",
  ]);
} finally {
  await browser.close();
}

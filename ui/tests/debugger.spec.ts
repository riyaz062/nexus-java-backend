import { test, expect } from "@playwright/test";
test("checkout, event stream, historical scrub and isolated refund", async ({
  page,
}) => {
  const errors: string[] = [];
  page.on("pageerror", (e) => errors.push(e.message));
  await page.goto("/");
  await expect(page.getByText("Balanced")).toBeVisible();
  await page.getByRole("button", { name: "New order" }).first().click();
  await expect(page.getByRole("button", { name: /Place order/ })).toContainText(
    "$25.00",
  );
  await page.getByRole("button", { name: /Place order/ }).click();
  await expect(page.locator(".overview .badge")).toHaveText("Confirmed");
  await expect(page.getByText("Connected")).toBeVisible();
  await expect(page.locator(".decision")).toHaveCount(4);
  await page.locator(".decision").nth(1).click();
  await expect(page.locator(".overview .badge")).toHaveText("Debiting");
  await page.getByRole("button", { name: "What if?" }).click();
  await page.getByRole("button", { name: /Run simulation/ }).click();
  await expect(page.locator(".comparison")).toContainText("Cancelled");
  await expect(page.locator(".comparison")).toContainText("ReverseDebit");
  await page.getByRole("button", { name: "Close", exact: true }).click();
  await page.getByRole("button", { name: "Live", exact: true }).click();
  await expect(page.locator(".overview .badge")).toHaveText("Confirmed");
  await page.getByRole("button", { name: "Ledger" }).click();
  await expect(page.locator(".pad")).toContainText("DEBIT");
  await page.getByRole("button", { name: "Timeline" }).click();
  await expect(page.locator(".toast")).toHaveCount(0);
  await page.screenshot({ path: "../.local/desktop.png", fullPage: true });
  await page.setViewportSize({ width: 390, height: 840 });
  await page.screenshot({ path: "../.local/mobile.png", fullPage: true });
  expect(
    await page.evaluate(() => document.body.scrollWidth),
  ).toBeLessThanOrEqual(390);
  expect(errors).toEqual([]);
});

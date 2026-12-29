import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { readFileSync } from "node:fs";
const envelope = JSON.parse(
  readFileSync(new URL("../contracts/envelope.schema.json", import.meta.url)),
);
import { randomUUID } from "node:crypto";
import { setTimeout as pause } from "node:timers/promises";
const url = process.env.NEXUS_URL || "http://127.0.0.1:3000/v1/";
let headers = {};
async function api(path, body, key = randomUUID(), expected, extra = {}) {
  const r = await fetch(url + path, {
    headers: {
      ...headers,
      "Idempotency-Key": key,
      "Content-Type": "application/json",
      ...extra,
    },
    method: body ? "POST" : "GET",
    body: JSON.stringify(body),
    signal: AbortSignal.timeout(10000),
  });
  if (expected) assert.equal(r.status, expected, path);
  else if (!r.ok) throw Error(path + " " + r.status + " " + (await r.text()));
  return r.json();
}
async function until(fn, ms = 90000) {
  const end = Date.now() + ms;
  let error;
  while (Date.now() < end) {
    try {
      const res = await fn();
      if (res) return res;
    } catch (e) {
      error = e;
    }
    await pause(600);
  }
  throw error || Error("Timed out waiting for " + fn);
}
await until(async () => {
  headers = { Authorization: "Bearer " + (await api("session")).token };
  await Promise.all(
    ["orders", "stock", "audit", "receipts", "chaos"].map((p) => api(p)),
  );
  return true;
}, 150000);
const mid = process.argv.includes("--mid-debit");
const chaos = mid || process.argv.includes("--crash");
function restartCount() {
  const container = execFileSync("docker", ["compose", "ps", "-q", "payment"], {
    encoding: "utf8",
  }).trim();
  assert.ok(container, "Payment container missing");
  return Number(
    execFileSync(
      "docker",
      ["inspect", "--format", "{{.RestartCount}}", container],
      { encoding: "utf8" },
    ),
  );
}
const restarts = chaos ? restartCount() : 0;
const delay = process.argv.includes("--delay");
const wallet = async () => +(await api("wallets/demo")).balanceMinor;
const before = await wallet();
const stock = async () =>
  (await api("stock")).find((x) => x.sku === "BLUE").free;
const initial = await stock();
const payload = {
  checkoutId: randomUUID(),
  walletId: "demo",
  currency: "USD",
  lines: [{ sku: "BLUE", qty: 2 }],
};
const key = randomUUID();
if (chaos || delay)
  console.log(
    await api(
      "chaos",
      chaos
        ? {
            target: "payment",
            hook: mid ? "MID_DEBIT" : "AFTER_DEBIT_COMMIT",
            delayMs: 0,
          }
        : { target: "inventory", hook: "BEFORE", delayMs: 6000 },
    ),
  );
const responses = await Promise.all(
  Array.from({ length: 5 }, () => api("orders", payload, key, 202)),
);
assert.equal(new Set(responses.map((x) => x.orderId)).size, 1);
const id = responses[0].orderId;
console.log("5 concurrent submissions →", id);
await api("orders", { ...payload, checkoutId: randomUUID() }, key, 409);
const final = await until(async () => {
  const o = await api("orders/" + id);
  return ["CONFIRMED", "CANCELLED"].includes(o.state) && o;
});
console.log("terminal", final.state, final.reason || "");
if (!chaos) assert.equal(final.state, delay ? "CANCELLED" : "CONFIRMED");
const confirmed = final.state === "CONFIRMED";
await until(
  async () => (await api("receipts")).filter((r) => r.oid === id).length === 1,
);
const entries = await until(async () => await api("ledger/orders/" + id));
const events = await api("debug/" + id + "/timeline");
for (const fact of [...events.decisions, ...events.nodes]) {
  for (const field of envelope.required) assert.ok(field in fact, field);
  assert.ok(envelope.properties.type.enum.includes(fact.type), fact.type);
  assert.equal(fact.schemaVersion, 1);
  assert.equal(fact.orderId, id);
  assert.match(
    fact.traceparent,
    new RegExp(envelope.properties.traceparent.pattern),
  );
}
assert.equal(events.state.state, final.state);
assert.equal(
  new Set(events.decisions.map((e) => e.traceparent.split("-")[1])).size,
  1,
);
assert.equal((await api("debug/" + id + "/state?seq=1")).state, "RESERVING");
if (confirmed) {
  assert.equal(entries.length, 2);
  const run = await api("debug/" + id + "/simulations", {
    forkSeq: 2,
    fault: "COMMIT_DROP_REPLY",
    walletBeforeMinor: before,
  });
  assert.equal(run.simulated.state, "CANCELLED");
  assert.equal(+run.simulated.walletMinor, before);
  assert.equal(run.simulated.free.BLUE, initial);
}
assert.equal(
  entries.reduce((s, e) => s + e.delta, 0),
  0,
);
assert.ok(entries.filter((e) => e.kind === "DEBIT").length <= 2);
assert.equal(await wallet(), before - (confirmed ? 2500 : 0));
assert.equal(await stock(), initial - (confirmed ? 2 : 0));
assert.deepEqual(await api("audit"), { drift: 0, invalid: 0, imbalance: 0 });
if (chaos)
  assert.equal(
    restartCount(),
    restarts + 1,
    "Expected one real Payment restart",
  );
console.log(
  "PASS",
  entries.length,
  "ledger entries, one receipt, stock, balance and trace verified",
);

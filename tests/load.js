import http from "k6/http";
import { check } from "k6";
import { Trend } from "k6/metrics";

const base = __ENV.BASE_URL || "http://gateway:8080/v1/";
const accept = new Trend("nexus_accept_ms", true);
const rate = Number(__ENV.RATE || 2);
const duration = __ENV.DURATION || "5s";
export const options = {
  scenarios: {
    checkout: {
      executor: "constant-arrival-rate",
      rate,
      timeUnit: "1s",
      duration,
      preAllocatedVUs: Math.max(4, Math.ceil(rate / 2)),
      maxVUs: Math.max(16, rate * 2),
    },
  },
  thresholds: {
    checks: ["rate==1"],
    http_req_failed: ["rate<0.001"],
    dropped_iterations: ["count==0"],
    nexus_accept_ms: ["p(95)<120"],
  },
  summaryTrendStats: ["avg", "med", "p(95)", "p(99)", "max"],
};
export function setup() {
  const token = http.get(base + "session").json("token");
  const r = http.get(base + "orders", {
    headers: { Authorization: "Bearer " + token },
  });
  if (r.status !== 200) throw Error("Order API unavailable");
  return token;
}
export default function (token) {
  const id = "xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx".replace(/[xy]/g, (c) => {
    const v = Math.floor(Math.random() * 16);
    return (c === "x" ? v : (v & 3) | 8).toString(16);
  });
  const body = {
    checkoutId: id,
    currency: "USD",
    walletId: "demo",
    lines: [{ sku: "BLUE", qty: 1 }],
  };
  const result = http.post(base + "orders", JSON.stringify(body), {
    headers: {
      "Idempotency-Key": id,
      Authorization: "Bearer " + token,
      "Content-Type": "application/json",
    },
  });
  if (
    check(result, {
      accepted: (r) => r.status === 202 && r.json("state") === "RESERVING",
    })
  )
    accept.add(result.timings.duration);
}

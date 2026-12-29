import { setTimeout as delay } from "node:timers/promises";
const root = "http://127.0.0.1:3000/v1/";
const end = Date.now() + 180000;
while (Date.now() < end) {
  try {
    const { token } = await (
      await fetch(root + "session", { signal: AbortSignal.timeout(4000) })
    ).json();
    await Promise.all(
      ["products", "stock", "wallets/demo", "receipts", "chaos"].map(
        async (p) => {
          const res = await fetch(root + p, {
            headers: { Authorization: "Bearer " + token },
            signal: AbortSignal.timeout(4000),
          });
          if (!res.ok) throw Error(p);
          await res.json();
        },
      ),
    );
    console.log("Nexus is ready at http://127.0.0.1:3000");
    process.exit(0);
  } catch {
    await delay(2000);
  }
}
throw Error(
  "Services did not become ready within 180s. Check docker compose logs.",
);

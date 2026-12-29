let token = "",
  expires = 0;
async function session() {
  if (Date.now() >= expires) {
    const r = await fetch("/v1/session", { cache: "no-store" });
    if (!r.ok) throw Error("Gateway unavailable");
    token = (await r.json()).token;
    expires = Date.now() + 3500000;
  }
  return "Bearer " + token;
}
export async function api(
  path: string,
  body?: unknown,
  key: string = crypto.randomUUID(),
  version?: number,
) {
  const headers: Record<string, string> = { Authorization: await session() };
  if (body) {
    headers["Content-Type"] = "application/json";
    headers["Idempotency-Key"] = key;
    if (version) headers["If-Match"] = '"' + version + '"';
  }
  const r = await fetch("/v1/" + path, {
    method: body ? "POST" : "GET",
    headers,
    body: JSON.stringify(body),
  });
  if (!r.ok)
    throw Error(
      (await r.json().catch(() => ({}))).detail ||
        path.split("/")[0] + " unavailable (" + r.status + ")",
    );
  return r.json();
}
export function stream(
  id: string,
  onEvent: () => void,
  onStatus: (up: boolean) => void,
) {
  const ac = new AbortController();
  let cursor = "0";
  async function connect() {
    try {
      const r = await fetch("/v1/debug/" + id + "/stream", {
        signal: ac.signal,
        headers: { Authorization: await session(), "Last-Event-ID": cursor },
      });
      if (!r.ok || !r.body) throw Error();
      const reader = r.body.pipeThrough(new TextDecoderStream()).getReader();
      let buffer = "";
      onStatus(true);
      while (!ac.signal.aborted) {
        const { value, done } = await reader.read();
        if (done) break;
        buffer += value;
        const lines = buffer.split("\n");
        buffer = lines.pop()!;
        for (const line of lines)
          if (line.startsWith("id:")) {
            cursor = line.slice(3).trim();
            onEvent();
          }
      }
    } catch {
      /* reconnect using the last contiguous decision */
    }
    if (!ac.signal.aborted) {
      onStatus(false);
      setTimeout(() => {
        if (!ac.signal.aborted) connect();
      }, 1500);
    }
  }
  connect();
  return () => ac.abort();
}

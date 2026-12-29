import React, { useState, useEffect, useRef } from "react";
import { createRoot } from "react-dom/client";
import {
  Activity,
  ArrowRight,
  Box,
  Check,
  ChevronRight,
  Copy,
  ExternalLink,
  FlaskConical,
  GitBranch,
  Headphones,
  Keyboard,
  Camera,
  Layers3,
  Plus,
  Radio,
  Receipt,
  RotateCcw,
  Search,
  ShieldCheck,
  ShoppingBag,
  Wallet,
  X,
  Zap,
  AlertCircle,
  Pause,
  Play,
  PackageCheck,
} from "lucide-react";
import { api, stream } from "./api";
import "./style.css";

type Order = {
  orderId: string;
  state: string;
  createdAt: string;
  totalMinor: string;
  version: number;
  lines: { sku: string; qty: number }[];
  reason?: string;
  walletAfterMinor?: string;
};
type Fact = {
  type: string;
  seq: number;
  source: string;
  messageId: string;
  causeId: string;
  occurredAt: string;
  traceparent: string;
  payload: { snapshot: Order; inputType: string; to: string; command?: Fact };
};
type Timeline = {
  decisions: Fact[];
  nodes: Fact[];
  state: Order;
  missingSources: string[];
};
type Product = { sku: string; name: string; price: number };
type Ledger = { id: string; account: string; kind: string; delta: number };
type Branch = {
  state: string;
  netChargeMinor: string;
  walletMinor: string;
  free: Record<string, number>;
  steps: {
    command: string;
    input: string;
    state: string;
    walletMinor: string;
  }[];
};
const money = (v: string | number) =>
  (Number(v) / 100).toLocaleString("en-US", {
    style: "currency",
    currency: "USD",
    minimumFractionDigits: 2,
  });
const time = (v: string) => new Date(v).toLocaleTimeString("en-GB");
const short = (v: string) => v.slice(0, 8).toUpperCase();
const icon = { BLUE: Headphones, KEY: Keyboard, CAM: Camera };
const title = (s: string) => s.charAt(0) + s.slice(1).toLowerCase();
const split = (s: string) => s.replace(/([a-z])([A-Z])/g, "$1 $2");
function traceLink(trace: string) {
  const query = {
    trace: {
      datasource: "tempo",
      queries: [{ refId: "A", queryType: "traceql", query: trace }],
      range: { from: "now-24h", to: "now" },
    },
  };
  return (
    "http://localhost:3001/explore?schemaVersion=1&panes=" +
    encodeURIComponent(JSON.stringify(query))
  );
}
function Badge({ state }: { state: string }) {
  return <span className={"badge " + state}>{title(state)}</span>;
}

function App() {
  const [orders, setOrders] = useState<Order[]>([]),
    [selected, select] = useState(""),
    [q, search] = useState("");
  const [timeline, setTimeline] = useState<Timeline>(),
    [index, scrub] = useState(-1),
    [live, setLive] = useState(false);
  const [modal, open] = useState(""),
    [tab, setTab] = useState("Timeline"),
    [error, fail] = useState(""),
    [toast, notify] = useState("");
  const [products, catalog] = useState<Product[]>([]),
    [sku, pick] = useState("BLUE"),
    [qty, quantity] = useState(2);
  const [balance, wallet] = useState(""),
    [audit, verify] = useState<boolean>(),
    [stock, supply] = useState<Record<string, number>>({});
  const [entries, ledger] = useState<Ledger[]>([]),
    [receipts, inbox] = useState<string[]>([]);
  const [ledgerReady, connected] = useState(false);
  const [busy, setBusy] = useState(false),
    [fault, inject] = useState("COMMIT_DROP_REPLY"),
    [branch, result] = useState<Branch>();
  const [target, aim] = useState("payment"),
    [mode, arm] = useState("AFTER_DEBIT_COMMIT"),
    [assumed, assume] = useState(0);
  const checkout = useRef(crypto.randomUUID()),
    [playing, play] = useState(false);
  const product = products.find((p) => p.sku === sku);
  const decisions = timeline?.decisions || [],
    latest = timeline?.state;
  const current =
    index < 0 ? decisions.length - 1 : Math.min(index, decisions.length - 1);
  const fact = decisions[current],
    state = fact?.payload.snapshot;
  const fork = decisions.find((d) => d.type === "ReservationAccepted");
  const hasReceipt = receipts.includes(selected);

  async function refresh() {
    try {
      const list: Order[] = await api("orders");
      setOrders(list);
      select((s) => s || list[0]?.orderId || "");
      fail("");
    } catch (e) {
      fail(String(e));
    }
    api("products")
      .then(catalog)
      .catch(() => {});
    api("wallets/demo")
      .then((r) => wallet(r.balanceMinor))
      .catch(() => wallet(""));
    api("audit")
      .then((r) => verify(!r.invalid && !r.drift && !r.imbalance))
      .catch(() => verify(undefined));
    api("stock")
      .then((r) =>
        supply(
          Object.fromEntries(
            r.map((s: { sku: string; free: number }) => [s.sku, s.free]),
          ),
        ),
      )
      .catch(() => supply({}));
    api("receipts")
      .then((r) => inbox(r.map((s: { oid: string }) => s.oid)))
      .catch(() => {});
  }
  useEffect(() => {
    refresh();
    const t = setInterval(refresh, 5000);
    return () => clearInterval(t);
  }, []);
  useEffect(() => {
    setTimeline(undefined);
    scrub(-1);
    play(false);
    setTab("Timeline");
    ledger([]);
    setLive(false);
    result(undefined);
    if (!selected) return;
    let closed = false,
      serial = 0;
    const update = async () => {
      const n = ++serial;
      try {
        const data = await api("debug/" + selected + "/timeline");
        if (!closed && n === serial) {
          setTimeline(data);
          setOrders((arr) =>
            arr.map((x) => (x.orderId === selected ? data.state : x)),
          );
        }
      } catch {
        /* stream and periodic resync both retry */
      }
      api("ledger/orders/" + selected)
        .then((r) => {
          if (!closed && n === serial) {
            ledger(r);
            connected(true);
          }
        })
        .catch(() => {
          if (!closed) connected(false);
        });
    };
    update();
    const stop = stream(selected, update, setLive),
      t = setInterval(update, 5000);
    return () => {
      closed = true;
      stop();
      clearInterval(t);
    };
  }, [selected]);
  useEffect(() => {
    if (!toast) return;
    const t = setTimeout(() => notify(""), 3000);
    return () => clearTimeout(t);
  }, [toast]);
  useEffect(() => {
    if (!playing) return;
    const t = setTimeout(() => {
      if (current >= decisions.length - 1) {
        play(false);
        scrub(-1);
      } else scrub(current + 1);
    }, 850);
    return () => clearTimeout(t);
  }, [playing, current, decisions.length]);
  async function act(fn: () => Promise<void>) {
    setBusy(true);
    try {
      await fn();
    } catch (e) {
      notify(String(e));
    } finally {
      setBusy(false);
    }
  }
  function submit() {
    act(async () => {
      const id = checkout.current;
      const order = await api(
        "orders",
        {
          checkoutId: id,
          walletId: "demo",
          currency: "USD",
          lines: [{ sku, qty }],
        },
        id,
      );
      checkout.current = crypto.randomUUID();
      select(order.orderId);
      search("");
      open("");
      refresh();
      notify("Order accepted · " + short(order.orderId));
    });
  }
  const newOrder = () => {
    open("order");
    checkout.current = crypto.randomUUID();
  };
  const filtered = orders.filter((o) =>
    (o.orderId + o.state + o.lines[0].sku)
      .toLowerCase()
      .includes(q.toLowerCase()),
  );
  const shown = decisions.slice(0, current + 1);
  const steps = [
    [ShoppingBag, "Order", "OrderAccepted"],
    [Box, "Inventory", "ReservationAccepted"],
    [Wallet, "Payment", "DebitAccepted"],
    [PackageCheck, "Allocation", "OrderConfirmed"],
  ] as const;
  const cancel = () =>
    act(async () => {
      if (!latest) return;
      const action = latest.state === "REVIEW" ? "resume" : "cancel";
      await api(
        "orders/" + selected + "/" + action,
        { ticket: "console-" + Date.now() },
        crypto.randomUUID(),
        latest.version,
      );
      notify("Request accepted");
      refresh();
    });
  return (
    <>
      <header>
        <div className="shell top">
          <div className="logo">
            <Layers3 />
            Nexus
          </div>
          <div className="divider" />
          <span className="env">
            <i /> Local workspace
          </span>
          <div className="grow" />
          <a href="http://localhost:3001/d/nexus" target="_blank">
            <Activity /> Grafana <ExternalLink size={13} />
          </a>
          <button className="chaos" onClick={() => open("chaos")}>
            <Zap /> Chaos controls
          </button>
          <span className="avatar">NX</span>
        </div>
      </header>
      <main className="shell">
        <div className="heading">
          <div>
            <div className="kicker">
              <GitBranch /> TIME TRAVEL DEBUGGER
            </div>
            <h1>Order workspace</h1>
          </div>
          <button className="primary" onClick={newOrder}>
            <Plus /> New order
          </button>
        </div>
        {error && <p className="error">{error} · Retrying automatically</p>}
        <section className="metrics">
          <div>
            <Wallet />
            <span>
              Demo wallet<strong>{balance ? money(balance) : "Offline"}</strong>
            </span>
          </div>
          <div>
            <ShieldCheck />
            <span>
              Ledger audit
              <strong className={audit ? "green" : ""}>
                {audit === undefined
                  ? "Offline"
                  : audit
                    ? "Balanced"
                    : "Check ledger"}
              </strong>
            </span>
          </div>
          <div>
            <Receipt />
            <span>
              Receipts
              <strong>
                {receipts.length} <small>latest 100</small>
              </strong>
            </span>
          </div>
          <div>
            <Radio />
            <span>
              Decision stream
              <strong>
                {!selected ? "Idle" : live ? "Connected" : "Connecting"}
              </strong>
            </span>
          </div>
        </section>
        <div className="workspace">
          <aside className="panel">
            <div className="row">
              <h2>Orders</h2>
              <span className="count">{orders.length}</span>
            </div>
            <label className="search">
              <Search />
              <input
                placeholder="Search orders"
                value={q}
                onChange={(e) => search(e.target.value)}
              />
            </label>
            <div className="feed">
              {filtered.map((o) => (
                <button
                  key={o.orderId}
                  className={
                    "order " + (o.orderId === selected ? "active" : "")
                  }
                  onClick={() => select(o.orderId)}
                >
                  <div className="row">
                    <b>#{short(o.orderId)}</b>
                    <Badge state={o.state} />
                  </div>
                  <div className="row muted">
                    <span>
                      {time(o.createdAt)} · {o.lines[0].sku}
                    </span>
                    <span>{money(o.totalMinor)}</span>
                  </div>
                </button>
              ))}
              {!filtered.length && (
                <p className="muted">
                  {q ? "No matching orders" : "No orders yet"}
                </p>
              )}
            </div>
          </aside>
          {!state ? (
            <section className="panel empty">
              <Layers3 />
              <h2>
                {selected ? "Loading order history…" : "Start a checkout"}
              </h2>
              <p>Watch each service process a new order.</p>
              <button className="primary" onClick={newOrder}>
                New order
              </button>
            </section>
          ) : (
            <section className="detail">
              <div className="panel overview">
                <div className="row wrap">
                  <div>
                    <div className="id">
                      <h2>#{short(selected)}</h2>
                      <button
                        aria-label="Copy order ID"
                        onClick={() =>
                          navigator.clipboard
                            .writeText(selected)
                            .then(() => notify("Order ID copied"))
                        }
                      >
                        <Copy />
                      </button>
                      <Badge state={state.state} />
                    </div>
                    <div className="muted">
                      {state.lines
                        .map(
                          (l) =>
                            l.qty +
                            " × " +
                            (products.find((p) => p.sku === l.sku)?.name ||
                              l.sku),
                        )
                        .join(", ")}{" "}
                      · {money(state.totalMinor)} · {time(state.createdAt)}
                    </div>
                  </div>
                  <div className="actions">
                    {["RESERVING", "DEBITING", "REVIEW"].includes(
                      latest!.state,
                    ) && (
                      <button onClick={cancel}>
                        {latest!.state === "REVIEW" ? "Resume" : "Cancel"}
                      </button>
                    )}
                    <button
                      disabled={!fork}
                      onClick={() => {
                        assume(
                          latest?.walletAfterMinor
                            ? Number(latest.walletAfterMinor) +
                                Number(latest.totalMinor)
                            : Number(balance),
                        );
                        result(undefined);
                        open("simulate");
                      }}
                    >
                      <FlaskConical /> What if?
                    </button>
                  </div>
                </div>
                {!!timeline?.missingSources.length && (
                  <p className="error">
                    Partial history · {timeline.missingSources.join(", ")}{" "}
                    offline
                  </p>
                )}
                <div className="flow">
                  {steps.map(([Icon, label, type], i) => {
                    const done = shown.some((d) => d.type === type);
                    const stopped =
                      shown.some((d) => d.type === "CancellationStarted") &&
                      !done;
                    const active =
                      !done &&
                      !stopped &&
                      (i === 0 ||
                        shown.some((d) => d.type === steps[i - 1][2]));
                    return (
                      <div
                        key={label}
                        className={done ? "done" : active ? "waiting" : ""}
                      >
                        <div className="node">
                          <Icon />
                          {done && <Check className="tick" />}
                        </div>
                        <b>{label}</b>
                        <small>
                          {done
                            ? ["Accepted", "Reserved", "Debited", "Confirmed"][
                                i
                              ]
                            : stopped
                              ? "Stopped"
                              : active
                                ? "Pending"
                                : "Waiting"}
                        </small>
                      </div>
                    );
                  })}
                </div>
                {state.reason && (
                  <p className="error">Compensation · {state.reason}</p>
                )}
                <div className="scrub">
                  <button
                    aria-label="Play history"
                    onClick={() => {
                      if (!playing && current === decisions.length - 1)
                        scrub(0);
                      play(!playing);
                    }}
                  >
                    {playing ? <Pause /> : <Play />}
                  </button>
                  <input
                    type="range"
                    min={0}
                    max={decisions.length - 1}
                    value={current}
                    onChange={(e) => {
                      play(false);
                      scrub(+e.target.value);
                    }}
                  />
                  <b>
                    {current + 1} / {decisions.length}
                  </b>
                  <button
                    className={index === -1 ? "green" : ""}
                    onClick={() => {
                      play(false);
                      scrub(-1);
                    }}
                  >
                    <RotateCcw /> Live
                  </button>
                </div>
              </div>
              <div className="panel inspect">
                <nav>
                  {["Timeline", "Event JSON", "Ledger", "Services"].map((t) => (
                    <button
                      className={tab === t ? "chosen" : ""}
                      onClick={() => setTab(t)}
                      key={t}
                    >
                      {t}
                    </button>
                  ))}
                </nav>
                {tab === "Timeline" &&
                  decisions.map((d, i) => (
                    <button
                      key={d.messageId}
                      className={
                        "decision " +
                        (i === current ? "focus" : "") +
                        (i > current ? " future" : "")
                      }
                      onClick={() => {
                        play(false);
                        scrub(i);
                      }}
                    >
                      <span className="seq">{i + 1}</span>
                      <span>
                        <b>{split(d.type)}</b>
                        <small>{d.payload.inputType}</small>
                      </span>
                      <span>{title(d.payload.to)}</span>
                      <code>
                        {time(d.occurredAt)}.
                        {d.occurredAt.split(".")[1]?.slice(0, 3)}
                      </code>
                      <ChevronRight />
                    </button>
                  ))}
                {tab === "Event JSON" && (
                  <pre>{JSON.stringify(fact, null, 2)}</pre>
                )}
                {tab === "Ledger" &&
                  (!ledgerReady ? (
                    <p className="pad">Waiting for Payment to reconnect…</p>
                  ) : (
                    <div className="pad">
                      <h3>Live journal · USD</h3>
                      {entries.map((e) => (
                        <p key={e.id + e.account} className="row">
                          <code>
                            {e.kind} · {e.account.split(":")[0]}
                          </code>
                          <b className={e.delta > 0 ? "green" : ""}>
                            {money(e.delta)}
                          </b>
                        </p>
                      ))}
                      {!entries.length && <p>No posted entries available</p>}
                      <hr />
                      <p className="row">
                        Net entries{" "}
                        <b>
                          {money(
                            entries.reduce((s, e) => s + Number(e.delta), 0),
                          )}
                        </b>
                      </p>
                    </div>
                  ))}
                {tab === "Services" && (
                  <div className="pad">
                    <p>
                      Receipt ·{" "}
                      {hasReceipt ? "Delivered" : "Check receipt feed"}
                    </p>
                    <a
                      href={traceLink(fact.traceparent.split("-")[1])}
                      target="_blank"
                    >
                      Open trace <ExternalLink />
                    </a>
                    <p>
                      <code>{fact.traceparent.split("-")[1]}</code>
                    </p>
                    {timeline!.nodes
                      .slice()
                      .sort((a, b) => a.occurredAt.localeCompare(b.occurredAt))
                      .map((n) => (
                        <details key={n.messageId}>
                          <summary>
                            {time(n.occurredAt)} · {n.source} · {n.type}
                          </summary>
                          <pre>{JSON.stringify(n, null, 2)}</pre>
                        </details>
                      ))}
                  </div>
                )}
              </div>
            </section>
          )}
        </div>
      </main>
      {modal && (
        <div
          className="overlay"
          onClick={(e) => {
            if (e.target === e.currentTarget && !busy) open("");
          }}
        >
          <section className="panel modal" role="dialog" aria-modal="true">
            <div className="row">
              <h2>
                {modal === "order"
                  ? "New order"
                  : modal === "chaos"
                    ? "Chaos controls"
                    : "What-if simulation"}
              </h2>
              <button aria-label="Close" onClick={() => open("")}>
                <X />
              </button>
            </div>
            {modal === "order" && (
              <>
                <p className="muted">Choose an item from the demo store.</p>
                {products.map((p) => {
                  const Icon = icon[p.sku as keyof typeof icon] || Box;
                  return (
                    <button
                      key={p.sku}
                      className={"product " + (sku === p.sku ? "selected" : "")}
                      onClick={() => pick(p.sku)}
                    >
                      <Icon />
                      <span>
                        {p.name}
                        <small>{stock[p.sku] ?? "—"} available</small>
                      </span>
                      <b>{money(p.price)}</b>
                    </button>
                  );
                })}
                <label className="row">
                  Quantity
                  <input
                    type="number"
                    min="1"
                    max="100"
                    value={qty}
                    onChange={(e) => quantity(+e.target.value)}
                  />
                </label>
                <button
                  className="primary wide"
                  disabled={
                    busy ||
                    !product ||
                    qty < 1 ||
                    qty > 100 ||
                    !Number.isInteger(qty)
                  }
                  onClick={submit}
                >
                  Place order · {money(qty * (product?.price || 0))}
                  <ArrowRight />
                </button>
              </>
            )}
            {modal === "chaos" && (
              <>
                <p className="error">
                  <AlertCircle /> Real local fault. Affects the next matching
                  message for 30 seconds.
                </p>
                <label>
                  Service
                  <select
                    value={target}
                    onChange={(e) => {
                      aim(e.target.value);
                      arm("DELAY");
                    }}
                  >
                    {["payment", "inventory", "order", "notification"].map(
                      (t) => (
                        <option value={t} key={t}>
                          {title(t)}
                        </option>
                      ),
                    )}
                  </select>
                </label>
                <label>
                  Action
                  <select value={mode} onChange={(e) => arm(e.target.value)}>
                    {target === "payment" && (
                      <option value="AFTER_DEBIT_COMMIT">
                        Exit after debit commit
                      </option>
                    )}
                    {target === "payment" && (
                      <option value="MID_DEBIT">Exit mid-debit before commit</option>
                    )}
                    <option value="DELAY">Delay processing by 6 seconds</option>
                    <option value="KILL">Exit before processing</option>
                  </select>
                </label>
                <button
                  className="primary wide"
                  disabled={busy}
                  onClick={() =>
                    act(async () => {
                      await api("chaos", {
                        target,
                        hook: mode === "DELAY" || mode === "KILL" ? "BEFORE" : mode,
                        delayMs: mode === "DELAY" ? 6000 : 0,
                      });
                      notify("Fault armed · Place an order within 30 seconds");
                      newOrder();
                    })
                  }
                >
                  Arm fault & open checkout
                </button>
              </>
            )}
            {modal === "simulate" && (
              <>
                <p className="muted">
                  Fork at decision {fork?.seq} · Inventory reserved. Simulated
                  changes stay isolated.
                </p>
                <label>
                  Payment outcome
                  <select
                    value={fault}
                    onChange={(e) => {
                      inject(e.target.value);
                      result(undefined);
                    }}
                  >
                    <option value="COMMIT_DROP_REPLY">
                      Debit commits, reply lost
                    </option>
                    <option value="DROP_BEFORE_COMMIT">
                      Timeout before debit
                    </option>
                    <option value="REJECT">Declined</option>
                    <option value="NONE">Success</option>
                  </select>
                </label>
                <label className="row">
                  Starting balance (cents)
                  <input
                    type="number"
                    value={assumed}
                    onChange={(e) => {
                      assume(+e.target.value);
                      result(undefined);
                    }}
                  />
                </label>
                <button
                  className="primary wide"
                  disabled={busy}
                  onClick={() =>
                    act(async () =>
                      result(
                        (
                          await api("debug/" + selected + "/simulations", {
                            forkSeq: fork?.seq,
                            walletBeforeMinor: assumed,
                            fault,
                          })
                        ).simulated,
                      ),
                    )
                  }
                >
                  Run simulation <GitBranch />
                </button>
                {branch && (
                  <div className="comparison">
                    <div className="row">
                      Actual <Badge state={latest!.state} /> Simulated{" "}
                      <Badge state={branch.state} />
                    </div>
                    {branch.steps.map((s) => (
                      <p key={s.command} className="row">
                        <span>
                          {s.command}
                          <small>
                            {s.input} → {title(s.state)}
                          </small>
                        </span>
                        <b>{money(s.walletMinor)}</b>
                      </p>
                    ))}
                    <hr />
                    <p>
                      Simulated charge <b>{money(branch.netChargeMinor)}</b> ·{" "}
                      {Object.entries(branch.free)
                        .map(([k, v]) => k + " " + v + " free")
                        .join(", ")}
                    </p>
                  </div>
                )}
              </>
            )}
          </section>
        </div>
      )}
      {toast && (
        <div className="toast" role="status" onClick={() => notify("")}>
          {toast}
        </div>
      )}
    </>
  );
}
createRoot(document.getElementById("root")!).render(<App />);

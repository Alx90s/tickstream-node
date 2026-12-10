// tickstream — CME futures, options and dealer-gamma data.
//
//   import { Tickstream } from "@tickstream/client";
//
//   const ts = new Tickstream(process.env.TICKSTREAM_API_KEY);
//   console.log(await ts.quote("NQ"));
//   for await (const tick of ts.stream("NQ", "ES")) console.log(tick.symbol, tick.price);
//
// Every REST endpoint is a method and every WebSocket channel is an async iterator. The
// method list is checked against sdk/api-manifest.json, which is generated from the
// gateway's own router — the 0.1.0 release covered six endpoints out of twenty-one and no
// test noticed for two months.
//
// Two conventions to know before you build:
//
//   * Timestamps. REST range arguments (start, end) are unix SECONDS or ISO-8601 and accept
//     a Date here. Tick rows come back stamped in MICROSECONDS (`ts`). The two differ by a
//     factor of a million and mixing them returns nothing rather than erroring — asDate()
//     takes either.
//   * Open interest is daily. OCC publishes it once per day, industry-wide. Intraday gamma
//     moves because spot and implied vol move over a fixed strike ladder, not because OI ticks.

const VERSION = "1.0.0";
const REST_BASE = "https://api.tick-stream.xyz/v1";
const WS_BASE = "wss://stream.tick-stream.xyz/v1";

/** The /v1/options/{request} family, ThetaData-backed. A typo throws here rather than
 *  arriving as an opaque upstream error. */
export const OPTION_REQUESTS = [
  "at_time", "chain", "eod", "greeks", "greeks_history", "ohlc", "oi", "quote",
  "root", "trade", "trade_greeks", "trade_quote",
];

/** WebSocket channels the gateway accepts. */
export const CHANNELS = ["ticks", "book", "l3", "options", "option_trades", "flash"];

export class TickstreamError extends Error {
  /** `code` is stable and worth branching on; `message` is for humans. A 403 carries
   *  `requires`, naming the missing entitlement, so "you did not buy this" is
   *  distinguishable from "your key is wrong" without parsing prose. */
  constructor(status, code, message, requires) {
    super(code ? `${code}: ${message}` : message);
    this.name = "TickstreamError";
    Object.assign(this, { status, code, apiMessage: message, requires });
  }
}

/** A timestamp from this API as a Date, in whichever unit it arrived. Tick rows are
 *  microseconds, REST envelopes seconds, the socket sends both (`ts`, `tsu`). Guessing
 *  wrong is off by 1e6, which presents as an empty result, not as a unit bug. */
export function asDate(ts) {
  let v = Number(ts);
  if (v > 1e14) v /= 1000;        // µs → ms
  else if (v < 1e11) v *= 1000;   // s  → ms
  return new Date(v);
}

const stamp = (v) => (v instanceof Date ? Math.floor(v.getTime() / 1000) : v);

export class Tickstream {
  constructor(apiKey = process.env.TICKSTREAM_API_KEY, opts = {}) {
    if (!apiKey) throw new Error("tickstream: pass an API key or set TICKSTREAM_API_KEY");
    if (!/^sk_(live|test)_/.test(apiKey)) {
      // Not fatal — keys may change shape — but a placeholder left in an env var is the
      // single most common cause of a support thread about "free tier".
      console.warn(`tickstream: warning — key ${apiKey.slice(0, 12)} does not look like an API key`);
    }
    this.apiKey = apiKey;
    this.restBase = (opts.restBase || REST_BASE).replace(/\/$/, "");
    this.wsBase = opts.wsBase || WS_BASE;
    this.timeout = opts.timeout ?? 30_000;
    this.retries = opts.retries ?? 2;
  }

  // ── REST ──
  async _request(method, path, params, body) {
    const q = new URLSearchParams();
    for (const [k, v] of Object.entries(params || {})) if (v !== undefined && v !== null) q.set(k, String(v));
    const url = `${this.restBase}${path}${q.size ? `?${q}` : ""}`;
    const headers = { authorization: `Bearer ${this.apiKey}`, "user-agent": `tickstream-node/${VERSION}` };
    if (body !== undefined) headers["content-type"] = "application/json";

    for (let attempt = 0; ; attempt++) {
      const ac = new AbortController();
      const t = setTimeout(() => ac.abort(), this.timeout);
      try {
        const r = await fetch(url, {
          method, headers, signal: ac.signal,
          body: body === undefined ? undefined : JSON.stringify(body),
        });
        const text = await r.text();
        const json = text ? JSON.parse(text) : null;
        if (!r.ok) {
          // 5xx is worth retrying; a 4xx is an answer and retrying it is rude.
          if (r.status >= 500 && attempt < this.retries) {
            await new Promise((res) => setTimeout(res, 500 * (attempt + 1)));
            continue;
          }
          const e = json?.error || {};
          throw new TickstreamError(r.status, e.code || `http_${r.status}`,
                                    e.message || text.slice(0, 300), e.requires);
        }
        return json;
      } catch (err) {
        if (err instanceof TickstreamError) throw err;
        if (attempt < this.retries) {
          await new Promise((res) => setTimeout(res, 500 * (attempt + 1)));
          continue;
        }
        throw new TickstreamError(0, "network_error", String(err?.message || err));
      } finally {
        clearTimeout(t);
      }
    }
  }

  _get(path, params) { return this._request("GET", path, params); }
  _post(path, body) { return this._request("POST", path, undefined, body); }

  // ── snapshots ──
  /** Last price, with bid/ask where the feed carries them. Index levels (SPX, VIX) arrive
   *  without bid/ask and update on change, roughly every two seconds. */
  quote(symbol) { return this._get("/quote", { symbol }); }

  /** Streamable roots. A symbol absent from this list will not deliver ticks. */
  symbols() { return this._get("/symbols"); }

  /** Recent ticks. WITHOUT `start` this returns ONE HOUR — the default that has cost more
   *  than one integration a day of debugging. The window reaches back seven days; deeper
   *  history is `history.ticks()`. */
  ticks(symbol, { start, end, limit } = {}) {
    return this._get("/ticks", { symbol, start: stamp(start), end: stamp(end), limit });
  }

  /** Dealer gamma: walls, zero-gamma flip, per-strike exposure, DEX/vanna/charm.
   *
   *  `at` (an instant) or `date` (a session, resolved to 15:59 ET) evaluate a PAST surface
   *  with the same computation as live. Historical reads are open-interest weighted —
   *  weight:"vol" is refused there rather than answered with the day's total volume, which
   *  would be lookahead. Check `spotAgeSecs` on historical responses.
   *
   *  Takes the FUTURES or STOCK symbol (NQ, ES, AAPL), not the ETF proxy — QQQ is a 400. */
  gex(underlying, { weight = "oi", dte = "all", at, date } = {}) {
    return this._get("/gex", { underlying, weight, dte, at: stamp(at), date });
  }

  /** Who traded: customer versus market-maker flow, sweeps in their own bucket. Futures or
   *  stock symbol, same as gex(). */
  participants(underlying) { return this._get("/participants", { underlying }); }

  /** CFTC Commitments of Traders, weekly. */
  cot(symbol, { weeks } = {}) { return this._get("/cot", { symbol, weeks }); }

  /** Deep archive. Depth is your plan's window; a request past it is clamped rather than
   *  refused, and the response says so in `history_clamped`. */
  get history() {
    const c = this;
    return {
      ticks: (symbol, { start, end, limit } = {}) =>
        c._get("/history/ticks", { symbol, start: stamp(start), end: stamp(end), limit }),
      book: (symbol, { start, end, limit } = {}) =>
        c._get("/history/book", { symbol, start: stamp(start), end: stamp(end), limit }),
      // Equity and index underlyings moved to the options package and answer 301 here;
      // pass source:"archive" to read the legacy store deliberately.
      options: (underlying, { start, end, limit, source } = {}) =>
        c._get("/history/options", { underlying, start: stamp(start), end: stamp(end), limit, source }),
    };
  }

  /** Live chains plus the twelve historical request types. Takes the ETF/index root
   *  (QQQ, SPY, SPX) — the opposite convention to gex(). */
  get options() {
    const c = this;
    const api = {
      chain: (underlying) => c._get("/options", { underlying }),
      request: (kind, params = {}) => {
        if (!OPTION_REQUESTS.includes(kind)) {
          throw new Error(`unknown option request ${kind}; expected one of ${OPTION_REQUESTS.join(", ")}`);
        }
        return c._get(`/options/${kind}`, params);
      },
    };
    // `chain` is both a request type and the live-snapshot shorthand above, which takes an
    // underlying rather than a params object — so the shorthand wins and the request type
    // stays reachable as request("chain", …). Clobbering it would silently repoint a
    // published method at a different endpoint.
    for (const kind of OPTION_REQUESTS) if (!(kind in api)) api[kind] = (params = {}) => api.request(kind, params);
    return api;
  }

  get algos() {
    const c = this;
    return {
      list: () => c._get("/algos"),
      track: (id) => c._get(`/algos/${id}/track`),
      signal: (id) => c._get(`/algos/${id}/signal`),
      events: (id) => c._get(`/algos/${id}/events`),
    };
  }

  /** Order routing. The read side is safe to poll; the write side moves real money.
   *  `close` and `protect` act on positions the API opened — they deliberately cannot
   *  flatten a position your platform or an algo sleeve opened. */
  get exec() {
    const c = this;
    return {
      orders: () => c._get("/exec/orders"),
      positions: () => c._get("/exec/positions"),
      fills: () => c._get("/exec/fills"),
      order: (body) => c._post("/exec/order", body),
      close: (body) => c._post("/exec/close", body),
      protect: (body) => c._post("/exec/protect", body),
    };
  }

  // ── streaming ──
  /** Live messages as an async iterator.
   *
   *      for await (const tick of ts.stream("NQ", "ES")) { … }
   *
   *  Reconnects with backoff and re-subscribes on the way back, because the alternative is
   *  a loop that looks alive and delivers nothing.
   *
   *  Every frame carries `type`, ticks included — so a naive "skip anything with a type"
   *  filter drops all the data and the stream looks silent. That is handled here: pings and
   *  the welcome frame are swallowed, data is yielded, and error frames are never hidden
   *  (a refused symbol is exactly the failure that reads as a quiet market). Pass
   *  `control: true` to receive welcome and error frames too. */
  async *stream(...args) {
    const opts = (args.length && typeof args[args.length - 1] === "object" && !Array.isArray(args[args.length - 1]))
      ? args.pop() : {};
    const { channel = "ticks", reconnect = true, control = false } = opts;
    if (!CHANNELS.includes(channel)) {
      throw new Error(`unknown channel ${channel}; expected one of ${CHANNELS.join(", ")}`);
    }
    const symbols = args.flat(Infinity).map((s) => String(s).toUpperCase());

    let WebSocketImpl = globalThis.WebSocket;
    if (!WebSocketImpl) {
      try { WebSocketImpl = (await import("ws")).default; }
      catch { throw new Error("tickstream: no global WebSocket (Node <22) — run `npm i ws`"); }
    }

    let delay = 1000;
    for (;;) {
      let url = `${this.wsBase}?key=${encodeURIComponent(this.apiKey)}`;
      if (channel === "ticks" && symbols.length) url += `&symbols=${symbols.join(",")}`;
      const ws = new WebSocketImpl(url);
      const queue = [];
      let resolve = null;
      let closed = null;

      const push = (v) => { queue.push(v); if (resolve) { resolve(); resolve = null; } };
      ws.onmessage = (ev) => {
        let payload;
        try { payload = JSON.parse(typeof ev.data === "string" ? ev.data : ev.data.toString()); }
        catch { return; }
        for (const item of Array.isArray(payload) ? payload : [payload]) push(item);
      };
      ws.onerror = () => { closed = closed || new Error("websocket error"); if (resolve) { resolve(); resolve = null; } };
      ws.onclose = () => { closed = closed || new Error("websocket closed"); if (resolve) { resolve(); resolve = null; } };
      ws.onopen = () => {
        delay = 1000;
        if (channel !== "ticks" && symbols.length) {
          ws.send(JSON.stringify({ op: "subscribe", channel, symbols }));
        }
      };

      try {
        for (;;) {
          if (!queue.length) {
            if (closed) break;
            await new Promise((r) => { resolve = r; });
            continue;
          }
          const item = queue.shift();
          const kind = item?.type;
          if (kind === "ping" || kind === "pong") continue;
          if (kind === "error") {
            const e = item.error || item;
            console.warn(`tickstream: stream error ${e.code || "?"}: ${e.message || ""}`);
            if (control) yield item;
            continue;
          }
          if ((kind === "welcome" || kind === "subscribed") && !control) continue;
          yield item;
        }
      } finally {
        try { ws.close(); } catch { /* already gone */ }
      }

      if (!reconnect) return;
      await new Promise((r) => setTimeout(r, delay));
      delay = Math.min(delay * 2, 30_000);
    }
  }
}

export default Tickstream;
export { VERSION, REST_BASE, WS_BASE };

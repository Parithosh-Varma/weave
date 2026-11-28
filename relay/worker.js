// Weave relay — Cloudflare Workers port of the Go reference relay in
// internal/relay/relay.go (server + ProxyClient) and cmd/weave-relay.
//
// Wire protocol (v1), shared by both relays:
//
//   GET /v1/ws?cluster=<id>&node=<id>&auth=<hash>&want=<peer>&role=<node|proxy>
//
// The relay sends a text JSON hello, then pairs the connection with a waiting
// peer (if want is set) and sends {"t":"paired"}. After that, binary frames
// are forwarded verbatim to the paired peer. All multiplexing, TLS and
// identity verification happen end-to-end between nodes; the relay is a dumb
// pipe. A head may also register role=proxy; the relay then forwards ordinary
// HTTPS requests for /c/<cluster>/... to it (dashboard + remote enrollment).
//
// AUTH MODEL (deliberate, documented): this relay accepts ANY non-empty auth
// value and only REQUIRES the cluster + node query params (400 otherwise).
// Payload secrecy does NOT come from the relay: node traffic is mTLS (cluster
// CA, pinned peer CNs — see internal/peer) layered over the relayed bytes, so
// the relay only ever sees ciphertext. Pairing IDs are unguessable node IDs
// (n_ + 128-bit hex), so a stranger cannot attract a pairing for your node.
// A production hardening would verify auth == SecretHash(join secret), but the
// edge relay never learns the join secret, so it cannot check that anyway.
//
// DIVERGENCES from the Go reference (platform-imposed):
//  1. No WS ping control frames: the Workers runtime does not expose ping.
//     The Go client only needs pings while WAITING to pair (5-min read
//     deadline, extended on pong). Against this relay an idle parked
//     connection drops after ~5 min and re-parks via the client's existing
//     reconnect loop (peer.relayListener / ProxyClient.Run both back off and
//     redial). Post-pairing there are no deadlines, so forwarding is exact.
//  2. Per-cluster state lives in a Durable Object (one DO per cluster id),
//     not a process-local map. Stale same-ID connections are replaced, as in
//     Go (old.close()).
//  3. HTTP proxy bodies are capped at 16 MiB, response wait 120 s — same as
//     Go (io.LimitReader 16<<20, 120 s timeout).
//
// DEPLOY (already authenticated? `wrangler whoami` shows an OAuth login, so):
//   cd relay && wrangler deploy
// If NOT logged in: `wrangler login` (or `wrangler login --sso`), then
// `wrangler deploy`. To point a cluster at it:
//   weave init --relay https://<worker-name>.<account>.workers.dev
// or add "relay_url" to ~/.weave/config.json. Remote joins then flow through
// https://<worker>/c/<cluster-id>/... and peer traffic via /v1/ws.

const WS_PATH = "/v1/ws";
const HTTP_PROXY_PREFIX = "/c/";
const MAX_PROXY_BODY = 16 * 1024 * 1024;
const PROXY_WAIT_MS = 120_000;

function json(obj) {
  return JSON.stringify(obj);
}

function clusterStub(env, cluster) {
  const id = env.RELAY_CLUSTERS.idFromName(cluster);
  return env.RELAY_CLUSTERS.get(id);
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/healthz") {
      return Response.json({ ok: true, relay: "cloudflare" });
    }
    if (url.pathname === WS_PATH) {
      const cluster = url.searchParams.get("cluster") || "";
      const node = url.searchParams.get("node") || "";
      if (!cluster || !node) {
        return new Response("cluster and node are required", { status: 400 });
      }
      if (request.headers.get("Upgrade")?.toLowerCase() !== "websocket") {
        return new Response("expected websocket", { status: 426 });
      }
      // Pass the upgrade through to the per-cluster Durable Object.
      return clusterStub(env, cluster).fetch(request);
    }
    if (url.pathname.startsWith(HTTP_PROXY_PREFIX)) {
      const rest = url.pathname.slice(HTTP_PROXY_PREFIX.length);
      const slash = rest.indexOf("/");
      if (slash < 0) return new Response("not found", { status: 404 });
      const cluster = rest.slice(0, slash);
      if (!cluster) return new Response("not found", { status: 404 });
      return clusterStub(env, cluster).fetch(request);
    }
    return new Response("weave relay (cloudflare). ws: /v1/ws  http-proxy: /c/<cluster>/...", {
      status: 404,
    });
  },
};

export class RelayCluster {
  constructor(state, env) {
    this.state = state;
    this.env = env;
    // id -> { ws, role, want, mate (id|null), paired }
    this.nodes = new Map();
    // node ids parked waiting to be paired, in arrival order
    this.waiting = [];
    // node id of the role=proxy connection, if any
    this.proxyId = null;
    // http request id -> { resolve, timer }
    this.pending = new Map();
    this.nextId = 0;
  }

  async fetch(request) {
    const url = new URL(request.url);
    if (url.pathname === WS_PATH) return this.handleWS(request, url);
    if (url.pathname.startsWith(HTTP_PROXY_PREFIX)) return this.handleHTTPProxy(request, url);
    return new Response("not found", { status: 404 });
  }

  // ---- websocket rendezvous ----

  handleWS(request, url) {
    const cluster = url.searchParams.get("cluster") || "";
    const nodeId = url.searchParams.get("node") || "";
    // auth is accepted as-is (see AUTH MODEL above); cluster+node required.
    const role = url.searchParams.get("role") || "node";
    const want = url.searchParams.get("want") || "";

    const pair = new WebSocketPair();
    const [client, server] = Object.values(pair);
    server.accept();

    const rec = { ws: server, role, want, mate: null, paired: false, cluster, id: nodeId };

    // Register, replacing a stale connection with the same ID (Go: old.close()).
    const old = this.nodes.get(nodeId);
    if (old && old !== rec) {
      try {
        old.ws.close(4000, "replaced");
      } catch {}
      this.detach(old, nodeId);
    }
    this.nodes.set(nodeId, rec);
    if (role === "proxy") this.proxyId = nodeId;

    server.addEventListener("message", (ev) => this.onSocketMessage(nodeId, ev.data));
    server.addEventListener("close", () => this.onSocketClose(nodeId));
    server.addEventListener("error", () => this.onSocketClose(nodeId));

    this.send(rec, json({ t: "hello", nodes: [...this.nodes.keys()] }));

    if (role === "proxy") {
      // proxyLoop: only httpresp frames matter; handled in onSocketMessage.
      return new Response(null, { status: 101, webSocket: client });
    }

    if (want) {
      const mateId = this.takeWaiter(rec, nodeId);
      if (mateId) this.pair(nodeId, mateId);
      else this.waiting.push(nodeId);
    } else {
      this.waiting.push(nodeId);
    }
    return new Response(null, { status: 101, webSocket: client });
  }

  onSocketMessage(nodeId, data) {
    const rec = this.nodes.get(nodeId);
    if (!rec) return;
    if (rec.role === "proxy") {
      // proxyLoop: only {"t":"httpresp"} frames are meaningful.
      if (typeof data !== "string") return;
      let msg;
      try {
        msg = JSON.parse(data);
      } catch {
        return;
      }
      if (!msg || msg.t !== "httpresp" || !msg.id) return;
      const p = this.pending.get(msg.id);
      if (!p) return;
      this.pending.delete(msg.id);
      clearTimeout(p.timer);
      p.resolve(msg);
      return;
    }
    if (rec.paired && rec.mate) {
      // Forward verbatim, preserving text/binary framing (Go: enqueueBin).
      const mate = this.nodes.get(rec.mate);
      if (!mate) {
        this.drop(nodeId);
        return;
      }
      try {
        mate.ws.send(data);
      } catch {
        // Slow/dead peer: drop the link rather than buffer unbounded (Go).
        this.drop(nodeId);
        try {
          mate.ws.close(4001, "slow peer");
        } catch {}
      }
      return;
    }
    // Unpaired control frames: allow a later want upgrade (Go readLoop).
    if (typeof data !== "string") return;
    let msg;
    try {
      msg = JSON.parse(data);
    } catch {
      return;
    }
    if (msg && msg.t === "want" && msg.peer) {
      rec.want = msg.peer;
      const mateId = this.takeWaiter(rec, nodeId);
      if (mateId) {
        // Remove self from waiting (takeWaiter only removes the mate).
        this.waiting = this.waiting.filter((id) => id !== nodeId);
        this.pair(nodeId, mateId);
      }
    }
  }

  onSocketClose(nodeId) {
    const rec = this.nodes.get(nodeId);
    if (!rec) return;
    this.detach(rec, nodeId);
    // Closing one side drops the pair (Go: m.close()).
    if (rec.mate) {
      const mate = this.nodes.get(rec.mate);
      if (mate) {
        mate.mate = null;
        mate.paired = false;
        try {
          mate.ws.close(4002, "peer left");
        } catch {}
      }
    }
  }

  detach(rec, nodeId) {
    if (this.nodes.get(nodeId) === rec) this.nodes.delete(nodeId);
    if (this.proxyId === nodeId) this.proxyId = null;
    this.waiting = this.waiting.filter((id) => id !== nodeId);
  }

  drop(nodeId) {
    const rec = this.nodes.get(nodeId);
    if (!rec) return;
    try {
      rec.ws.close(4001, "slow peer");
    } catch {}
    this.onSocketClose(nodeId);
  }

  takeWaiter(rec, selfId) {
    // Faithful port of Go takeWaiter (internal/relay/relay.go):
    //  1. The exact node we asked for, if it has a parked connection.
    //  2. A waiter specifically waiting for us.
    //  3. Any parked (want=="") waiter.
    // Within each pass, first arrival wins. Stale entries (missing, proxy,
    // already paired) are swept so they can never block a pairing.
    const live = (id) => {
      if (id === selfId) return null;
      const w = this.nodes.get(id);
      if (!w || w.role === "proxy" || w.paired) return null;
      return w;
    };
    const removeWaiter = (id) => {
      this.waiting = this.waiting.filter((x) => x !== id);
      return id;
    };
    // Sweep stale entries first (keeps waiting list clean across passes).
    this.waiting = this.waiting.filter((id) => {
      if (id === selfId) return true;
      const w = this.nodes.get(id);
      if (!w || w.role === "proxy" || w.paired) return false;
      return true;
    });
    // 1. The exact node we asked for.
    if (rec.want) {
      for (const id of this.waiting) {
        const w = live(id);
        if (!w) continue;
        if (id === rec.want) return removeWaiter(id);
      }
    }
    // 2. A waiter specifically waiting for us.
    for (const id of this.waiting) {
      const w = live(id);
      if (!w) continue;
      if (w.want && w.want === selfId) return removeWaiter(id);
    }
    // 3. Any parked (want=="") waiter. Last resort: without this, a node
    // with no inbound connectivity could never be reached.
    for (const id of this.waiting) {
      const w = live(id);
      if (!w) continue;
      if (!w.want) return removeWaiter(id);
    }
    return null;
  }

  pair(aId, bId) {
    const a = this.nodes.get(aId);
    const b = this.nodes.get(bId);
    if (!a || !b) return;
    a.paired = true;
    b.paired = true;
    a.mate = bId;
    b.mate = aId;
    // The side that arrived with want set is the initiator (TLS client),
    // matching Go: pair(nc, mate) sends Initiator:true to nc.
    const aInitiated = !!a.want;
    this.send(a, json({ t: "paired", peer: bId, initiator: aInitiated }));
    this.send(b, json({ t: "paired", peer: aId, initiator: !aInitiated }));
  }

  send(rec, data) {
    try {
      rec.ws.send(data);
    } catch {}
  }

  // ---- HTTP proxy to the role=proxy connection (Go: handleHTTPProxy) ----

  async handleHTTPProxy(request, url) {
    const rest = url.pathname.slice(HTTP_PROXY_PREFIX.length);
    const slash = rest.indexOf("/");
    const path = "/" + rest.slice(slash + 1) + (url.search || "");
    const proxy = this.proxyId ? this.nodes.get(this.proxyId) : null;
    if (!proxy || proxy.role !== "proxy") {
      return new Response("cluster head is not connected to this relay", { status: 502 });
    }
    let bodyBytes = new Uint8Array();
    if (request.method !== "GET" && request.method !== "HEAD") {
      const buf = await request.arrayBuffer().catch(() => null);
      if (buf && buf.byteLength > MAX_PROXY_BODY) {
        return new Response("body too large", { status: 413 });
      }
      if (buf) bodyBytes = new Uint8Array(buf);
    }
    const header = {};
    for (const [k, v] of request.headers) header[k] = v;
    const id = `r${++this.nextId}`;
    const msg = {
      t: "http",
      id,
      method: request.method,
      path,
      header,
      body: b64encode(bodyBytes),
    };
    let waiter;
    const respP = new Promise((resolve) => {
      waiter = { resolve, timer: 0 };
    });
    waiter.timer = setTimeout(() => {
      if (this.pending.has(id)) {
        this.pending.delete(id);
        waiter.resolve({ t: "httpresp", id, status: 504, header: {}, body: "" });
      }
    }, PROXY_WAIT_MS);
    this.pending.set(id, waiter);
    try {
      proxy.ws.send(json(msg));
    } catch {
      clearTimeout(waiter.timer);
      this.pending.delete(id);
      return new Response("cluster head did not answer through the relay", { status: 504 });
    }
    const resp = await respP;
    if (resp.status === 504) {
      return new Response("cluster head did not answer through the relay", { status: 504 });
    }
    const outHeaders = new Headers();
    for (const [k, v] of Object.entries(resp.header || {})) outHeaders.set(k, v);
    outHeaders.set("X-Weave-Path", "relay");
    const body = b64decode(resp.body || "");
    return new Response(body, { status: resp.status || 200, headers: outHeaders });
  }
}

function b64encode(u8) {
  let s = "";
  const CH = 0x8000;
  for (let i = 0; i < u8.length; i += CH) {
    s += String.fromCharCode.apply(null, u8.subarray(i, i + CH));
  }
  return btoa(s);
}

function b64decode(b64) {
  if (!b64) return new Uint8Array().buffer;
  const s = atob(b64);
  const u8 = new Uint8Array(s.length);
  for (let i = 0; i < s.length; i++) u8[i] = s.charCodeAt(i);
  return u8.buffer;
}

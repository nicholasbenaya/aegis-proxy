import http from "node:http";

const PORT = Number(process.env.PORT || 8081);
const UPSTREAMS = [
  { origin: "http://upstream-a:9001", hostname: "upstream-a", port: 9001 },
  { origin: "http://upstream-b:9002", hostname: "upstream-b", port: 9002 },
];

const HOP_BY_HOP = [
  "connection",
  "keep-alive",
  "proxy-authenticate",
  "proxy-authorization",
  "te",
  "trailers",
  "transfer-encoding",
  "upgrade",
];

const RATE_RPS = 100000;
const RATE_BURST = 100000;
const TOKENS_PER_MIN = 100000000;
const TOKENS_PER_SEC = TOKENS_PER_MIN / 60;
const buckets = new Map();
const agent = new http.Agent({ keepAlive: true, maxSockets: 256 });
let nextIdx = 0;

function checkLimit(key, tokenCost) {
  const now = performance.now() / 1000;
  let b = buckets.get(key);
  if (!b) {
    b = { req: RATE_BURST, tok: TOKENS_PER_MIN, last: now };
    buckets.set(key, b);
  }
  const elapsed = Math.max(0, now - b.last);
  if (elapsed > 0) {
    b.req = Math.min(RATE_BURST, b.req + elapsed * RATE_RPS);
    b.tok = Math.min(TOKENS_PER_MIN, b.tok + elapsed * TOKENS_PER_SEC);
    b.last = now;
  }
  if (b.req < 1 || b.tok < tokenCost) {
    return { allowed: false, remReq: Math.floor(b.req), remTok: Math.floor(b.tok) };
  }
  b.req -= 1;
  b.tok -= tokenCost;
  return { allowed: true, remReq: Math.floor(b.req), remTok: Math.floor(b.tok) };
}

function stripHopByHop(headers) {
  const conn = headers.connection;
  if (conn) {
    for (const token of String(conn).split(",")) {
      const name = token.trim().toLowerCase();
      if (name) delete headers[name];
    }
  }
  for (const h of HOP_BY_HOP) {
    delete headers[h];
  }
}

const server = http.createServer((req, res) => {
  const started = performance.now();
  const path = req.url || "/";
  if (req.method === "GET" && path === "/health") {
    const body = JSON.stringify({ ok: true, service: "node-proxy" });
    res.writeHead(200, {
      "content-type": "application/json",
      "content-length": Buffer.byteLength(body),
    });
    res.end(body);
    return;
  }

  const key = String(req.headers["x-api-key"] || req.socket.remoteAddress || "anon").trim();
  const rawTok = Number.parseInt(String(req.headers["x-aegis-tokens"] || "1"), 10);
  const tokCost = Number.isFinite(rawTok) && rawTok > 0 ? rawTok : 1;
  const decision = checkLimit(key, tokCost);
  if (!decision.allowed) {
    const body = JSON.stringify({ error: "rate limit exceeded" });
    res.writeHead(429, {
      "content-type": "application/json",
      "content-length": Buffer.byteLength(body),
      "x-ratelimit-remaining-requests": String(decision.remReq),
      "x-ratelimit-remaining-tokens": String(decision.remTok),
    });
    res.end(body);
    return;
  }

  const target = UPSTREAMS[nextIdx % UPSTREAMS.length];
  nextIdx += 1;

  const fwdHeaders = { ...req.headers };
  stripHopByHop(fwdHeaders);
  delete fwdHeaders.host;
  const remoteIp = req.socket.remoteAddress || "";
  fwdHeaders["x-forwarded-for"] = fwdHeaders["x-forwarded-for"]
    ? `${fwdHeaders["x-forwarded-for"]}, ${remoteIp}`
    : remoteIp;

  const upstreamReq = http.request(
    {
      hostname: target.hostname,
      port: target.port,
      path,
      method: req.method,
      headers: fwdHeaders,
      agent,
    },
    (upstreamRes) => {
      const respHeaders = { ...upstreamRes.headers };
      stripHopByHop(respHeaders);
      const latencyMs = (performance.now() - started).toFixed(2);
      respHeaders["x-node-upstream"] = target.origin;
      respHeaders["x-node-latency-ms"] = latencyMs;
      respHeaders["x-ratelimit-remaining-requests"] = String(decision.remReq);
      respHeaders["x-ratelimit-remaining-tokens"] = String(decision.remTok);
      res.writeHead(upstreamRes.statusCode || 502, respHeaders);
      upstreamRes.pipe(res);
    }
  );

  upstreamReq.on("error", () => {
    const body = JSON.stringify({ error: "bad gateway", upstream: target.origin });
    res.writeHead(502, {
      "content-type": "application/json",
      "content-length": Buffer.byteLength(body),
    });
    res.end(body);
  });

  req.pipe(upstreamReq);
});

server.listen(PORT, "0.0.0.0", () => {
  console.log(`[node-proxy] listening on :${PORT}`);
});

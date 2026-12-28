import http from "node:http";

const serverId = process.env.SERVER_ID || "upstream-unknown";
const port = Number(process.env.PORT || 9001);

function sendJson(res, status, data) {
  const body = JSON.stringify(data);
  res.writeHead(status, {
    "content-type": "application/json",
    "content-length": Buffer.byteLength(body),
  });
  res.end(body);
}

const server = http.createServer(async (req, res) => {
  const url = new URL(req.url || "/", `http://localhost:${port}`);

  if (req.method === "GET" && url.pathname === "/health") {
    return sendJson(res, 200, { ok: true, server: serverId });
  }

  if (req.method === "GET" && url.pathname === "/api/v1/fail") {
    return sendJson(res, 500, {
      error: "simulated upstream failure",
      server: serverId,
      timestamp: new Date().toISOString(),
    });
  }

  if (req.method === "GET" && url.pathname === "/api/v1/stream") {
    const rawChunks = Number(url.searchParams.get("chunks") ?? 6);
    const chunks = Number.isFinite(rawChunks)
      ? Math.max(1, Math.min(20, Math.floor(rawChunks)))
      : 6;
    const rawInterval = Number(url.searchParams.get("interval") ?? 220);
    const intervalMs = Number.isFinite(rawInterval)
      ? Math.max(20, Math.min(1000, Math.floor(rawInterval)))
      : 220;

    res.writeHead(200, {
      "content-type": "text/event-stream",
      "cache-control": "no-cache",
      connection: "keep-alive",
    });

    let closed = false;
    let timer = null;
    req.on("close", () => {
      closed = true;
      if (timer) {
        clearTimeout(timer);
        timer = null;
      }
    });

    for (let i = 1; i <= chunks; i++) {
      if (closed) return;
      const payload = JSON.stringify({
        seq: i,
        token: `chunk-${i}`,
        server: serverId,
        ts: new Date().toISOString(),
      });
      res.write(`id: ${i}\nevent: token\ndata: ${payload}\n\n`);
      if (i < chunks) {
        await new Promise((resolve) => {
          timer = setTimeout(() => {
            timer = null;
            resolve();
          }, intervalMs);
        });
      }
    }

    if (!closed) {
      const donePayload = JSON.stringify({ done: true, server: serverId });
      res.write(`event: done\ndata: ${donePayload}\n\n`);
      res.end();
    }
    return;
  }

  if (req.method === "GET" && url.pathname === "/api/v1/slow") {
    const rawMs = Number(url.searchParams.get("ms") ?? 300);
    const delayMs = Number.isFinite(rawMs)
      ? Math.max(0, Math.min(5000, rawMs))
      : 300;
    await new Promise((resolve) => setTimeout(resolve, delayMs));
    return sendJson(res, 200, {
      server: serverId,
      delayed_ms: delayMs,
      timestamp: new Date().toISOString(),
    });
  }

  const chunks = [];
  for await (const chunk of req) {
    chunks.push(chunk);
  }
  const body = Buffer.concat(chunks).toString("utf8");

  return sendJson(res, 200, {
    server: serverId,
    method: req.method,
    path: url.pathname,
    query: url.search.replace(/^\?/, ""),
    body,
    timestamp: new Date().toISOString(),
  });
});

server.listen(port, "0.0.0.0", () => {
  console.log(`[${serverId}] listening on :${port}`);
});

require("dotenv").config();

const express = require("express");
const cors = require("cors");
const crypto = require("crypto");

const app = express();
app.set("trust proxy", 1);

const CORS_ALLOWED_ORIGINS = new Set(["https://login-tv.vercel.app"]);

app.use(
  cors({
    origin(origin, callback) {
      if (!origin) return callback(null, true);
      if (CORS_ALLOWED_ORIGINS.has(origin)) return callback(null, origin);
      return callback(null, false);
    },
    credentials: true,
  })
);

/** @type {Map<string, { ip: string, tv_id: string | null, count: number, created_at: string, updated_at: string }>} */
const pingStore = new Map();

const tvCodes = new Set();

const CODE_ALPHABET = "ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";

function generateCandidateCode() {
  const bytes = crypto.randomBytes(5);
  let out = "";
  for (let i = 0; i < 5; i += 1) {
    out += CODE_ALPHABET[bytes[i] % CODE_ALPHABET.length];
  }
  return out;
}

function getClientIp(req) {
  const forwarded = req.headers["x-forwarded-for"];
  if (forwarded) {
    return forwarded.split(",")[0].trim();
  }
  return req.ip || req.socket?.remoteAddress || "";
}

app.use((req, _res, next) => {
  req.clientIp = getClientIp(req);
  next();
});

app.get("/code", (_req, res) => {
  let code = null;
  for (let attempt = 0; attempt < 20; attempt += 1) {
    const candidate = generateCandidateCode();
    if (!tvCodes.has(candidate)) {
      tvCodes.add(candidate);
      code = candidate;
      break;
    }
  }

  if (!code) {
    const errorBody = JSON.stringify({
      error: "Não foi possível gerar um código único agora.",
    });
    res.set({
      "Content-Type": "application/json; charset=utf-8",
      "Content-Length": Buffer.byteLength(errorBody),
      Connection: "close",
    });
    return res.status(503).end(errorBody);
  }

  const body = JSON.stringify({ code });
  res.set({
    "Content-Type": "application/json; charset=utf-8",
    "Content-Length": Buffer.byteLength(body),
    Connection: "close",
  });
  res.status(200).end(body);
});

app.get("/code-watch", (_req, res) => {
  const codes = Array.from(tvCodes).sort();
  res.json({ total: codes.length, codes });
});

app.get("/ping", (req, res) => {
  const tvId =
    typeof req.query.tv_identity === "string"
      ? req.query.tv_identity.trim()
      : "";
  const ip = req.clientIp;
  const key = tvId ? `tv:${tvId}` : `ip:${ip}`;

  const now = new Date().toISOString();
  const existing = pingStore.get(key);

  if (existing) {
    existing.count += 1;
    existing.ip = ip;
    existing.tv_id = tvId || null;
    existing.updated_at = now;
  } else {
    pingStore.set(key, {
      ip,
      tv_id: tvId || null,
      count: 1,
      created_at: now,
      updated_at: now,
    });
  }

  res.sendStatus(200);
});

app.get("/ping-count", (_req, res) => {
  const nowMs = Date.now();
  const cutoffMs = nowMs - 60_000;

  const tvs = Array.from(pingStore.values())
    .filter((p) => p.tv_id)
    .filter((p) => new Date(p.updated_at).getTime() >= cutoffMs)
    .sort((a, b) => new Date(b.updated_at) - new Date(a.updated_at))
    .map((p) => ({
      tv_id: p.tv_id,
      ip: p.ip,
      count: p.count,
      updated_at: p.updated_at,
    }));

  res.json({
    total_unique_tvs_last_60s: tvs.length,
    tvs,
  });
});

const PORT = Number(process.env.PORT) || 3008;
const host = "0.0.0.0";

const server = app.listen(PORT, host, () => {
  console.log(`API rodando na porta ${PORT} (acessível na rede em :${PORT})`);
  console.log("Rotas: /code, /code-watch, /ping, /ping-count (somente memória, sem banco).");
});

server.on("error", (err) => {
  if (err && err.code === "EADDRINUSE") {
    console.error(
      `A porta ${PORT} já está em uso. Tente outra: $env:PORT=3008 (PowerShell).`
    );
    process.exit(1);
  }
  throw err;
});

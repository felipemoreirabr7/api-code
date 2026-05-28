require("dotenv").config();

const express = require("express");
const cors = require("cors");
const { Pool } = require("pg");
const QRCode = require("qrcode");
const crypto = require("crypto");

const DB_HOST = typeof process.env.DB_HOST === "string" ? process.env.DB_HOST.trim() : "";
if (!DB_HOST) {
  console.error(
    "[api-ping] DB_HOST não está definido. Defina no .env ou no PM2 o hostname do Postgres (ex.: endpoint da instância no RDS)."
  );
  process.exit(1);
}

const pool = new Pool({
  host: DB_HOST,
  port: Number(process.env.DB_PORT) || 5432,
  database: process.env.DB_NAME || "fila_sqs",
  user: process.env.DB_USER || "postgres",
  password: process.env.DB_PASSWORD || "",
  ssl: {
    rejectUnauthorized: false,
  },
});

const CREATE_TABLE = `
  CREATE TABLE IF NOT EXISTS hits (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tv_id TEXT,
    ip TEXT NOT NULL,
    count INTEGER NOT NULL DEFAULT 1,
    created_at TIMESTAMPTZ DEFAULT NOW(),
    updated_at TIMESTAMPTZ DEFAULT NOW()
  );
`;

async function ensureTable() {
  await pool.query(CREATE_TABLE);
  await pool.query("ALTER TABLE hits ADD COLUMN IF NOT EXISTS tv_id TEXT");
  await pool.query("ALTER TABLE hits ADD COLUMN IF NOT EXISTS created_at TIMESTAMPTZ DEFAULT NOW()");
  await pool.query("ALTER TABLE hits ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ DEFAULT NOW()");
  await pool.query(
    "CREATE UNIQUE INDEX IF NOT EXISTS hits_tv_id_unique_idx ON hits(tv_id)"
  );
}

/** Igual ao api-dados — métricas agora gravadas direto pelo ping (sem JSON no S3). */
const CREATE_METRICS_SNAPSHOTS_TABLE = `
  CREATE TABLE IF NOT EXISTS tv_metrics_snapshots (
    id BIGSERIAL PRIMARY KEY,
    s3_key TEXT NOT NULL UNIQUE,
    captured_at_utc TIMESTAMPTZ NOT NULL,
    time_br TEXT NOT NULL,
    total_unique_tvs_last_60s INTEGER NOT NULL,
    ingested_at TIMESTAMPTZ DEFAULT NOW()
  );
`;

async function ensureMetricsSnapshotsTable() {
  await pool.query(CREATE_METRICS_SNAPSHOTS_TABLE);
  await pool.query(
    `CREATE INDEX IF NOT EXISTS idx_tv_metrics_captured_utc
     ON tv_metrics_snapshots (captured_at_utc DESC)`
  );
}

const CREATE_TV_PINGS_TABLE = `
  CREATE TABLE IF NOT EXISTS tv_pings (
    id      BIGSERIAL PRIMARY KEY,
    tv_id   TEXT NOT NULL,
    ping_at TIMESTAMPTZ NOT NULL,
    ip      TEXT
  );
`;

async function ensureTvPingsTable() {
  await pool.query(CREATE_TV_PINGS_TABLE);
  await pool.query(
    `CREATE INDEX IF NOT EXISTS idx_tv_pings_tv_id
     ON tv_pings (tv_id, ping_at DESC)`
  );
  await pool.query(
    `CREATE INDEX IF NOT EXISTS idx_tv_pings_ping_at
     ON tv_pings (ping_at DESC)`
  );
}

/** @type {Array<{ tv_id: string, ping_at: string, ip: string }>} */
const pendingPingRecords = [];
let pingRecordsFlushInProgress = false;

const PING_RECORD_FLUSH_MS = Number(process.env.PING_RECORD_FLUSH_MS) || 10_000;

function queuePingRecord(tvId, ip, pingAtIso) {
  pendingPingRecords.push({ tv_id: tvId, ip, ping_at: pingAtIso });
}

async function flushPendingPingRecords() {
  if (pendingPingRecords.length === 0 || pingRecordsFlushInProgress) return 0;
  pingRecordsFlushInProgress = true;
  const batch = pendingPingRecords.splice(0, pendingPingRecords.length);
  try {
    await pool.query(
      `INSERT INTO tv_pings (tv_id, ping_at, ip)
       SELECT * FROM UNNEST($1::text[], $2::timestamptz[], $3::text[])`,
      [
        batch.map((r) => r.tv_id),
        batch.map((r) => r.ping_at),
        batch.map((r) => r.ip),
      ]
    );
    return batch.length;
  } finally {
    pingRecordsFlushInProgress = false;
  }
}

const CREATE_TV_CODES_TABLE = `
  CREATE TABLE IF NOT EXISTS tv_codes (
    code       TEXT PRIMARY KEY,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
  );
`;

async function ensureTvCodesTable() {
  await pool.query(CREATE_TV_CODES_TABLE);
}

async function loadTvCodesFromDb() {
  const r = await pool.query("SELECT code FROM tv_codes");
  for (const row of r.rows) {
    tvCodes.add(row.code);
  }
  return r.rows.length;
}

let tvCodesFlushInProgress = false;

async function flushPendingTvCodes() {
  if (pendingTvCodes.size === 0 || tvCodesFlushInProgress) return 0;
  tvCodesFlushInProgress = true;
  const batch = Array.from(pendingTvCodes);
  try {
    await pool.query(
      `INSERT INTO tv_codes (code)
       SELECT unnest($1::text[])
       ON CONFLICT (code) DO NOTHING`,
      [batch]
    );
    for (const code of batch) {
      pendingTvCodes.delete(code);
    }
    return batch.length;
  } finally {
    tvCodesFlushInProgress = false;
  }
}

function registerTvCode(code) {
  tvCodes.add(code);
  pendingTvCodes.add(code);
}

const BR_TIME_ZONE = "America/Sao_Paulo";

/** HH:mm no fuso IANA informado (24h). */
function formatTimeInZone(isoString, timeZone) {
  const d = new Date(isoString);
  if (Number.isNaN(d.getTime())) return "00:00";
  const parts = new Intl.DateTimeFormat("en-GB", {
    timeZone,
    hour: "2-digit",
    minute: "2-digit",
    hour12: false,
  }).formatToParts(d);
  const h = parts.find((p) => p.type === "hour")?.value ?? "00";
  const m = parts.find((p) => p.type === "minute")?.value ?? "00";
  return `${h}:${m}`;
}

function formatTimeBr(isoString) {
  return formatTimeInZone(isoString, BR_TIME_ZONE);
}

/** Evita caracteres estranhos no nome do fuso passado ao Postgres. */
function isSafeTimeZoneId(tz) {
  return typeof tz === "string" && tz.length > 0 && tz.length < 120 && /^[A-Za-z0-9_/+\-]+$/.test(tz);
}

function isValidIanaTimeZone(tz) {
  try {
    Intl.DateTimeFormat("en-US", { timeZone: tz }).format(new Date());
    return true;
  } catch {
    return false;
  }
}

const DATE_RE = /^\d{4}-\d{2}-\d{2}$/;

function pad2Local(n) {
  return String(n).padStart(2, "0");
}

function normalizeTimeToHms(s) {
  const t = String(s).trim();
  const parts = t.split(":").map((x) => String(x).trim());
  if (parts.length < 2 || parts.length > 3) return null;
  const h = Number(parts[0]);
  const m = Number(parts[1]);
  const sec = parts[2] !== undefined ? Number(parts[2]) : 0;
  if (![h, m, sec].every((n) => Number.isFinite(n))) return null;
  if (h < 0 || h > 23 || m < 0 || m > 59 || sec < 0 || sec > 59) return null;
  return `${pad2Local(h)}:${pad2Local(m)}:${pad2Local(sec)}`;
}

function isTimeSlotUnspecified(value) {
  return (
    value === undefined ||
    value === null ||
    (typeof value === "string" && value.trim() === "")
  );
}

/** @param {unknown} w */
function parseWindow(w, label) {
  if (!w || typeof w !== "object") {
    return {
      error: `${label} deve ser um objeto { date, timeStart?, timeEnd? } (omitir horários = dia inteiro).`,
    };
  }
  const date = w.date;
  const timeStart = w.timeStart;
  const timeEnd = w.timeEnd;
  if (typeof date !== "string" || !DATE_RE.test(date)) {
    return { error: `${label}.date deve ser YYYY-MM-DD.` };
  }

  const startUnspecified = isTimeSlotUnspecified(timeStart);
  const endUnspecified = isTimeSlotUnspecified(timeEnd);

  if (startUnspecified !== endUnspecified) {
    return {
      error: `${label}: informe timeStart e timeEnd juntos ou omita os dois para usar as 24h do dia.`,
    };
  }

  if (startUnspecified && endUnspecified) {
    return {
      wholeDay: true,
      date,
      rawTimeStart: null,
      rawTimeEnd: null,
    };
  }

  const ts = normalizeTimeToHms(timeStart);
  const te = normalizeTimeToHms(timeEnd);
  if (!ts || !te) {
    return { error: `${label}.timeStart e timeEnd devem ser HH:mm ou HH:mm:ss (24h).` };
  }

  return {
    wholeDay: false,
    date,
    timeStartHms: ts,
    timeEndHms: te,
    rawTimeStart: typeof timeStart === "string" ? timeStart.trim() : String(timeStart),
    rawTimeEnd: typeof timeEnd === "string" ? timeEnd.trim() : String(timeEnd),
  };
}

function hmsToSeconds(hms) {
  const parts = String(hms).split(":");
  const h = Number(parts[0]);
  const m = Number(parts[1]);
  const s = Number(parts[2] ?? 0);
  return h * 3600 + m * 60 + s;
}

async function fetchPointsInLocalWindow(timezone, window) {
  let r;
  if (window.wholeDay) {
    r = await pool.query(
      `SELECT s3_key, captured_at_utc, time_br, total_unique_tvs_last_60s
       FROM tv_metrics_snapshots
       WHERE (captured_at_utc AT TIME ZONE $1)::date = $2::date
       ORDER BY captured_at_utc ASC`,
      [timezone, window.date]
    );
  } else {
    r = await pool.query(
      `SELECT s3_key, captured_at_utc, time_br, total_unique_tvs_last_60s
       FROM tv_metrics_snapshots
       WHERE (captured_at_utc AT TIME ZONE $1)::date = $2::date
         AND (captured_at_utc AT TIME ZONE $1)::time >= $3::time
         AND (captured_at_utc AT TIME ZONE $1)::time <= $4::time
       ORDER BY captured_at_utc ASC`,
      [timezone, window.date, window.timeStartHms, window.timeEndHms]
    );
  }
  return r.rows.map((row) => ({
    time_local: formatTimeInZone(row.captured_at_utc, timezone),
    time_br: row.time_br,
    total_unique_tvs_last_60s: Number(row.total_unique_tvs_last_60s),
    captured_at_utc: row.captured_at_utc,
  }));
}

/** Mesmo path UTC que os snapshots antigos no S3 — chave estável no Postgres. */
function buildMetricsSnapshotKey(capturedAtIso) {
  const d = new Date(capturedAtIso);
  const yyyy = String(d.getUTCFullYear());
  const mm = String(d.getUTCMonth() + 1).padStart(2, "0");
  const dd = String(d.getUTCDate()).padStart(2, "0");
  const hh = String(d.getUTCHours()).padStart(2, "0");
  const mi = String(d.getUTCMinutes()).padStart(2, "0");
  const ss = String(d.getUTCSeconds()).padStart(2, "0");
  return `metrics/${yyyy}/${mm}/${dd}/${hh}/${mi}/${ss}.json`;
}

async function upsertMetricsSnapshot(snapshot) {
  const capturedAt = snapshot.captured_at;
  await pool.query(
    `INSERT INTO tv_metrics_snapshots
       (s3_key, captured_at_utc, time_br, total_unique_tvs_last_60s)
     VALUES ($1, $2, $3, $4)
     ON CONFLICT (s3_key) DO UPDATE SET
       captured_at_utc = EXCLUDED.captured_at_utc,
       time_br = EXCLUDED.time_br,
       total_unique_tvs_last_60s = EXCLUDED.total_unique_tvs_last_60s,
       ingested_at = NOW()`,
    [
      buildMetricsSnapshotKey(capturedAt),
      new Date(capturedAt).toISOString(),
      formatTimeBr(capturedAt),
      snapshot.total_unique_tvs_last_60s,
    ]
  );
}

const app = express();
app.set("trust proxy", 1);

// Front: https://login-tv.vercel.app/ (RecordTV Login)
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
const jsonParser = express.json({ limit: "2mb" });
const testSaveRawParser = express.raw({
  type: () => true,
  limit: "512kb",
});

/**
 * TVs às vezes mandam JSON sem Content-Type application/json; express.json ignora e req.body vira {}.
 * Para POST /test-save lemos o corpo cru e fazemos JSON.parse.
 */
app.use((req, res, next) => {
  if (req.method !== "POST" || req.path !== "/test-save") {
    return jsonParser(req, res, next);
  }
  testSaveRawParser(req, res, (err) => {
    if (err) return next(err);
    try {
      const buf = req.body;
      const text = Buffer.isBuffer(buf) ? buf.toString("utf8").trim() : "";
      req.body = text ? JSON.parse(text) : {};
    } catch {
      req.body = null;
    }
    next();
  });
});

// Armazena logs de erro em memória enquanto o processo estiver rodando
const errorLogs = [];

// Ping em memória (teste): chave única por tv_id (se vier) ou por ip
/** @type {Map<string, { ip: string, tv_id: string | null, count: number, created_at: string, updated_at: string }>} */
const pingStore = new Map();

// Códigos únicos em memória (formato: H53J4) — sincronizados em tv_codes (Postgres)
const tvCodes = new Set();
/** Códigos gerados desde o último sync com o banco. */
const pendingTvCodes = new Set();

const TV_CODES_FIRST_SYNC_MS =
  Number(process.env.TV_CODES_FIRST_SYNC_MS) || 120_000;
const TV_CODES_SYNC_MS = Number(process.env.TV_CODES_SYNC_MS) || 30_000;

// Logins em memória: chave = codigo, valor = { nome, email, created_at }
/** @type {Map<string, { nome: string, email: string, created_at: string }>} */
const loginStore = new Map();

/** Entradas de POST /test-save (somente RAM; reinício do processo apaga). */
/** @type {Array<{ received_at: string, ip: string } & Record<string, unknown>>} */
const testSaveStore = [];

const CODE_ALPHABET = "ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";
function generateCandidateCode() {
  const bytes = crypto.randomBytes(5);
  let out = "";
  for (let i = 0; i < 5; i += 1) {
    out += CODE_ALPHABET[bytes[i] % CODE_ALPHABET.length];
  }
  return out;
}

function buildPingSnapshot() {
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

  return {
    captured_at: new Date(nowMs).toISOString(),
    // mesmo payload do /ping-count (com o captured_at para auditoria)
    total_unique_tvs_last_60s: tvs.length,
    tvs,
  };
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

app.get("/", (req, res) => {
  res.json({
    ok: true,
    ip: req.clientIp,
    routes: {
      connected: { method: "GET", path: "/connected" },
      ping: { method: "GET", path: "/ping?tv_identity=" },
      pingCount: { method: "GET", path: "/ping-count" },
      qrcode: { method: "GET", path: "/qrcode?tvId=" },
      code: { method: "GET", path: "/code" },
      codeWatch: { method: "GET", path: "/code-watch" },
      login: { method: "POST", path: "/login" },
      loginConfirmation: { method: "GET", path: "/login-confirmation?codigo=" },
      logs: { method: "GET", path: "/logs?log=" },
      showLogs: { method: "GET", path: "/show-logs" },
      getdata: { method: "GET", path: "/getdata" },
      getdataRange: {
        method: "POST",
        path: "/getdata-range",
        body: {
          timezone: "IANA",
          primary:
            "opcional: { date (YYYY-MM-DD), timeStart?, timeEnd? } — omitir horários = 24h do dia; pode omitir o bloco (só compare).",
          compare:
            "opcional: mesmo formato; null ou omitir se só primary; horários omitidos = dia inteiro.",
        },
      },
      testSave: {
        method: "POST",
        path: "/test-save",
        body: {
          example:
            '{"saved":true,"location":"persistent.service.tv_identity_test","code":"abc-123-uuid"}',
        },
      },
      viewTestSave: { method: "GET", path: "/view-test-save" },
    },
  });
});

// POST /test-save — grava payload JSON na memória (teste).
app.post("/test-save", (req, res) => {
  const body = req.body;

  if (body === null) {
    return res.status(400).json({
      error: "Body deve ser JSON válido (UTF-8).",
    });
  }

  if (
    body === undefined ||
    typeof body !== "object" ||
    Array.isArray(body)
  ) {
    return res.status(400).json({
      error:
        'Envie um objeto JSON no body (ex.: {"saved":true,"location":"...", "code":"..."}).',
    });
  }

  const codeRaw = body.code;
  const code =
    typeof codeRaw === "string" ? codeRaw.trim() : String(codeRaw ?? "").trim();

  if (!code) {
    return res.status(400).json({
      error:
        'O campo "code" é obrigatório (string não vazia). O campo "saved" pode ser true ou false.',
    });
  }

  const receivedAt = new Date().toISOString();
  const entry = Object.assign({}, body, {
    code,
    received_at: receivedAt,
    ip: req.clientIp,
  });

  testSaveStore.push(entry);
  return res.status(201).json({ ok: true, total: testSaveStore.length });
});

// GET /view-test-save — lista entradas; ?saved=true|false filtra por saved (omit = todas)
app.get("/view-test-save", (req, res) => {
  const q = req.query.saved;
  let items = testSaveStore;

  if (q === "true" || q === "1") {
    items = testSaveStore.filter((x) => x.saved === true);
  } else if (q === "false" || q === "0") {
    items = testSaveStore.filter((x) => x.saved === false);
  }

  const counts = {
    all: testSaveStore.length,
    saved_true: testSaveStore.filter((x) => x.saved === true).length,
    saved_false: testSaveStore.filter((x) => x.saved === false).length,
    saved_omitted: testSaveStore.filter(
      (x) => x.saved !== true && x.saved !== false
    ).length,
  };

  res.json({
    total: items.length,
    counts,
    items,
  });
});

/** Últimas 24 horas (janela rolante em UTC no banco; equivalente a 24h reais) */
app.get("/getdata", async (_req, res) => {
  try {
    const r = await pool.query(
      `SELECT s3_key, captured_at_utc, time_br, total_unique_tvs_last_60s
       FROM tv_metrics_snapshots
       WHERE captured_at_utc >= NOW() - INTERVAL '24 hours'
       ORDER BY captured_at_utc ASC`
    );

    const points = r.rows.map((row) => ({
      time_br: row.time_br,
      total_unique_tvs_last_60s: Number(row.total_unique_tvs_last_60s),
      captured_at_utc: row.captured_at_utc,
    }));

    res.json({
      timezone: BR_TIME_ZONE,
      window_hours: 24,
      points,
    });
  } catch (err) {
    console.error(err);
    res.status(500).json({ error: "Erro ao ler do banco" });
  }
});

/**
 * POST /getdata-range
 * body: { timezone, primary?: { date, timeStart?, timeEnd? }, compare?: null | { ... } }
 * - Pelo menos um de primary ou compare deve vir preenchido.
 * - Se timeStart e timeEnd forem omitidos (ou string vazia), usa as 24h civis da `date` no `timezone`.
 * - Modo "ao vivo + comparação": pode omitir `primary` e enviar só `compare` depois do GET /getdata.
 */
app.post("/getdata-range", async (req, res) => {
  try {
    const body = req.body && typeof req.body === "object" ? req.body : {};
    const timezone =
      typeof body.timezone === "string" ? body.timezone.trim() : "";

    if (!isSafeTimeZoneId(timezone) || !isValidIanaTimeZone(timezone)) {
      return res.status(400).json({
        error:
          'Informe timezone IANA válido (ex.: "America/Sao_Paulo").',
      });
    }

    const hasPrimary =
      body.primary != null &&
      typeof body.primary === "object" &&
      !Array.isArray(body.primary);

    const hasCompare =
      body.compare != null &&
      typeof body.compare === "object" &&
      !Array.isArray(body.compare);

    if (!hasPrimary && !hasCompare) {
      return res.status(400).json({
        error:
          'Informe pelo menos "primary" e/ou "compare" ({ date, timeStart?, timeEnd? }).',
      });
    }

    let primaryParsed = null;
    if (hasPrimary) {
      const p = parseWindow(body.primary, "primary");
      if ("error" in p && p.error) {
        return res.status(400).json({ error: p.error });
      }
      if (
        !p.wholeDay &&
        hmsToSeconds(p.timeEndHms) < hmsToSeconds(p.timeStartHms)
      ) {
        return res.status(400).json({
          error:
            "primary: timeEnd deve ser maior ou igual a timeStart (mesmo dia civil).",
        });
      }
      primaryParsed = p;
    }

    let compareParsed = null;
    if (hasCompare) {
      const c = parseWindow(body.compare, "compare");
      if ("error" in c && c.error) {
        return res.status(400).json({ error: c.error });
      }
      if (
        !c.wholeDay &&
        hmsToSeconds(c.timeEndHms) < hmsToSeconds(c.timeStartHms)
      ) {
        return res.status(400).json({
          error:
            "compare: timeEnd deve ser maior ou igual a timeStart (mesmo dia civil).",
        });
      }
      compareParsed = c;
    }

    const payload = { timezone, primary: null, compare: null };

    if (primaryParsed) {
      const primaryPoints = await fetchPointsInLocalWindow(
        timezone,
        primaryParsed
      );
      payload.primary = {
        date: primaryParsed.date,
        wholeDay: primaryParsed.wholeDay,
        timeStart: primaryParsed.rawTimeStart,
        timeEnd: primaryParsed.rawTimeEnd,
        points: primaryPoints,
      };
    }

    if (compareParsed) {
      const comparePoints = await fetchPointsInLocalWindow(
        timezone,
        compareParsed
      );
      payload.compare = {
        date: compareParsed.date,
        wholeDay: compareParsed.wholeDay,
        timeStart: compareParsed.rawTimeStart,
        timeEnd: compareParsed.rawTimeEnd,
        points: comparePoints,
      };
    }

    return res.json(payload);
  } catch (err) {
    console.error(err);
    return res.status(500).json({ error: "Erro ao ler do banco" });
  }
});

// GET /code — gera um código único (ex: H53J4) e guarda em memória
app.get("/code", (_req, res) => {
  let code = null;
  // Tentativas finitas para evitar loop infinito (colisão é extremamente improvável)
  for (let attempt = 0; attempt < 20; attempt += 1) {
    const candidate = generateCandidateCode();
    if (!tvCodes.has(candidate)) {
      registerTvCode(candidate);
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

  // Resposta controlada manualmente para evitar problemas de parseamento
  // (Content-Length exato e Connection: close — sem chunked/keep-alive)
  const body = JSON.stringify({ code });
  res.set({
    "Content-Type": "application/json; charset=utf-8",
    "Content-Length": Buffer.byteLength(body),
    Connection: "close",
  });
  res.status(200).end(body);
});

// GET /code-watch — só códigos já emitidos por GET /code (tvCodes na memória do processo)
app.get("/code-watch", (_req, res) => {
  const codes = Array.from(tvCodes).sort();
  res.json({ total: codes.length, codes });
});

// POST /login — body JSON: { nome, email, codigo }
app.post("/login", (req, res) => {
  const { nome, email, codigo } = req.body || {};

  if (
    typeof nome !== "string" ||
    typeof email !== "string" ||
    typeof codigo !== "string" ||
    !nome.trim() ||
    !email.trim() ||
    !codigo.trim()
  ) {
    return res.status(400).json({
      error: "Envie nome, email e codigo (strings não vazias) no JSON do body.",
    });
  }

  const entry = {
    nome: nome.trim(),
    email: email.trim(),
    created_at: new Date().toISOString(),
  };

  loginStore.set(codigo.trim(), entry);

  console.log("[/login]", { codigo: codigo.trim(), ...entry });

  res.status(200).json({ ok: true, codigo: codigo.trim() });
});

// GET /login-confirmation?codigo=... — verifica se há login associado ao código
app.get("/login-confirmation", (req, res) => {
  const codigo =
    typeof req.query.codigo === "string" ? req.query.codigo.trim() : "";

  if (!codigo) {
    return res
      .status(400)
      .json({ error: "Query 'codigo' é obrigatória e deve ser uma string." });
  }

  const entry = loginStore.get(codigo);

  if (!entry) {
    return res
      .status(404)
      .json({ ok: false, error: "Código não encontrado." });
  }

  res.status(200).json({ ok: true, nome: entry.nome });
});

app.get("/qrcode", async (req, res) => {
  const tvId = typeof req.query.tvId === "string" ? req.query.tvId.trim() : "";

  if (!tvId) {
    return res
      .status(400)
      .json({ error: "Query 'tvId' é obrigatória e deve ser uma string." });
  }

  const base =
    process.env.LOGIN_PAGE_ORIGIN?.replace(/\/$/, "") ||
    "https://login-tv.vercel.app";
  const loginUrl = `${base}/login?id=${encodeURIComponent(tvId)}`;

  try {
    const png = await QRCode.toBuffer(loginUrl, {
      type: "png",
      errorCorrectionLevel: "M",
      margin: 1,
      scale: 8,
    });

    res.setHeader("Content-Type", "image/png");
    res.setHeader("Cache-Control", "no-store");
    res.status(200).send(png);
  } catch (err) {
    console.error(err);
    res.status(500).json({ error: "Erro ao gerar QR Code" });
  }
});

app.get("/connected", (_req, res) => {
  const nowMs = Date.now();
  const cutoffMs = nowMs - 60_000;

  const tvsConnected = Array.from(pingStore.values()).filter(
    (p) => p.tv_id && new Date(p.updated_at).getTime() >= cutoffMs
  ).length;

  res.json({ tvsConnected });
});

// GET /ping?tv_identity=... — conta em memória por tv_id (quando vier) ou por ip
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

  if (tvId) {
    queuePingRecord(tvId, ip, now);
  }

  res.sendStatus(200);
});

// GET /ping-count — TVs únicas (por tv_id) com ping nos últimos 60s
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

// GET /logs?log=... → recebe o log via query param e armazena em memória
app.get("/logs", (req, res) => {
  const log = typeof req.query.log === "string" ? req.query.log : "";

  if (log) {
    errorLogs.push({
      log,
      ip: req.clientIp,
      created_at: new Date().toISOString(),
    });
  }

  // Resposta controlada manualmente para evitar problemas de parseamento
  // (Content-Length exato e Connection: close — sem chunked/keep-alive)
  res.set({
    "Content-Length": "2",
    Connection: "close",
  });
  res.status(200).end("ok");
});

// GET /show-logs → retorna todos os logs armazenados em memória
app.get("/show-logs", (_req, res) => {
  res.json({ total: errorLogs.length, logs: errorLogs });
});

const PORT = Number(process.env.PORT) || 3002;
const host = "0.0.0.0";

Promise.all([
    ensureMetricsSnapshotsTable(),
    ensureTvPingsTable(),
    ensureTvCodesTable(),
  ])
  .then(async () => {
    const loadedCodes = await loadTvCodesFromDb();

    const server = app.listen(PORT, host, () => {
      console.log(`API rodando na porta ${PORT} (acessível na rede em :${PORT})`);
      console.log(
        "Métricas de TVs (total últimos 60s): gravadas a cada 60s em tv_metrics_snapshots (Postgres)."
      );
      console.log(
        `Pings por TV: enfileirados em memória, flush a cada ${PING_RECORD_FLUSH_MS / 1000}s → tv_pings.`
      );
      console.log(
        `Códigos /code: ${loadedCodes} carregados do banco; 1º sync em ${TV_CODES_FIRST_SYNC_MS / 1000}s, depois a cada ${TV_CODES_SYNC_MS / 1000}s.`
      );
    });

    setInterval(async () => {
      try {
        const snapshot = buildPingSnapshot();
        await upsertMetricsSnapshot(snapshot);
      } catch (err) {
        console.error("[metrics->postgres] falha ao gravar snapshot:", err?.message || err);
      }
    }, 60_000);

    setInterval(async () => {
      try {
        await flushPendingPingRecords();
      } catch (err) {
        console.error("[tv-pings] falha no flush:", err?.message || err);
      }
    }, PING_RECORD_FLUSH_MS);

    setTimeout(async () => {
      try {
        const n = await flushPendingTvCodes();
        if (n > 0) {
          console.log(`[tv-codes] 1º sync: ${n} código(s) gravado(s).`);
        }
      } catch (err) {
        console.error("[tv-codes] falha no 1º sync:", err?.message || err);
      }
      setInterval(async () => {
        try {
          await flushPendingTvCodes();
        } catch (err) {
          console.error("[tv-codes] falha no sync:", err?.message || err);
        }
      }, TV_CODES_SYNC_MS);
    }, TV_CODES_FIRST_SYNC_MS);

    let shuttingDown = false;
    async function shutdown(signal) {
      if (shuttingDown) return;
      shuttingDown = true;
      console.log(`[api-ping] ${signal}: flush de pings e códigos pendentes...`);
      try {
        const n = await flushPendingPingRecords();
        if (n > 0) {
          console.log(`[tv-pings] flush ao encerrar: ${n} ping(s).`);
        }
      } catch (err) {
        console.error("[tv-pings] falha no flush ao encerrar:", err?.message || err);
      }
      try {
        const n = await flushPendingTvCodes();
        if (n > 0) {
          console.log(`[tv-codes] flush ao encerrar: ${n} código(s).`);
        }
      } catch (err) {
        console.error("[tv-codes] falha no flush ao encerrar:", err?.message || err);
      }
      server.close(() => {
        pool.end().finally(() => process.exit(0));
      });
      setTimeout(() => process.exit(1), 10_000).unref();
    }
    process.on("SIGTERM", () => shutdown("SIGTERM"));
    process.on("SIGINT", () => shutdown("SIGINT"));

    server.on("error", (err) => {
      if (err && err.code === "EADDRINUSE") {
        console.error(
          `A porta ${PORT} já está em uso. Tente outra: $env:PORT=3002 (PowerShell).`
        );
        process.exit(1);
      }
      throw err;
    });
  })
  .catch((err) => {
    const msg = err?.message || String(err);
    console.error("Erro ao preparar Postgres (tv_metrics_snapshots / tv_pings / tv_codes):", msg);
    if (/ENOTFOUND|getaddrinfo/i.test(msg)) {
      console.error(
        "[api-ping] O hostname em DB_HOST não existe no DNS (RDS apagado, endpoint errado ou typo). Copie o endpoint atual em RDS no console AWS e atualize DB_HOST no PM2 / .env."
      );
    }
    process.exit(1);
  });

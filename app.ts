/* =====================================================================
 * wallet-ledger-platform — ملف واحد (app.ts) — نسخة متوافقة مع Render
 * العملة الافتراضية: الدينار التونسي (TND) — كل المبالغ تُخزَّن بالمليم (1 دينار = 1000 مليم)
 *
 * ---------- package.json ----------
 * {
 *   "name": "wallet-ledger-platform", "version": "0.2.0", "private": true,
 *   "engines": { "node": ">=20" },
 *   "scripts": {
 *     "dev": "tsx watch app.ts",
 *     "build": "tsc",
 *     "start": "node dist/app.js",
 *     "db:init": "node dist/app.js --init-db",
 *     "admin:create": "node dist/app.js --create-admin"
 *   },
 *   "dependencies": {
 *     "argon2": "^0.41.1", "cookie-parser": "^1.4.7", "cors": "^2.8.5", "express": "^4.21.0",
 *     "express-rate-limit": "^7.5.0", "helmet": "^8.0.0", "ioredis": "^5.4.1",
 *     "jsonwebtoken": "^9.0.2", "kafkajs": "^2.2.4", "pg": "^8.13.0", "ws": "^8.18.0", "zod": "^3.23.8",
 *     "typescript": "^5.6.0", "@types/cookie-parser": "^1.4.7", "@types/cors": "^2.8.17",
 *     "@types/express": "^4.17.21", "@types/jsonwebtoken": "^9.0.7", "@types/node": "^22.0.0",
 *     "@types/pg": "^8.11.10", "@types/ws": "^8.5.12"
 *   },
 *   "devDependencies": { "tsx": "^4.19.0" }
 * }
 *
 * ---------- tsconfig.json ----------
 * { "compilerOptions": { "target": "ES2022", "module": "commonjs", "strict": true,
 *   "esModuleInterop": true, "skipLibCheck": true, "outDir": "dist" }, "include": ["app.ts"] }
 *
 * ---------- إعدادات خدمة Render (Web Service) ----------
 * Build Command     : npm install && npm run build
 * Start Command     : npm start
 * Health Check Path : /healthz
 * Root Directory    : فارغ إذا كانت الملفات الثلاثة في جذر المستودع
 *
 * ---------- متغيرات البيئة (Environment) ----------
 * NODE_ENV=production
 * DATABASE_URL         ← Internal Database URL من PostgreSQL على Render
 * REDIS_URL            ← Internal Key Value URL من Render
 * WEB_ORIGIN           ← https://your-frontend.example   (عدة أصول بفاصلة، لا "*")
 * JWT_ACCESS_SECRET    ← 32+ حرفاً
 * JWT_REFRESH_SECRET   ← 32+ حرفاً (مختلف عن السابق)
 * PROVIDERS_JSON       ← {"pragmatic":{"secret":"..."}}   (اختياري)
 *
 * اختيارية (لها قيم افتراضية مناسبة لـ Render):
 * AUTO_INIT_DB=1       ينشئ الجداول تلقائياً عند الإقلاع (لا حاجة لـ Shell المدفوع)
 * AUTO_CREATE_ADMIN=1  إن لم يوجد مدير، ينشئ واحداً ويطبع بياناته مرة واحدة في Logs
 * RUN_WORKERS=1        يشغّل ناشر Outbox (يدفع الرصيد لحظياً عبر Redis/WebSocket)
 * KAFKA_BROKERS=       اتركه فارغاً على Render (لا يوجد Kafka)؛ بدونه يعمل Outbox عبر Redis فقط
 * COOKIE_SAMESITE=strict   استخدم none إن كانت الواجهة على نطاق مختلف عن الـ API (يتطلب HTTPS)
 * PG_SSL=auto          auto | 1 | 0   (auto يفعّل SSL عند رابط Render الخارجي)
 * PG_POOL_MAX=10
 * PORT                 يضبطه Render تلقائياً
 * ===================================================================== */

import express, { Router, Request, Response, NextFunction, RequestHandler } from "express";
import helmet from "helmet";
import cors from "cors";
import cookieParser from "cookie-parser";
import http from "http";
import crypto from "crypto";
import argon2 from "argon2";
import jwt from "jsonwebtoken";
import rateLimit from "express-rate-limit";
import { Pool, PoolClient } from "pg";
import Redis from "ioredis";
import { Kafka, Producer, Consumer } from "kafkajs";
import { WebSocketServer, WebSocket } from "ws";
import { z } from "zod";

/* =====================================================================
 * 0) الإعدادات والثوابت
 * ===================================================================== */
const envSchema = z.object({
  DATABASE_URL: z.string().regex(/^postgres(ql)?:\/\//, "يجب أن يبدأ بـ postgresql:// (رابط PostgreSQL وليس Redis)"),
  REDIS_URL: z.string().regex(/^rediss?:\/\//, "يجب أن يبدأ بـ redis:// (رابط Redis/Key Value وليس PostgreSQL)"),
  WEB_ORIGIN: z.string().min(1),                       // لا "*" أبداً
  JWT_ACCESS_SECRET: z.string().min(32),
  JWT_REFRESH_SECRET: z.string().min(32),
  NODE_ENV: z.string().default("development"),
  PORT: z.coerce.number().int().default(3000),
  KAFKA_BROKERS: z.string().optional(),                // اختياري: بدونه لا يُستخدم Kafka (Render لا يوفره)
  RUN_WORKERS: z.string().default("1"),
  AUTO_INIT_DB: z.string().default("1"),
  AUTO_CREATE_ADMIN: z.string().default("1"),
  COOKIE_SAMESITE: z.enum(["strict", "lax", "none"]).default("strict"),
  PG_SSL: z.string().default("auto"),
  PG_POOL_MAX: z.coerce.number().int().min(1).max(100).default(10),
  AUTO_ROULETTE_TABLES: z.string().default("roulette-1"),   // طاولات تُدار تلقائياً (فارغ = تعطيل)
  AUTO_BET_SECONDS: z.coerce.number().int().min(10).max(120).default(25),
  AUTO_PAUSE_SECONDS: z.coerce.number().int().min(3).max(60).default(9),
  LIVE_BET_DELAY_MS: z.coerce.number().int().min(0).default(5000),
  PROVIDERS_JSON: z.string().default("{}"),
});
const envParsed = envSchema.safeParse(process.env);
if (!envParsed.success) {
  console.error("❌ متغيرات البيئة (Environment) غير صالحة أو ناقصة:");
  for (const i of envParsed.error.issues) console.error(`   - ${i.path.join(".") || "(root)"}: ${i.message}`);
  process.exit(1);
}
const env = envParsed.data;

/** يعرض الرابط بدون كلمة السر، لتشخيص الإعدادات بأمان من السجل */
function maskUrl(u: string) {
  try {
    const x = new URL(u);
    return `${x.protocol}//${x.username ? x.username + ":***@" : ""}${x.host}${x.pathname}`;
  } catch { return "(رابط غير صالح)"; }
}
console.log("DATABASE_URL →", maskUrl(env.DATABASE_URL));
console.log("REDIS_URL    →", maskUrl(env.REDIS_URL));

const ORIGINS = env.WEB_ORIGIN.split(",").map((s) => s.trim()).filter(Boolean);
if (ORIGINS.length === 0 || ORIGINS.includes("*")) throw new Error("WEB_ORIGIN must be explicit origin(s), not '*'");
// Render يوفّر رابط الخدمة نفسه: نسمح به تلقائياً ليعمل WebSocket من الواجهة المدمجة
if (process.env.RENDER_EXTERNAL_URL && !ORIGINS.includes(process.env.RENDER_EXTERNAL_URL)) ORIGINS.push(process.env.RENDER_EXTERNAL_URL);

/** العملة: دينار تونسي. المليم = أصغر وحدة (3 خانات عشرية) */
const CURRENCY = "TND";
const MILLIMES_PER_DINAR = 1000;
const tnd = (millimes: number | string | bigint) => (Number(millimes) / MILLIMES_PER_DINAR).toFixed(3);
const toMillimes = (dinars: number) => Math.round(dinars * MILLIMES_PER_DINAR);

// حدود الرهان بالمليم
const MIN_STAKE = 200;            // 0.200 د.ت
const MAX_STAKE = 1_000_000;      // 1000 د.ت
const LIVE_MIN = 200;             // 0.200 د.ت
const LIVE_MAX = 500_000;         // 500 د.ت

const ACCESS_TTL = 15 * 60;
const REFRESH_TTL = 7 * 24 * 3600;
const GENERIC_ERR = { message: "بيانات الدخول غير صحيحة" };

const sleep = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));
const uuidParam = z.string().uuid();

// Render: الرابط الداخلي لا يحتاج SSL، والخارجي (*.render.com) يحتاجه
const useSsl = env.PG_SSL === "1" || (env.PG_SSL === "auto" && /render\.com|sslmode=require/.test(env.DATABASE_URL));
const pool = new Pool({
  connectionString: env.DATABASE_URL,
  max: env.PG_POOL_MAX,
  ssl: useSsl ? { rejectUnauthorized: false } : undefined,
});
pool.on("error", (e) => console.error("pg pool error", e));

class HttpError extends Error {
  constructor(public status: number, message: string) { super(message); }
}

/* =====================================================================
 * 1) مخطط قاعدة البيانات (يُنفَّذ بـ --init-db)
 * ===================================================================== */
const SCHEMA_SQL = `
CREATE TABLE IF NOT EXISTS users (
  id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  account_number  TEXT UNIQUE NOT NULL,
  password_hash   TEXT NOT NULL,
  role            TEXT NOT NULL DEFAULT 'PLAYER' CHECK (role IN ('PLAYER','ADMIN','SUPER_ADMIN')),
  status          TEXT NOT NULL DEFAULT 'ACTIVE' CHECK (status IN ('ACTIVE','SUSPENDED')),
  failed_attempts INT NOT NULL DEFAULT 0,
  locked_until    TIMESTAMPTZ,
  created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS wallets (
  id                UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  user_id           UUID UNIQUE REFERENCES users(id),
  kind              TEXT NOT NULL DEFAULT 'USER' CHECK (kind IN ('USER','HOUSE')),
  status            TEXT NOT NULL DEFAULT 'ACTIVE' CHECK (status IN ('ACTIVE','FROZEN')),
  currency          TEXT NOT NULL DEFAULT 'TND',
  available_balance BIGINT NOT NULL DEFAULT 0,
  locked_balance    BIGINT NOT NULL DEFAULT 0 CHECK (locked_balance >= 0),
  version           BIGINT NOT NULL DEFAULT 0,
  created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
  CHECK (kind = 'HOUSE' OR available_balance >= 0),
  CHECK ((kind = 'HOUSE' AND user_id IS NULL) OR (kind = 'USER' AND user_id IS NOT NULL))
);
CREATE UNIQUE INDEX IF NOT EXISTS wallets_one_house ON wallets(kind) WHERE kind = 'HOUSE';
INSERT INTO wallets(kind) SELECT 'HOUSE' WHERE NOT EXISTS (SELECT 1 FROM wallets WHERE kind = 'HOUSE');

-- دفتر الأستاذ: سطر لكل تغيّر في المتاح أو المقفول (القيد المزدوج: مجموع كل journal = صفر)
CREATE TABLE IF NOT EXISTS wallet_transactions (
  id              BIGSERIAL PRIMARY KEY,
  journal_id      UUID NOT NULL,
  wallet_id       UUID NOT NULL REFERENCES wallets(id),
  type            TEXT NOT NULL,
  direction       TEXT NOT NULL CHECK (direction IN ('IN','OUT')),
  amount          BIGINT NOT NULL CHECK (amount >= 0),
  locked_delta    BIGINT NOT NULL DEFAULT 0,
  balance_before  BIGINT NOT NULL,
  balance_after   BIGINT NOT NULL,
  reason          TEXT,
  reference_id    TEXT,
  admin_id        UUID,
  ip_address      TEXT,
  idempotency_key TEXT,
  created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS wtx_wallet ON wallet_transactions (wallet_id, id DESC);
CREATE INDEX IF NOT EXISTS wtx_journal ON wallet_transactions (journal_id);
CREATE UNIQUE INDEX IF NOT EXISTS wtx_unique_ref ON wallet_transactions (wallet_id, type, reference_id) WHERE reference_id IS NOT NULL;

CREATE TABLE IF NOT EXISTS idempotency_keys (
  key          TEXT NOT NULL,
  scope        TEXT NOT NULL,
  request_hash TEXT NOT NULL,
  response     JSONB,
  created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (key, scope)
);

CREATE TABLE IF NOT EXISTS refresh_tokens (
  jti         UUID PRIMARY KEY,
  user_id     UUID NOT NULL REFERENCES users(id),
  family_id   UUID NOT NULL,
  expires_at  TIMESTAMPTZ NOT NULL,
  revoked_at  TIMESTAMPTZ,
  replaced_by UUID
);
CREATE INDEX IF NOT EXISTS rt_family ON refresh_tokens (family_id);
CREATE INDEX IF NOT EXISTS rt_user ON refresh_tokens (user_id);

-- ===== الرياضة =====
CREATE TABLE IF NOT EXISTS markets (
  id         TEXT PRIMARY KEY,
  event_id   TEXT NOT NULL,
  status     TEXT NOT NULL,
  live       BOOLEAN NOT NULL DEFAULT false,
  seq        BIGINT NOT NULL DEFAULT 0,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS bets (
  id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  user_id         UUID NOT NULL REFERENCES users(id),
  wallet_id       UUID NOT NULL REFERENCES wallets(id),
  market_id       TEXT NOT NULL,
  selection_id    TEXT NOT NULL,
  stake           BIGINT NOT NULL CHECK (stake > 0),
  odds_milli      INT NOT NULL CHECK (odds_milli > 1000),
  status          TEXT NOT NULL DEFAULT 'OPEN'
                  CHECK (status IN ('OPEN','SETTLED','CASHED_OUT','NEEDS_REVIEW')),
  outcome         TEXT,
  payout          BIGINT,
  settle_version  INT NOT NULL DEFAULT 0,
  idempotency_key TEXT NOT NULL,
  placed_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
  settled_at      TIMESTAMPTZ,
  UNIQUE (user_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS bets_market_status ON bets (market_id, status);
CREATE INDEX IF NOT EXISTS bets_user ON bets (user_id, placed_at DESC);

CREATE TABLE IF NOT EXISTS market_results (
  id              BIGSERIAL PRIMARY KEY,
  source_event_id TEXT UNIQUE NOT NULL,
  market_id       TEXT NOT NULL,
  version         INT NOT NULL,
  payload         JSONB NOT NULL,
  status          TEXT NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING','DONE','FAILED')),
  created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS outbox (
  id           BIGSERIAL PRIMARY KEY,
  topic        TEXT NOT NULL,
  payload      JSONB NOT NULL,
  created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
  published_at TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS outbox_unpublished ON outbox (id) WHERE published_at IS NULL;

-- ===== ألعاب المزوّدين (Seamless Wallet) =====
CREATE TABLE IF NOT EXISTS provider_tx (
  provider   TEXT NOT NULL,
  tx_id      TEXT NOT NULL,
  user_id    UUID,
  round_id   TEXT,
  type       TEXT NOT NULL CHECK (type IN ('BET','WIN','ROLLBACK')),
  amount     BIGINT NOT NULL DEFAULT 0,
  status     TEXT NOT NULL DEFAULT 'APPLIED' CHECK (status IN ('APPLIED','ROLLED_BACK')),
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (provider, tx_id)
);

CREATE TABLE IF NOT EXISTS game_rounds (
  provider   TEXT NOT NULL,
  round_id   TEXT NOT NULL,
  user_id    UUID NOT NULL,
  total_bet  BIGINT NOT NULL DEFAULT 0,
  total_win  BIGINT NOT NULL DEFAULT 0,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (provider, round_id)
);

-- ===== الكازينو المباشر =====
CREATE TABLE IF NOT EXISTS live_rounds (
  id         UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  table_id   TEXT NOT NULL,
  status     TEXT NOT NULL DEFAULT 'CREATED'
             CHECK (status IN ('CREATED','OPEN_FOR_BETS','BETS_CLOSED','DEALING','RESULT_CONFIRMED','VOIDED')),
  result     JSONB,
  closes_at  TIMESTAMPTZ,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS live_bets (
  id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  round_id        UUID NOT NULL REFERENCES live_rounds(id),
  user_id         UUID NOT NULL REFERENCES users(id),
  wallet_id       UUID NOT NULL REFERENCES wallets(id),
  bet_type        TEXT NOT NULL,
  pick            TEXT,
  amount          BIGINT NOT NULL CHECK (amount > 0),
  status          TEXT NOT NULL DEFAULT 'OPEN' CHECK (status IN ('OPEN','WON','LOST','REFUNDED')),
  payout          BIGINT NOT NULL DEFAULT 0,
  idempotency_key TEXT NOT NULL,
  UNIQUE (user_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS live_bets_round ON live_bets (round_id);
`;

/* =====================================================================
 * 2) أدوات المحفظة المشتركة (الأقفال + الدفتر + Outbox)
 * ===================================================================== */
async function inTx<T>(fn: (c: PoolClient) => Promise<T>): Promise<T> {
  const c = await pool.connect();
  try {
    await c.query("BEGIN");
    const r = await fn(c);
    await c.query("COMMIT");
    return r;
  } catch (e) {
    await c.query("ROLLBACK").catch(() => {});
    throw e;
  } finally { c.release(); }
}

/** قفل عدة محافظ بترتيب id ثابت (يمنع Deadlock). requireActive: يرفض المحافظ المجمّدة (عدا HOUSE) */
async function lockWallets(c: PoolClient, ids: string[], opts: { requireActive?: boolean } = {}) {
  const uniq = [...new Set(ids)];
  const { rows } = await c.query(
    `SELECT id, kind, status FROM wallets WHERE id = ANY($1::uuid[]) ORDER BY id FOR UPDATE`, [uniq]);
  if (rows.length !== uniq.length) throw new HttpError(404, "Wallet not found");
  if (opts.requireActive && rows.some((r) => r.kind !== "HOUSE" && r.status !== "ACTIVE"))
    throw new HttpError(423, "Wallet frozen");
  return rows;
}

async function houseId(db: Pool | PoolClient): Promise<string> {
  const { rows } = await db.query(`SELECT id FROM wallets WHERE kind='HOUSE' LIMIT 1`);
  if (!rows[0]) throw new HttpError(500, "House wallet missing (run --init-db)");
  return rows[0].id;
}

/** محفظة اللاعب + حالة الحساب. requireActive: يرفض الحساب الموقوف/المحفظة المجمّدة (423) */
async function getPlayerWallet(db: Pool | PoolClient, userId: string, requireActive: boolean) {
  const { rows } = await db.query(
    `SELECT w.id, w.status AS wstatus, w.available_balance, w.currency, u.status AS ustatus
     FROM wallets w JOIN users u ON u.id = w.user_id WHERE w.user_id=$1`, [userId]);
  if (!rows[0]) throw new HttpError(404, "Wallet not found");
  if (requireActive && (rows[0].ustatus !== "ACTIVE" || rows[0].wstatus !== "ACTIVE"))
    throw new HttpError(423, "Account blocked");
  return rows[0];
}

type LedgerMeta = {
  journalId: string; type: string; referenceId: string; reason?: string;
  adminId?: string; ip?: string; idemKey?: string;
};

/** تعديل رصيد (متاح/مقفول) + سطر دفتر. يجب أن تكون المحفظة مقفولة مسبقاً بـ lockWallets */
async function applyDelta(c: PoolClient, walletId: string, availDelta: number, lockedDelta: number, meta: LedgerMeta) {
  const { rows } = await c.query(`SELECT available_balance, locked_balance, kind FROM wallets WHERE id=$1`, [walletId]);
  if (!rows[0]) throw new HttpError(404, "Wallet not found");
  const before = Number(rows[0].available_balance);
  const after = before + availDelta;
  if (!Number.isSafeInteger(after)) throw new HttpError(500, "Balance overflow");
  if (rows[0].kind !== "HOUSE" && after < 0) throw new HttpError(422, "Insufficient balance");
  if (Number(rows[0].locked_balance) + lockedDelta < 0) throw new HttpError(500, "Locked balance underflow");

  await c.query(
    `UPDATE wallets SET available_balance=$2, locked_balance=locked_balance+$3, version=version+1 WHERE id=$1`,
    [walletId, after, lockedDelta]);
  if (availDelta !== 0 || lockedDelta !== 0) {
    await c.query(
      `INSERT INTO wallet_transactions
       (journal_id, wallet_id, type, direction, amount, locked_delta, balance_before, balance_after,
        reason, reference_id, admin_id, ip_address, idempotency_key)
       VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)`,
      [meta.journalId, walletId, meta.type, availDelta >= 0 ? "IN" : "OUT", Math.abs(availDelta), lockedDelta,
       before, after, meta.reason ?? null, meta.referenceId, meta.adminId ?? null, meta.ip ?? null, meta.idemKey ?? null]);
  }
  return after;
}

/** Transactional Outbox: الحدث يُكتب مع معاملة الأموال ويُنشر لاحقاً */
async function emit(c: PoolClient, topic: string, payload: object) {
  await c.query(`INSERT INTO outbox(topic, payload) VALUES ($1,$2)`, [topic, JSON.stringify(payload)]);
}

/* =====================================================================
 * 3) المصادقة والمستخدمون
 * ===================================================================== */
const ARGON = { type: argon2.argon2id, memoryCost: 19456, timeCost: 2, parallelism: 1 } as const;
const hashPassword = (p: string) => argon2.hash(p, ARGON);
// hash وهمي بنفس معاملات الحقيقي => زمن رد متساوٍ سواء وُجد الحساب أم لا
const dummyHash = hashPassword(crypto.randomBytes(16).toString("hex"));

type AccessPayload = { sub: string; role: string; accountNumber: string; jti: string; exp: number };

const signAccess = (u: { id: string; role: string; account_number: string }) =>
  jwt.sign({ accountNumber: u.account_number, role: u.role }, env.JWT_ACCESS_SECRET,
    { algorithm: "HS256", subject: u.id, jwtid: crypto.randomUUID(), expiresIn: ACCESS_TTL });

async function issueRefresh(userId: string, familyId: string) {
  const jti = crypto.randomUUID();
  const token = jwt.sign({ fam: familyId }, env.JWT_REFRESH_SECRET,
    { algorithm: "HS256", subject: userId, jwtid: jti, expiresIn: REFRESH_TTL });
  await pool.query(
    `INSERT INTO refresh_tokens(jti, user_id, family_id, expires_at)
     VALUES ($1,$2,$3, now() + make_interval(secs => $4))`, [jti, userId, familyId, REFRESH_TTL]);
  return { token, jti };
}

const cookieOpts = {
  httpOnly: true, secure: env.NODE_ENV === "production" || env.COOKIE_SAMESITE === "none", sameSite: env.COOKIE_SAMESITE,
  path: "/api/v1/auth", maxAge: REFRESH_TTL * 1000,
};

/** الدور والحالة تُقرأ من القاعدة في كل طلب: إيقاف الحساب أو سحب صلاحية المدير يسري فوراً */
function makeAuthMiddleware(redis: Redis) {
  const requireAuth: RequestHandler = async (req, res, next) => {
    let p: AccessPayload;
    try {
      const h = req.headers.authorization;
      if (!h?.startsWith("Bearer ")) return void res.sendStatus(401);
      p = jwt.verify(h.slice(7), env.JWT_ACCESS_SECRET, { algorithms: ["HS256"] }) as unknown as AccessPayload;
    } catch { return void res.sendStatus(401); }
    try {
      if (await redis.get(`bl:${p.jti}`)) return void res.sendStatus(401);
      const { rows } = await pool.query(`SELECT role, status FROM users WHERE id=$1`, [p.sub]);
      if (!rows[0] || rows[0].status !== "ACTIVE") return void res.sendStatus(401);
      (req as any).user = { id: p.sub, role: rows[0].role, accountNumber: p.accountNumber, jti: p.jti, exp: p.exp };
      next();
    } catch (e) { next(e); }
  };
  const requireRole = (...roles: string[]): RequestHandler => (req, res, next) =>
    roles.includes((req as any).user?.role) ? next() : void res.sendStatus(403);
  const requireAdmin: RequestHandler[] = [requireAuth, requireRole("ADMIN", "SUPER_ADMIN")];
  return { requireAuth, requireAdmin };
}

/** إنشاء مستخدم + محفظته (بالدينار TND) في معاملة واحدة. كلمة السر تُرجَع مرة واحدة فقط */
async function createUserWithWallet(role: "PLAYER" | "ADMIN" | "SUPER_ADMIN") {
  const password = crypto.randomBytes(9).toString("base64url");
  const hash = await hashPassword(password);
  for (let i = 0; i < 5; i++) {
    const accountNumber = String(crypto.randomInt(100_000_000, 999_999_999));
    const c = await pool.connect();
    try {
      await c.query("BEGIN");
      const u = await c.query(
        `INSERT INTO users(account_number, password_hash, role) VALUES ($1,$2,$3) RETURNING id`,
        [accountNumber, hash, role]);
      await c.query(`INSERT INTO wallets(user_id, currency) VALUES ($1,$2)`, [u.rows[0].id, CURRENCY]);
      await c.query("COMMIT");
      return { userId: u.rows[0].id as string, accountNumber, password };
    } catch (e: any) {
      await c.query("ROLLBACK").catch(() => {});
      if (e.code !== "23505") throw e;     // تعارض رقم الحساب فقط => أعد المحاولة
    } finally { c.release(); }
  }
  throw new HttpError(500, "Could not allocate account number");
}

const revokeAllRefresh = (userId: string) =>
  pool.query(`UPDATE refresh_tokens SET revoked_at = COALESCE(revoked_at, now()) WHERE user_id=$1`, [userId]);

const loginSchema = z.object({
  accountNumber: z.string().regex(/^\d{6,12}$/),
  password: z.string().min(8).max(128),
});

function authRoutes(redis: Redis, requireAuth: RequestHandler) {
  const router = Router();

  // 5 محاولات فاشلة / 15 دقيقة لكل (IP + رقم حساب)، وسقف أعلى لكل IP
  const perAccount = rateLimit({
    windowMs: 15 * 60_000, limit: 5, standardHeaders: true, skipSuccessfulRequests: true, validate: false,
    keyGenerator: (req) => `${req.ip}:${String(req.body?.accountNumber ?? "")}`,
    message: GENERIC_ERR,
  });
  const perIp = rateLimit({ windowMs: 15 * 60_000, limit: 30, standardHeaders: true });

  router.post("/login", perIp, perAccount, async (req, res, next) => {
    try {
      const body = loginSchema.safeParse(req.body);
      if (!body.success) return void res.status(401).json(GENERIC_ERR);
      const { accountNumber, password } = body.data;

      const { rows } = await pool.query(
        `SELECT id, account_number, password_hash, role, status, locked_until
         FROM users WHERE account_number=$1`, [accountNumber]);
      const u = rows[0];
      const ok = await argon2.verify(u?.password_hash ?? (await dummyHash), password);
      const locked = !!u?.locked_until && new Date(u.locked_until) > new Date();

      if (!u || !ok || u.status !== "ACTIVE" || locked) {
        if (u && !ok && !locked) {
          // عند بلوغ 5 يُوضع القفل ويُصفَّر العداد (وإلا يُقفل الحساب من أول خطأ بعد انتهاء القفل)
          await pool.query(
            `UPDATE users SET
               failed_attempts = CASE WHEN failed_attempts + 1 >= 5 THEN 0 ELSE failed_attempts + 1 END,
               locked_until    = CASE WHEN failed_attempts + 1 >= 5 THEN now() + interval '15 minutes' ELSE locked_until END
             WHERE id=$1`, [u.id]);
        }
        return void res.status(401).json(GENERIC_ERR);
      }
      await pool.query(`UPDATE users SET failed_attempts=0, locked_until=NULL WHERE id=$1`, [u.id]);

      const refresh = await issueRefresh(u.id, crypto.randomUUID());
      res.cookie("rt", refresh.token, cookieOpts);
      res.json({ accessToken: signAccess(u), expiresIn: ACCESS_TTL, role: u.role });
    } catch (e) { next(e); }
  });

  // Refresh Token Rotation + كشف إعادة الاستخدام
  router.post("/refresh", perIp, async (req, res, next) => {
    try {
      const raw = req.cookies?.rt;
      if (!raw) return void res.sendStatus(401);
      let p: any;
      try { p = jwt.verify(raw, env.JWT_REFRESH_SECRET, { algorithms: ["HS256"] }); }
      catch { return void res.sendStatus(401); }

      const used = await pool.query(
        `UPDATE refresh_tokens SET revoked_at = now()
         WHERE jti=$1 AND revoked_at IS NULL AND expires_at > now() RETURNING user_id, family_id`, [p.jti]);
      if (used.rowCount === 0) {
        // توكن مستخدم سابقاً => سرقة محتملة: أبطل العائلة كلها
        if (p.fam) await pool.query(`UPDATE refresh_tokens SET revoked_at = COALESCE(revoked_at, now()) WHERE family_id=$1`, [p.fam]);
        res.clearCookie("rt", { path: cookieOpts.path });
        return void res.sendStatus(401);
      }
      const { rows } = await pool.query(
        `SELECT id, account_number, role, status FROM users WHERE id=$1`, [used.rows[0].user_id]);
      if (!rows[0] || rows[0].status !== "ACTIVE") return void res.sendStatus(401);

      const nxt = await issueRefresh(rows[0].id, used.rows[0].family_id);
      await pool.query(`UPDATE refresh_tokens SET replaced_by=$2 WHERE jti=$1`, [p.jti, nxt.jti]);
      res.cookie("rt", nxt.token, cookieOpts);
      res.json({ accessToken: signAccess(rows[0]), expiresIn: ACCESS_TTL, role: rows[0].role });
    } catch (e) { next(e); }
  });

  router.post("/logout", requireAuth, async (req, res, next) => {
    try {
      const u = (req as any).user;
      const ttl = Math.max(1, u.exp - Math.floor(Date.now() / 1000));
      await redis.set(`bl:${u.jti}`, "1", "EX", ttl);
      const raw = req.cookies?.rt;
      if (raw) {
        const p: any = jwt.decode(raw);
        if (p?.fam) await pool.query(`UPDATE refresh_tokens SET revoked_at = COALESCE(revoked_at, now()) WHERE family_id=$1`, [p.fam]);
      }
      res.clearCookie("rt", { path: cookieOpts.path });
      res.sendStatus(204);
    } catch (e) { next(e); }
  });

  router.post("/change-password", perIp, requireAuth, async (req, res, next) => {
    try {
      const b = z.object({ currentPassword: z.string().min(8).max(128), newPassword: z.string().min(8).max(128) })
        .refine((v) => v.currentPassword !== v.newPassword, "New password must differ").parse(req.body);
      const u = (req as any).user;
      const { rows } = await pool.query(`SELECT password_hash FROM users WHERE id=$1`, [u.id]);
      if (!rows[0] || !(await argon2.verify(rows[0].password_hash, b.currentPassword)))
        return void res.status(401).json({ message: "كلمة السر الحالية غير صحيحة" });
      await pool.query(`UPDATE users SET password_hash=$2 WHERE id=$1`, [u.id, await hashPassword(b.newPassword)]);
      await revokeAllRefresh(u.id);
      await redis.set(`bl:${u.jti}`, "1", "EX", Math.max(1, u.exp - Math.floor(Date.now() / 1000)));
      res.clearCookie("rt", { path: cookieOpts.path });
      res.sendStatus(204);
    } catch (e) { next(e); }
  });

  router.get("/transactions", requireAuth, async (req, res, next) => {
    try {
      const u = (req as any).user;
      const { rows } = await pool.query(
        `SELECT t.type, t.direction, t.amount, t.balance_after, t.created_at
         FROM wallet_transactions t JOIN wallets w ON w.id = t.wallet_id
         WHERE w.user_id = $1 ORDER BY t.id DESC LIMIT 50`, [u.id]);
      res.json(rows.map((r) => ({
        type: r.type, direction: r.direction, createdAt: r.created_at,
        amount: Number(r.amount), amountTnd: tnd(r.amount),
        balanceAfter: Number(r.balance_after), balanceAfterTnd: tnd(r.balance_after),
      })));
    } catch (e) { next(e); }
  });

  router.get("/me", requireAuth, async (req, res, next) => {
    try {
      const u = (req as any).user;
      const { rows } = await pool.query(
        `SELECT u.id, u.account_number, u.role, w.currency, w.available_balance, w.locked_balance
         FROM users u JOIN wallets w ON w.user_id = u.id WHERE u.id=$1`, [u.id]);
      if (!rows[0]) throw new HttpError(404, "Not found");
      const r = rows[0];
      res.json({
        id: r.id, accountNumber: r.account_number, role: r.role, currency: r.currency,
        availableBalance: Number(r.available_balance), availableBalanceTnd: tnd(r.available_balance),
        lockedBalance: Number(r.locked_balance), lockedBalanceTnd: tnd(r.locked_balance),
      });
    } catch (e) { next(e); }
  });

  return router;
}

/* ---------------- إدارة المستخدمين (المدير فقط) ---------------- */
function adminUserRoutes(requireAdmin: RequestHandler[]) {
  const router = Router();
  router.use(requireAdmin);

  // إنشاء لاعب + محفظته (دينار تونسي، رصيد 0). يُرجع كلمة السر مرة واحدة فقط
  router.post("/", async (_req, res, next) => {
    try {
      const r = await createUserWithWallet("PLAYER");
      res.status(201).json({ ...r, currency: CURRENCY });
    } catch (e) { next(e); }
  });

  // قائمة اللاعبين مع أرصدتهم. ?q=رقم_حساب (بداية) &limit &offset
  router.get("/", async (req, res, next) => {
    try {
      const q = z.object({
        q: z.string().regex(/^\d{1,12}$/).optional(),
        limit: z.coerce.number().int().min(1).max(200).default(50),
        offset: z.coerce.number().int().min(0).default(0),
      }).parse(req.query);
      const { rows } = await pool.query(
        `SELECT u.id, u.account_number, u.status, u.created_at, w.currency, w.available_balance, w.locked_balance
         FROM users u LEFT JOIN wallets w ON w.user_id = u.id
         WHERE u.role='PLAYER' AND ($1::text IS NULL OR u.account_number LIKE $1 || '%')
         ORDER BY u.created_at DESC LIMIT $2 OFFSET $3`, [q.q ?? null, q.limit, q.offset]);
      res.json(rows.map((r) => ({
        id: r.id, accountNumber: r.account_number, status: r.status, createdAt: r.created_at, currency: r.currency,
        availableBalance: Number(r.available_balance), availableBalanceTnd: tnd(r.available_balance),
        lockedBalance: Number(r.locked_balance), lockedBalanceTnd: tnd(r.locked_balance),
      })));
    } catch (e) { next(e); }
  });

  // إيقاف/تفعيل لاعب (يجمّد المحفظة أيضاً ويُبطل جلساته)
  router.patch("/:id/status", async (req, res, next) => {
    try {
      const id = uuidParam.parse(req.params.id);
      const { status } = z.object({ status: z.enum(["ACTIVE", "SUSPENDED"]) }).parse(req.body);
      await inTx(async (c) => {
        const u = await c.query(`UPDATE users SET status=$2 WHERE id=$1 AND role='PLAYER' RETURNING id`, [id, status]);
        if (u.rowCount === 0) throw new HttpError(404, "Player not found");
        await c.query(`UPDATE wallets SET status=$2 WHERE user_id=$1`, [id, status === "ACTIVE" ? "ACTIVE" : "FROZEN"]);
      });
      if (status === "SUSPENDED") await revokeAllRefresh(id);
      res.json({ id, status });
    } catch (e) { next(e); }
  });

  // إعادة تعيين كلمة سر لاعب (تُرجَع مرة واحدة)
  router.post("/:id/reset-password", async (req, res, next) => {
    try {
      const id = uuidParam.parse(req.params.id);
      const password = crypto.randomBytes(9).toString("base64url");
      const r = await pool.query(
        `UPDATE users SET password_hash=$2, failed_attempts=0, locked_until=NULL
         WHERE id=$1 AND role='PLAYER' RETURNING account_number`, [id, await hashPassword(password)]);
      if (r.rowCount === 0) throw new HttpError(404, "Player not found");
      await revokeAllRefresh(id);
      res.json({ accountNumber: r.rows[0].account_number, password });
    } catch (e) { next(e); }
  });

  return router;
}

/* =====================================================================
 * 4) شحن/سحب الرصيد من المدير (بالدينار، تُخزَّن بالمليم)
 *    POST /api/v1/admin/wallets/:userId/credit   { amount: 25.5, reason, referenceId }  + Idempotency-Key
 *    POST /api/v1/admin/wallets/:userId/debit
 * ===================================================================== */
const dinarAmount = z.number().positive().max(1_000_000)
  .refine((v) => Math.abs(v * MILLIMES_PER_DINAR - Math.round(v * MILLIMES_PER_DINAR)) < 1e-6,
    "الحد الأقصى 3 خانات عشرية (مليم)");
const adjustSchema = z.object({
  amount: dinarAmount,                                  // بالدينار، مثال: 50 أو 12.750
  reason: z.string().min(3).max(255),
  referenceId: z.string().min(1).max(100),
});

type AdjustInput = {
  op: "CREDIT" | "DEBIT"; userId: string; adminId: string; ip: string; idemKey: string;
  amountMillimes: number; reason: string; referenceId: string;
};

async function adminAdjust(p: AdjustInput) {
  const hash = crypto.createHash("sha256")
    .update(JSON.stringify([p.op, p.userId, p.amountMillimes, p.reason, p.referenceId])).digest("hex");
  const scope = `admin:${p.adminId}`;

  return inTx(async (c) => {
    const claim = await c.query(
      `INSERT INTO idempotency_keys(key, scope, request_hash) VALUES ($1,$2,$3)
       ON CONFLICT DO NOTHING RETURNING key`, [p.idemKey, scope, hash]);
    if (claim.rowCount === 0) {
      const prev = await c.query(
        `SELECT request_hash, response FROM idempotency_keys WHERE key=$1 AND scope=$2`, [p.idemKey, scope]);
      if (prev.rows[0].request_hash !== hash) throw new HttpError(409, "Idempotency-Key reused with different payload");
      return { ...(prev.rows[0].response ?? {}), replayed: true };
    }

    const user = await c.query(`SELECT id FROM wallets WHERE user_id=$1 AND kind='USER'`, [p.userId]);
    if (!user.rows[0]) throw new HttpError(404, "User wallet not found");
    const hid = await houseId(c);
    await lockWallets(c, [user.rows[0].id, hid], { requireActive: true });

    // الشحن: HOUSE → USER ، السحب: USER → HOUSE
    const j = crypto.randomUUID();
    const sign = p.op === "CREDIT" ? +1 : -1;
    const meta: LedgerMeta = {
      journalId: j, type: p.op === "CREDIT" ? "ADMIN_CREDIT" : "ADMIN_DEBIT", referenceId: p.referenceId,
      reason: p.reason, adminId: p.adminId, ip: p.ip, idemKey: p.idemKey,
    };
    const userAfter = await applyDelta(c, user.rows[0].id, sign * p.amountMillimes, 0, meta);
    await applyDelta(c, hid, -sign * p.amountMillimes, 0, meta);
    await emit(c, "wallet.updated", { userId: p.userId, balance: userAfter });

    const response = {
      journalId: j, currency: CURRENCY,
      amount: p.amountMillimes, amountTnd: tnd(p.amountMillimes),
      userBalance: userAfter, userBalanceTnd: tnd(userAfter),
    };
    await c.query(`UPDATE idempotency_keys SET response=$3 WHERE key=$1 AND scope=$2`, [p.idemKey, scope, JSON.stringify(response)]);
    return response;
  });
}

function adminWalletRoutes(requireAdmin: RequestHandler[]) {
  const router = Router();
  router.use(requireAdmin);

  const handler = (op: "CREDIT" | "DEBIT"): RequestHandler => async (req, res, next) => {
    try {
      const idemKey = req.header("Idempotency-Key");
      if (!idemKey || idemKey.length > 100) throw new HttpError(400, "Idempotency-Key header required (<=100 chars)");
      const body = adjustSchema.parse(req.body);
      const out = await adminAdjust({
        op, idemKey, userId: uuidParam.parse(req.params.userId),
        adminId: (req as any).user.id, ip: req.ip ?? "",
        amountMillimes: toMillimes(body.amount), reason: body.reason, referenceId: body.referenceId,
      });
      res.status(200).json(out);
    } catch (e) { next(e); }
  };

  router.post("/:userId/credit", handler("CREDIT"));
  router.post("/:userId/debit", handler("DEBIT"));

  router.get("/:userId", async (req, res, next) => {
    try {
      const { rows } = await pool.query(
        `SELECT w.id, w.currency, w.available_balance, w.locked_balance, w.status,
           (SELECT json_agg(t) FROM (SELECT type, direction, amount, locked_delta, balance_after, reason, reference_id, created_at
             FROM wallet_transactions WHERE wallet_id = w.id ORDER BY id DESC LIMIT 20) t) AS recent
         FROM wallets w WHERE w.user_id = $1`, [uuidParam.parse(req.params.userId)]);
      if (!rows[0]) throw new HttpError(404, "Not found");
      const r = rows[0];
      res.json({
        id: r.id, status: r.status, currency: r.currency,
        availableBalance: Number(r.available_balance), availableBalanceTnd: tnd(r.available_balance),
        lockedBalance: Number(r.locked_balance), lockedBalanceTnd: tnd(r.locked_balance),
        recent: r.recent ?? [],
      });
    } catch (e) { next(e); }
  });

  // مطابقة الدفتر: مجموع (المتاح + المقفول) لكل المحافظ يجب أن يساوي صفراً (النظام مغلق)
  router.get("/_audit/reconcile", async (_req, res, next) => {
    try {
      const { rows } = await pool.query(
        `SELECT COALESCE(SUM(available_balance + locked_balance),0) AS total FROM wallets`);
      res.json({ total: Number(rows[0].total), balanced: Number(rows[0].total) === 0 });
    } catch (e) { next(e); }
  });

  return router;
}

/* =====================================================================
 * 5) Seamless Wallet للمزوّدين (RGS) — المبالغ بالمليم (TND)
 *    لكل مزوّد صيغة خاصة: اكتب Adapter صغير يحوّلها لهذه الصيغة (وحوّل الوحدة إن لزم)
 *    PROVIDERS_JSON='{"pragmatic":{"secret":"..."}}'
 * ===================================================================== */
const PROVIDERS: Record<string, { secret: string }> = JSON.parse(env.PROVIDERS_JSON);

function verifySignature(req: Request) {
  const name = req.params.provider;
  if (!Object.prototype.hasOwnProperty.call(PROVIDERS, name)) throw new HttpError(401, "Unknown provider");
  const raw: Buffer | undefined = (req as any).rawBody;
  if (!raw) throw new HttpError(401, "Missing body");
  const ts = Number(req.header("X-Timestamp"));
  if (!ts || Math.abs(Date.now() / 1000 - ts) > 300) throw new HttpError(401, "Stale timestamp");
  const expected = crypto.createHmac("sha256", PROVIDERS[name].secret).update(`${ts}.`).update(raw).digest();
  const got = Buffer.from(req.header("X-Signature") ?? "", "hex");
  if (got.length !== expected.length || !crypto.timingSafeEqual(got, expected)) throw new HttpError(401, "Bad signature");
}

/** توكن جلسة اللعبة الذي تسلّمه المنصة للمزوّد عند الإطلاق */
async function createGameSession(redis: Redis, userId: string) {
  const token = crypto.randomBytes(24).toString("base64url");
  await redis.set(`gs:${token}`, userId, "EX", 4 * 3600);
  return token;
}

type Money = { playerId: string; txId: string; roundId: string; amount: number };

/** BET: خصم فوري. مكرر => نفس الرد دون خصم. وصل بعد Rollback (tombstone) => لا خصم */
function providerBet(provider: string, b: Money) {
  return inTx(async (c) => {
    const w = await getPlayerWallet(c, b.playerId, true);
    const hid = await houseId(c);
    await lockWallets(c, [w.id, hid], { requireActive: true });

    const ins = await c.query(
      `INSERT INTO provider_tx(provider, tx_id, user_id, round_id, type, amount)
       VALUES ($1,$2,$3,$4,'BET',$5) ON CONFLICT DO NOTHING RETURNING tx_id`,
      [provider, b.txId, b.playerId, b.roundId, b.amount]);
    if (ins.rowCount === 0) return Number((await getPlayerWallet(c, b.playerId, false)).available_balance);

    const j = crypto.randomUUID(), ref = `${provider}:${b.txId}`;
    const after = await applyDelta(c, w.id, -b.amount, 0, { journalId: j, type: "BET", referenceId: ref, reason: b.roundId });
    await applyDelta(c, hid, +b.amount, 0, { journalId: j, type: "BET", referenceId: ref, reason: b.roundId });
    await c.query(
      `INSERT INTO game_rounds(provider, round_id, user_id, total_bet) VALUES ($1,$2,$3,$4)
       ON CONFLICT (provider, round_id) DO UPDATE SET total_bet = game_rounds.total_bet + $4`,
      [provider, b.roundId, b.playerId, b.amount]);
    await emit(c, "wallet.updated", { userId: b.playerId, balance: after });
    return after;
  });
}

/** WIN: إضافة الربح (يُقبل حتى لو الحساب أُوقف بعد الرهان). المبلغ 0 = جولة خاسرة */
function providerWin(provider: string, b: Money) {
  return inTx(async (c) => {
    const w = await getPlayerWallet(c, b.playerId, false);
    const hid = await houseId(c);
    await lockWallets(c, [w.id, hid]);
    const ins = await c.query(
      `INSERT INTO provider_tx(provider, tx_id, user_id, round_id, type, amount)
       VALUES ($1,$2,$3,$4,'WIN',$5) ON CONFLICT DO NOTHING RETURNING tx_id`,
      [provider, b.txId, b.playerId, b.roundId, b.amount]);
    if (ins.rowCount === 0 || b.amount === 0) return Number((await getPlayerWallet(c, b.playerId, false)).available_balance);

    const j = crypto.randomUUID(), ref = `${provider}:${b.txId}`;
    const after = await applyDelta(c, w.id, +b.amount, 0, { journalId: j, type: "WIN", referenceId: ref, reason: b.roundId });
    await applyDelta(c, hid, -b.amount, 0, { journalId: j, type: "WIN", referenceId: ref, reason: b.roundId });
    await c.query(`UPDATE game_rounds SET total_win = total_win + $3 WHERE provider=$1 AND round_id=$2`,
      [provider, b.roundId, b.amount]);
    await emit(c, "wallet.updated", { userId: b.playerId, balance: after });
    return after;
  });
}

/** ROLLBACK: عكس معاملة سابقة. لو لم تصلنا الأصلية => tombstone يمنعها لاحقاً */
function providerRollback(provider: string, b: { playerId: string; txId: string; refTxId: string }) {
  return inTx(async (c) => {
    const w = await getPlayerWallet(c, b.playerId, false);
    const hid = await houseId(c);
    await lockWallets(c, [w.id, hid]);

    const orig = await c.query(
      `SELECT type, amount, status, round_id FROM provider_tx WHERE provider=$1 AND tx_id=$2 FOR UPDATE`, [provider, b.refTxId]);
    if (!orig.rows[0]) {
      await c.query(
        `INSERT INTO provider_tx(provider, tx_id, user_id, type, amount, status)
         VALUES ($1,$2,$3,'ROLLBACK',0,'ROLLED_BACK') ON CONFLICT DO NOTHING`, [provider, b.refTxId, b.playerId]);
      return Number((await getPlayerWallet(c, b.playerId, false)).available_balance);
    }
    if (orig.rows[0].status === "ROLLED_BACK") return Number((await getPlayerWallet(c, b.playerId, false)).available_balance);

    const amt = Number(orig.rows[0].amount);
    const isBet = orig.rows[0].type === "BET";
    const sign = isBet ? +1 : -1;                    // عكس الخصم = إرجاع، عكس الربح = سحب
    const j = crypto.randomUUID(), ref = `${provider}:rb:${b.txId}`;
    let after = Number((await getPlayerWallet(c, b.playerId, false)).available_balance);
    if (amt > 0) {
      after = await applyDelta(c, w.id, sign * amt, 0, { journalId: j, type: "ROLLBACK", referenceId: ref });
      await applyDelta(c, hid, -sign * amt, 0, { journalId: j, type: "ROLLBACK", referenceId: ref });
      if (orig.rows[0].round_id) {
        const col = isBet ? "total_bet" : "total_win";
        await c.query(`UPDATE game_rounds SET ${col} = GREATEST(${col} - $3, 0) WHERE provider=$1 AND round_id=$2`,
          [provider, orig.rows[0].round_id, amt]);
      }
    }
    await c.query(`UPDATE provider_tx SET status='ROLLED_BACK' WHERE provider=$1 AND tx_id=$2`, [provider, b.refTxId]);
    await emit(c, "wallet.updated", { userId: b.playerId, balance: after });
    return after;
  });
}

const pBase = { playerId: z.string().uuid(), txId: z.string().min(1).max(100) };
const BetBody = z.object({ ...pBase, roundId: z.string().min(1).max(100), amount: z.number().int().nonnegative() });
const RbBody = z.object({ ...pBase, refTxId: z.string().min(1).max(100) });

function providerRoutes(redis: Redis) {
  const router = Router();

  // المزوّد يتوقع 200 مع رمز خطأ في الجسم عند الأخطاء التجارية
  const wrap = (fn: (req: Request) => Promise<object>): RequestHandler => async (req, res) => {
    try {
      verifySignature(req);
      res.json({ status: "OK", ...(await fn(req)) });
    } catch (e: any) {
      if (e instanceof z.ZodError) return void res.json({ status: "ERROR", code: "BAD_REQUEST" });
      if (e instanceof HttpError) {
        if (e.status === 401) return void res.status(401).json({ status: "ERROR", code: "UNAUTHORIZED" });
        const code = e.status === 422 ? "INSUFFICIENT_FUNDS" : e.status === 404 ? "PLAYER_NOT_FOUND" : e.status === 423 ? "PLAYER_BLOCKED" : "ERROR";
        return void res.json({ status: "ERROR", code });
      }
      console.error(e);
      res.status(500).json({ status: "ERROR", code: "INTERNAL" });   // المزوّد سيعيد المحاولة/يرسل Rollback
    }
  };

  router.post("/:provider/authenticate", wrap(async (req) => {
    const { token } = z.object({ token: z.string().min(1).max(200) }).parse(req.body);
    const userId = await redis.get(`gs:${token}`);
    if (!userId) throw new HttpError(404, "invalid session");
    const w = await getPlayerWallet(pool, userId, true);
    return { playerId: userId, balance: Number(w.available_balance), currency: w.currency };
  }));

  router.post("/:provider/balance", wrap(async (req) => {
    const w = await getPlayerWallet(pool, z.string().uuid().parse(req.body?.playerId), false);
    return { balance: Number(w.available_balance), currency: w.currency };
  }));

  router.post("/:provider/bet", wrap(async (req) =>
    ({ balance: await providerBet(req.params.provider, BetBody.parse(req.body)), currency: CURRENCY })));

  router.post("/:provider/win", wrap(async (req) =>
    ({ balance: await providerWin(req.params.provider, BetBody.parse(req.body)), currency: CURRENCY })));

  router.post("/:provider/rollback", wrap(async (req) =>
    ({ balance: await providerRollback(req.params.provider, RbBody.parse(req.body)), currency: CURRENCY })));

  return router;
}

function gameRoutes(redis: Redis, requireAuth: RequestHandler) {
  const router = Router();
  // يُنشئ توكن جلسة لعبة يُمرَّر للمزوّد عند إطلاق اللعبة
  router.post("/session", requireAuth, async (req, res, next) => {
    try { res.json({ token: await createGameSession(redis, (req as any).user.id) }); } catch (e) { next(e); }
  });
  return router;
}

/* =====================================================================
 * 6) الرياضة: استيعاب الأسعار Kafka -> Redis
 *    { marketId, eventId, seq, status, live, selections: { "sel1": 2500 } }  (2.50 => 2500)
 * ===================================================================== */
const LUA_SET_MARKET = `
local cur = tonumber(redis.call('HGET', KEYS[1], 'seq') or '-1')
if tonumber(ARGV[1]) <= cur then return 0 end
redis.call('HSET', KEYS[1], 'seq', ARGV[1], 'status', ARGV[2], 'live', ARGV[3], 'event', ARGV[4], 'sel', ARGV[5])
return 1`;

const OddsMsg = z.object({
  marketId: z.string().min(1).max(200), eventId: z.string().min(1).max(200), seq: z.number().int(),
  status: z.enum(["OPEN", "SUSPENDED", "CLOSED", "SETTLED"]),
  live: z.boolean(),
  selections: z.record(z.string(), z.number().int().min(1001)),
});

async function runOddsConsumer(kafka: Kafka, redis: Redis): Promise<Consumer> {
  const consumer = kafka.consumer({ groupId: "odds-ingest" });
  await consumer.connect();
  await consumer.subscribe({ topic: "odds.updates" });
  await consumer.run({
    partitionsConsumedConcurrently: 4,
    eachMessage: async ({ message }) => {
      let json: unknown;
      try { json = JSON.parse(message.value?.toString() ?? ""); }
      catch { console.error("odds: invalid JSON (send to DLQ in production)"); return; }
      const m = OddsMsg.safeParse(json);
      if (!m.success) return;
      const d = m.data;
      const applied = await redis.eval(LUA_SET_MARKET, 1, `market:${d.marketId}`,
        d.seq, d.status, d.live ? "1" : "0", d.eventId, JSON.stringify(d.selections));
      if (applied === 1) {
        await redis.publish(`odds:${d.marketId}`, JSON.stringify(d));
        // سجل تدقيق غير حرج؛ الشرط seq يمنع كتابة حالة قديمة فوق أحدث
        pool.query(
          `INSERT INTO markets(id,event_id,status,live,seq) VALUES ($1,$2,$3,$4,$5)
           ON CONFLICT (id) DO UPDATE SET status=$3, live=$4, seq=$5, updated_at=now() WHERE markets.seq < $5`,
          [d.marketId, d.eventId, d.status, d.live, d.seq]).catch(console.error);
      }
    },
  });
  return consumer;
}

/* ---------------- قبول الرهان ---------------- */
type PricePolicy = "NONE" | "TOLERANCE" | "ANY";

async function readMarket(redis: Redis, marketId: string) {
  const m = await redis.hgetall(`market:${marketId}`);
  if (!m.status) throw new HttpError(404, "MARKET_NOT_FOUND");
  return { status: m.status, live: m.live === "1", odds: JSON.parse(m.sel) as Record<string, number> };
}

function checkMarketAndPrice(m: Awaited<ReturnType<typeof readMarket>>, selectionId: string, accepted: number, policy: PricePolicy) {
  if (m.status !== "OPEN") throw new HttpError(409, "MARKET_SUSPENDED");
  const current = m.odds[selectionId];
  if (!current) throw new HttpError(409, "SELECTION_UNAVAILABLE");
  if (current >= accepted) return current;
  if (policy === "ANY") return current;
  if (policy === "TOLERANCE" && (accepted - current) / accepted <= 0.05) return current;
  throw new HttpError(409, "PRICE_CHANGED");
}

const PlaceBody = z.object({
  marketId: z.string().min(1).max(200), selectionId: z.string().min(1).max(200),
  stake: z.number().int().min(MIN_STAKE).max(MAX_STAKE),            // بالمليم
  acceptedOddsMilli: z.number().int().min(1001),
  priceChange: z.enum(["NONE", "TOLERANCE", "ANY"]).default("NONE"),
});

async function placeSportsBet(redis: Redis, user: { id: string }, input: z.infer<typeof PlaceBody>, idemKey: string) {
  // طلب مكرر؟ أعد نفس الرهان فوراً (دون انتظار تأخير المباشر)
  const dup = await pool.query(
    `SELECT id, odds_milli, stake, status FROM bets WHERE user_id=$1 AND idempotency_key=$2`, [user.id, idemKey]);
  if (dup.rows[0]) return { id: dup.rows[0].id, oddsMilli: dup.rows[0].odds_milli, stake: Number(dup.rows[0].stake), status: dup.rows[0].status, replayed: true };

  let m = await readMarket(redis, input.marketId);
  checkMarketAndPrice(m, input.selectionId, input.acceptedOddsMilli, input.priceChange);

  // تأخير الرهان المباشر ثم إعادة التحقق (قد يُعلَّق السوق بسبب هدف/بطاقة)
  if (m.live && env.LIVE_BET_DELAY_MS > 0) { await sleep(env.LIVE_BET_DELAY_MS); m = await readMarket(redis, input.marketId); }
  const oddsMilli = checkMarketAndPrice(m, input.selectionId, input.acceptedOddsMilli, input.priceChange);

  return inTx(async (c) => {
    const w = await getPlayerWallet(c, user.id, true);
    await lockWallets(c, [w.id], { requireActive: true });

    const ins = await c.query(
      `INSERT INTO bets(user_id, wallet_id, market_id, selection_id, stake, odds_milli, idempotency_key)
       VALUES ($1,$2,$3,$4,$5,$6,$7) ON CONFLICT (user_id, idempotency_key) DO NOTHING RETURNING id`,
      [user.id, w.id, input.marketId, input.selectionId, input.stake, oddsMilli, idemKey]);
    if (ins.rowCount === 0) {
      const ex = await c.query(`SELECT id, odds_milli, stake, status FROM bets WHERE user_id=$1 AND idempotency_key=$2`, [user.id, idemKey]);
      return { id: ex.rows[0].id, oddsMilli: ex.rows[0].odds_milli, stake: Number(ex.rows[0].stake), status: ex.rows[0].status, replayed: true };
    }
    const betId = ins.rows[0].id as string;

    // نقل المبلغ من available إلى locked (Escrow) — يفشل بـ 422 إن لم يكف الرصيد
    const after = await applyDelta(c, w.id, -input.stake, +input.stake,
      { journalId: crypto.randomUUID(), type: "BET_LOCK", referenceId: betId });
    await emit(c, "bet.placed", { betId, userId: user.id, marketId: input.marketId });
    await emit(c, "wallet.updated", { userId: user.id, balance: after });
    return { id: betId, oddsMilli, stake: input.stake, status: "OPEN", balance: after, balanceTnd: tnd(after) };
  });
}

/* =====================================================================
 * 7) التسوية
 * ===================================================================== */
type Outcome = "WIN" | "LOSS" | "VOID" | "HALF_WIN" | "HALF_LOSS";

function payoutFor(outcome: Outcome, stake: bigint, oddsMilli: bigint): bigint {
  const half = stake / 2n;
  switch (outcome) {
    case "WIN":       return (stake * oddsMilli) / 1000n;
    case "LOSS":      return 0n;
    case "VOID":      return stake;
    case "HALF_WIN":  return (half * oddsMilli) / 1000n + (stake - half);
    case "HALF_LOSS": return stake - half;
  }
}

/** تسوية رهان داخل معاملة قائمة (الأقفال أُخذت مسبقاً). أول تسوية: تحرير escrow. إعادة تسوية: الفرق فقط */
async function settleOne(
  c: PoolClient, hid: string, bet: any, outcome: string, newPayout: bigint,
  newStatus: "SETTLED" | "CASHED_OUT", version: number
) {
  const stake = Number(bet.stake), payout = Number(newPayout), j = crypto.randomUUID();
  let balance = 0;

  if (bet.status === "OPEN") {
    balance = await applyDelta(c, bet.wallet_id, +payout, -stake, { journalId: j, type: "BET_SETTLE", referenceId: bet.id });
    await applyDelta(c, hid, stake - payout, 0, { journalId: j, type: "BET_SETTLE", referenceId: bet.id });
  } else {
    const delta = payout - Number(bet.payout ?? 0);
    if (delta === 0) {
      await c.query(`UPDATE bets SET settle_version=$2 WHERE id=$1`, [bet.id, version]);
      return;
    }
    await c.query("SAVEPOINT resettle");
    try {
      const ref = `${bet.id}:v${version}`;
      balance = await applyDelta(c, bet.wallet_id, delta, 0, { journalId: j, type: "BET_RESETTLE", referenceId: ref });
      await applyDelta(c, hid, -delta, 0, { journalId: j, type: "BET_RESETTLE", referenceId: ref });
      await c.query("RELEASE SAVEPOINT resettle");
    } catch (e) {
      // اللاعب صرف الرصيد وتصحيح النتيجة يتطلب خصماً أكبر من المتاح => مراجعة يدوية بدل رصيد سالب
      await c.query("ROLLBACK TO SAVEPOINT resettle");
      if (e instanceof HttpError && e.status === 422) {
        await c.query(`UPDATE bets SET status='NEEDS_REVIEW', settle_version=$2 WHERE id=$1`, [bet.id, version]);
        await emit(c, "bet.needs_review", { betId: bet.id, userId: bet.user_id, delta });
        return;
      }
      throw e;
    }
  }
  await c.query(
    `UPDATE bets SET status=$2, outcome=$3, payout=$4, settle_version=$5, settled_at=now() WHERE id=$1`,
    [bet.id, newStatus, outcome, payout, version]);
  await emit(c, "bet.settled", { betId: bet.id, userId: bet.user_id, outcome, payout, balance });
  await emit(c, "wallet.updated", { userId: bet.user_id, balance });
}

/** دفعة (حتى 500 رهان) = معاملة واحدة، قابلة للاستئناف عبر settle_version */
async function settleBatch(marketId: string, version: number, outcomes: Record<string, Outcome>, allVoid: boolean) {
  return inTx(async (c) => {
    const { rows: bets } = await c.query(
      `SELECT id, user_id, wallet_id, selection_id, stake, odds_milli, status, payout
       FROM bets WHERE market_id=$1 AND settle_version < $2 AND status IN ('OPEN','SETTLED')
       ORDER BY id LIMIT 500 FOR UPDATE SKIP LOCKED`, [marketId, version]);
    if (bets.length === 0) return 0;

    const hid = await houseId(c);
    await lockWallets(c, [...bets.map((b) => b.wallet_id), hid]);

    for (const b of bets) {
      let outcome: Outcome;
      if (allVoid) outcome = "VOID";
      else {
        const o = outcomes[b.selection_id];
        if (!o) throw new Error(`result for market ${marketId} lacks selection ${b.selection_id}`);
        outcome = o;
      }
      await settleOne(c, hid, b, outcome, payoutFor(outcome, BigInt(b.stake), BigInt(b.odds_milli)), "SETTLED", version);
    }
    return bets.length;
  });
}

/** نتيجة السوق: يجب أن تذكر كل الخيارات صراحةً (أو void=true). لا افتراض "خسارة" للمفقود */
const ResultMsg = z.object({
  sourceEventId: z.string().min(1), marketId: z.string().min(1), version: z.number().int().min(1),
  void: z.boolean().default(false),
  outcomes: z.record(z.string(), z.enum(["WIN", "LOSS", "VOID", "HALF_WIN", "HALF_LOSS"])).default({}),
}).refine((m) => m.void || Object.keys(m.outcomes).length > 0, "outcomes required unless void=true");

async function handleResult(redis: Redis, raw: unknown) {
  const parsed = ResultMsg.safeParse(raw);
  if (!parsed.success) { console.error("results: invalid message (DLQ)", parsed.error.issues); return; }
  const msg = parsed.data;

  await pool.query(
    `INSERT INTO market_results(source_event_id, market_id, version, payload) VALUES ($1,$2,$3,$4)
     ON CONFLICT (source_event_id) DO NOTHING`, [msg.sourceEventId, msg.marketId, msg.version, JSON.stringify(msg)]);
  const r = await pool.query(`SELECT status FROM market_results WHERE source_event_id=$1`, [msg.sourceEventId]);
  if (r.rows[0].status !== "PENDING") return;                       // DONE / FAILED: لا تعالج ثانية

  if (!msg.void) {
    const { rows } = await pool.query(
      `SELECT DISTINCT selection_id FROM bets WHERE market_id=$1 AND settle_version < $2 AND status IN ('OPEN','SETTLED')`,
      [msg.marketId, msg.version]);
    const missing = rows.map((x) => x.selection_id as string).filter((s) => !(s in msg.outcomes));
    if (missing.length > 0) {
      await pool.query(`UPDATE market_results SET status='FAILED' WHERE source_event_id=$1`, [msg.sourceEventId]);
      console.error(`results: market ${msg.marketId} message lacks selections`, missing);
      return;
    }
  }

  for (let attempt = 0; ; attempt++) {
    const n = await settleBatch(msg.marketId, msg.version, msg.outcomes as Record<string, Outcome>, msg.void);
    if (n > 0) { attempt = 0; continue; }
    // 0 صفوف قد تعني أن الباقي مقفول (مثلاً cash-out جارٍ): لا نعلّم DONE قبل التأكد
    const left = await pool.query(
      `SELECT 1 FROM bets WHERE market_id=$1 AND settle_version < $2 AND status IN ('OPEN','SETTLED') LIMIT 1`,
      [msg.marketId, msg.version]);
    if (left.rowCount === 0) break;
    if (attempt >= 50) throw new Error(`settlement of ${msg.marketId} blocked by locked bets`);   // Kafka يعيد التسليم
    await sleep(200);
  }

  await pool.query(`UPDATE market_results SET status='DONE' WHERE source_event_id=$1`, [msg.sourceEventId]);
  await pool.query(`UPDATE markets SET status='SETTLED', updated_at=now() WHERE id=$1`, [msg.marketId]);
  await redis.hset(`market:${msg.marketId}`, "status", "SETTLED");   // أوقف الرهان/الـ cash-out على السوق المُسوّى
}

async function runResultsConsumer(kafka: Kafka, redis: Redis): Promise<Consumer> {
  const consumer = kafka.consumer({ groupId: "settlement" });
  await consumer.connect();
  await consumer.subscribe({ topic: "results.events" });
  await consumer.run({
    eachMessage: async ({ message }) => {
      let json: unknown;
      try { json = JSON.parse(message.value?.toString() ?? ""); }
      catch { console.error("results: invalid JSON (DLQ)"); return; }
      await handleResult(redis, json);       // استثناء => إعادة تسليم (آمن لأن المعالجة idempotent)
    },
  });
  return consumer;
}

/* ---------------- Cash-Out ---------------- */
async function cashOutOffer(redis: Redis, bet: any): Promise<bigint> {
  const m = await redis.hgetall(`market:${bet.market_id}`);
  if (m.status !== "OPEN") throw new HttpError(409, "MARKET_SUSPENDED");
  const current = JSON.parse(m.sel)[bet.selection_id];
  if (!current) throw new HttpError(409, "SELECTION_UNAVAILABLE");
  // العرض = stake × (سعر الرهان / السعر الحالي) × 95%
  return (BigInt(bet.stake) * BigInt(bet.odds_milli) * 950n) / (BigInt(current) * 1000n);
}

async function getCashoutQuote(redis: Redis, userId: string, betId: string) {
  const { rows } = await pool.query(
    `SELECT id, market_id, selection_id, stake, odds_milli, status FROM bets WHERE id=$1 AND user_id=$2`, [betId, userId]);
  if (!rows[0] || rows[0].status !== "OPEN") throw new HttpError(409, "BET_NOT_OPEN");
  const offer = Number(await cashOutOffer(redis, rows[0]));
  return { betId, offer, offerTnd: tnd(offer), currency: CURRENCY };
}

async function cashOut(redis: Redis, userId: string, betId: string, expectedOffer: number) {
  return inTx(async (c) => {
    const { rows } = await c.query(
      `SELECT id, user_id, wallet_id, market_id, selection_id, stake, odds_milli, status, payout
       FROM bets WHERE id=$1 AND user_id=$2 FOR UPDATE`, [betId, userId]);
    const bet = rows[0];
    if (!bet || bet.status !== "OPEN") throw new HttpError(409, "BET_NOT_OPEN");

    const offer = await cashOutOffer(redis, bet);
    const expected = BigInt(expectedOffer);
    if (offer * 100n < expected * 99n) throw new HttpError(409, "OFFER_CHANGED");    // العرض نقص عمّا رآه اللاعب
    const payout = offer < expected ? offer : expected;                               // لا ندفع أكثر مما عُرض عليه

    const hid = await houseId(c);
    await lockWallets(c, [bet.wallet_id, hid], { requireActive: true });
    await settleOne(c, hid, bet, "CASHOUT", payout, "CASHED_OUT", 0);
    return { betId, payout: Number(payout), payoutTnd: tnd(payout), currency: CURRENCY };
  });
}

function sportsRoutes(redis: Redis, requireAuth: RequestHandler) {
  const router = Router();

  router.post("/", requireAuth, async (req, res, next) => {
    try {
      const idemKey = req.header("Idempotency-Key");
      if (!idemKey || idemKey.length > 100) throw new HttpError(400, "Idempotency-Key header required (<=100 chars)");
      res.status(201).json(await placeSportsBet(redis, (req as any).user, PlaceBody.parse(req.body), idemKey));
    } catch (e) { next(e); }
  });

  router.get("/", requireAuth, async (req, res, next) => {
    try {
      const { rows } = await pool.query(
        `SELECT id, market_id, selection_id, stake, odds_milli, status, outcome, payout, placed_at, settled_at
         FROM bets WHERE user_id=$1 ORDER BY placed_at DESC LIMIT 50`, [(req as any).user.id]);
      res.json(rows.map((r) => ({
        ...r, stake: Number(r.stake), stakeTnd: tnd(r.stake),
        payout: r.payout === null ? null : Number(r.payout), payoutTnd: r.payout === null ? null : tnd(r.payout),
      })));
    } catch (e) { next(e); }
  });

  router.get("/:id/cashout-offer", requireAuth, async (req, res, next) => {
    try { res.json(await getCashoutQuote(redis, (req as any).user.id, uuidParam.parse(req.params.id))); }
    catch (e) { next(e); }
  });

  router.post("/:id/cashout", requireAuth, async (req, res, next) => {
    try {
      const { expectedOffer } = z.object({ expectedOffer: z.number().int().positive() }).parse(req.body);
      res.json(await cashOut(redis, (req as any).user.id, uuidParam.parse(req.params.id), expectedOffer));
    } catch (e) { next(e); }
  });

  return router;
}

/* ---------------- ناشر Outbox (at-least-once) ---------------- */
const lifecycle = { stopping: false };

async function runOutboxPublisher(producer: Producer | undefined, redis: Redis) {
  while (!lifecycle.stopping) {
    let n = 0;
    try {
      n = await inTx(async (c) => {
        const { rows } = await c.query(
          `SELECT id, topic, payload FROM outbox WHERE published_at IS NULL
           ORDER BY id LIMIT 100 FOR UPDATE SKIP LOCKED`);
        for (const r of rows) {
          if (producer) await producer.send({ topic: r.topic, messages: [{ key: String(r.payload.userId ?? r.id), value: JSON.stringify(r.payload) }] });
          if (r.topic === "wallet.updated")
            await redis.publish(`balance:${r.payload.userId}`, JSON.stringify({ type: "balance", balance: r.payload.balance, balanceTnd: tnd(r.payload.balance), currency: CURRENCY }));
          if (r.topic === "bet.settled")
            await redis.publish(`balance:${r.payload.userId}`, JSON.stringify({ type: "bet.settled", ...r.payload }));
        }
        if (rows.length) await c.query(`UPDATE outbox SET published_at=now() WHERE id = ANY($1::bigint[])`, [rows.map((r) => r.id)]);
        return rows.length;
      });
    } catch (e) { console.error("outbox", e); await sleep(1000); }
    if (n === 0) await sleep(300);
  }
}

/* =====================================================================
 * 8) الكازينو المباشر
 * ===================================================================== */
const ROUND_STATES = ["CREATED", "OPEN_FOR_BETS", "BETS_CLOSED", "DEALING", "RESULT_CONFIRMED", "VOIDED"] as const;
type RoundState = typeof ROUND_STATES[number];
const NEXT: Record<RoundState, RoundState[]> = {
  CREATED: ["OPEN_FOR_BETS", "VOIDED"],
  OPEN_FOR_BETS: ["BETS_CLOSED", "VOIDED"],
  BETS_CLOSED: ["DEALING", "VOIDED"],
  DEALING: ["RESULT_CONFIRMED", "VOIDED"],
  RESULT_CONFIRMED: [], VOIDED: [],
};

/** انتقال ذرّي. RESULT_CONFIRMED و VOIDED ممنوعان هنا (لهما مسار خاص يدفع/يسترد الأموال) */
async function transition(redis: Redis, roundId: string, from: RoundState, to: RoundState, bettingSeconds = 20) {
  if (to === "RESULT_CONFIRMED" || to === "VOIDED") throw new HttpError(400, "Use the /result or /void endpoint");
  if (!NEXT[from]?.includes(to)) throw new HttpError(409, `Illegal transition ${from} -> ${to}`);
  const r = await pool.query(
    `UPDATE live_rounds SET status=$3::text, updated_at=now(),
       closes_at = CASE WHEN $3::text = 'OPEN_FOR_BETS' THEN now() + make_interval(secs => $4) ELSE closes_at END
     WHERE id=$1 AND status=$2 RETURNING table_id, closes_at`, [roundId, from, to, bettingSeconds]);
  if (r.rowCount === 0) throw new HttpError(409, "Round state changed");
  await redis.publish(`table:${r.rows[0].table_id}`,
    JSON.stringify({ type: "round.state", roundId, state: to, closesAt: r.rows[0].closes_at }));
}

async function createRound(tableId: string) {
  const r = await pool.query(`INSERT INTO live_rounds(table_id) VALUES ($1) RETURNING id`, [tableId]);
  return r.rows[0].id as string;
}

const LiveBetBody = z.object({
  roundId: z.string().uuid(),
  betType: z.enum(["RED", "BLACK", "NUMBER", "EVEN", "ODD", "LOW", "HIGH", "D1", "D2", "D3", "C1", "C2", "C3"]),   // روليت أوروبي كامل
  pick: z.string().regex(/^(\d|[12]\d|3[0-6])$/).optional(),        // 0..36 فقط
  amount: z.number().int().min(LIVE_MIN).max(LIVE_MAX),             // بالمليم
}).refine((b) => b.betType !== "NUMBER" || b.pick !== undefined, "pick required for NUMBER");

/** FOR SHARE على الجولة يمنع إغلاق النافذة أثناء قبول الرهان. ترتيب الأقفال: الجولة ثم المحافظ */
async function placeLiveBet(userId: string, body: z.infer<typeof LiveBetBody>, idemKey: string) {
  return inTx(async (c) => {
    const rd = await c.query(`SELECT status, closes_at FROM live_rounds WHERE id=$1 FOR SHARE`, [body.roundId]);
    if (!rd.rows[0]) throw new HttpError(404, "Round not found");
    if (rd.rows[0].status !== "OPEN_FOR_BETS" || !rd.rows[0].closes_at || new Date(rd.rows[0].closes_at) < new Date())
      throw new HttpError(409, "BETS_CLOSED");

    const w = await getPlayerWallet(c, userId, true);
    const hid = await houseId(c);
    await lockWallets(c, [w.id, hid], { requireActive: true });

    const ins = await c.query(
      `INSERT INTO live_bets(round_id, user_id, wallet_id, bet_type, pick, amount, idempotency_key)
       VALUES ($1,$2,$3,$4,$5,$6,$7) ON CONFLICT (user_id, idempotency_key) DO NOTHING RETURNING id`,
      [body.roundId, userId, w.id, body.betType, body.pick ?? null, body.amount, idemKey]);
    if (ins.rowCount === 0) {
      const ex = await c.query(`SELECT id FROM live_bets WHERE user_id=$1 AND idempotency_key=$2`, [userId, idemKey]);
      return { betId: ex.rows[0].id, replayed: true };
    }

    const j = crypto.randomUUID(), ref = ins.rows[0].id as string;
    const after = await applyDelta(c, w.id, -body.amount, 0, { journalId: j, type: "LIVE_BET", referenceId: ref });
    await applyDelta(c, hid, +body.amount, 0, { journalId: j, type: "LIVE_BET", referenceId: ref });
    await emit(c, "wallet.updated", { userId, balance: after });
    return { betId: ref, balance: after, balanceTnd: tnd(after) };
  });
}

const RED = new Set([1,3,5,7,9,12,14,16,18,19,21,23,25,27,30,32,34,36]);

/** مضاعف الدفع الإجمالي (الرهان + الربح): ألوان وزوجي/فردي و1-18/19-36 = 2×، دزينات وأعمدة = 3×، رقم مباشر = 36× */
function rouletteMultiplier(type: string, pick: string | null, n: number): bigint {
  if (type === "NUMBER") return pick !== null && Number(pick) === n ? 36n : 0n;
  if (n === 0) return 0n;                                   // الصفر يخسر كل الرهانات الخارجية
  const red = RED.has(n);
  switch (type) {
    case "RED":   return red ? 2n : 0n;
    case "BLACK": return !red ? 2n : 0n;
    case "EVEN":  return n % 2 === 0 ? 2n : 0n;
    case "ODD":   return n % 2 === 1 ? 2n : 0n;
    case "LOW":   return n <= 18 ? 2n : 0n;
    case "HIGH":  return n >= 19 ? 2n : 0n;
    case "D1":    return n <= 12 ? 3n : 0n;
    case "D2":    return n >= 13 && n <= 24 ? 3n : 0n;
    case "D3":    return n >= 25 ? 3n : 0n;
    case "C1":    return n % 3 === 1 ? 3n : 0n;
    case "C2":    return n % 3 === 2 ? 3n : 0n;
    case "C3":    return n % 3 === 0 ? 3n : 0n;
    default:      return 0n;
  }
}

/** إجمالي ما يُدفع للاعب (الرهان + الربح) */
function roulettePayout(bet: { bet_type: string; pick: string | null; amount: string }, n: number): bigint {
  return BigInt(bet.amount) * rouletteMultiplier(bet.bet_type, bet.pick, n);
}

async function confirmResult(redis: Redis, roundId: string, winningNumber: number) {
  const tableId = await inTx(async (c) => {
    const r = await c.query(
      `UPDATE live_rounds SET status='RESULT_CONFIRMED', result=$2, updated_at=now()
       WHERE id=$1 AND status='DEALING' RETURNING table_id`, [roundId, JSON.stringify({ number: winningNumber })]);
    if (r.rowCount === 0) throw new HttpError(409, "Round not in DEALING");

    const { rows: bets } = await c.query(
      `SELECT id, user_id, wallet_id, bet_type, pick, amount FROM live_bets WHERE round_id=$1 AND status='OPEN' FOR UPDATE`, [roundId]);
    const hid = await houseId(c);
    await lockWallets(c, [...bets.map((b) => b.wallet_id), hid]);

    for (const b of bets) {
      const payout = roulettePayout(b, winningNumber);
      if (payout > 0n) {
        const j = crypto.randomUUID();
        const bal = await applyDelta(c, b.wallet_id, Number(payout), 0, { journalId: j, type: "LIVE_WIN", referenceId: b.id });
        await applyDelta(c, hid, -Number(payout), 0, { journalId: j, type: "LIVE_WIN", referenceId: b.id });
        await emit(c, "wallet.updated", { userId: b.user_id, balance: bal });
      }
      await c.query(`UPDATE live_bets SET status=$2, payout=$3 WHERE id=$1`, [b.id, payout > 0n ? "WON" : "LOST", Number(payout)]);
    }
    return r.rows[0].table_id as string;
  });
  await redis.publish(`table:${tableId}`, JSON.stringify({ type: "round.result", roundId, number: winningNumber }));
}

/** إلغاء الجولة (سوء توزيع): استرداد كل الرهانات المفتوحة ذرّياً */
async function voidRound(redis: Redis, roundId: string) {
  const tableId = await inTx(async (c) => {
    const r = await c.query(
      `UPDATE live_rounds SET status='VOIDED', updated_at=now()
       WHERE id=$1 AND status NOT IN ('RESULT_CONFIRMED','VOIDED') RETURNING table_id`, [roundId]);
    if (r.rowCount === 0) return null;                                // سبق إلغاؤها/تسويتها
    const { rows: bets } = await c.query(
      `SELECT id, user_id, wallet_id, amount FROM live_bets WHERE round_id=$1 AND status='OPEN' FOR UPDATE`, [roundId]);
    const hid = await houseId(c);
    await lockWallets(c, [...bets.map((b) => b.wallet_id), hid]);
    for (const b of bets) {
      const j = crypto.randomUUID();
      const bal = await applyDelta(c, b.wallet_id, Number(b.amount), 0, { journalId: j, type: "LIVE_REFUND", referenceId: b.id });
      await applyDelta(c, hid, -Number(b.amount), 0, { journalId: j, type: "LIVE_REFUND", referenceId: b.id });
      await c.query(`UPDATE live_bets SET status='REFUNDED', payout=amount WHERE id=$1`, [b.id]);
      await emit(c, "wallet.updated", { userId: b.user_id, balance: bal });
    }
    return r.rows[0].table_id as string;
  });
  if (tableId) await redis.publish(`table:${tableId}`, JSON.stringify({ type: "round.voided", roundId }));
}

/** نوم متقطع يستجيب لإيقاف الخادم بسرعة */
async function nap(ms: number) {
  const end = Date.now() + ms;
  while (!lifecycle.stopping && Date.now() < end) await sleep(Math.min(250, Math.max(1, end - Date.now())));
}

/** يلغي (ويسترد) أي جولة عالقة على الطاولة من تشغيل سابق أو خطأ أثناء الدورة */
async function voidStaleRounds(redis: Redis, tableId: string) {
  const { rows } = await pool.query(
    `SELECT id FROM live_rounds WHERE table_id=$1 AND status NOT IN ('RESULT_CONFIRMED','VOIDED')`, [tableId]);
  for (const r of rows) await voidRound(redis, r.id);
}

/** روليت أوروبي تلقائي: فتح الرهانات -> إغلاق -> توزيع -> رقم عشوائي آمن (crypto) -> تسوية. نسخة واحدة لكل طاولة (قفل Advisory) */
async function runAutoRoulette(redis: Redis, tableId: string) {
  if (!/^[\w:.\-]{1,100}$/.test(tableId)) { console.error("auto-roulette: invalid table id", tableId); return; }
  const lc = await pool.connect();
  try {
    while (!lifecycle.stopping) {
      const { rows } = await lc.query(`SELECT pg_try_advisory_lock(hashtext($1)) AS ok`, [`auto-roulette:${tableId}`]);
      if (rows[0].ok) break;
      await nap(10_000);
    }
    if (lifecycle.stopping) return;
    await voidStaleRounds(redis, tableId);
    console.log(`✔ auto-roulette started on table "${tableId}" (${env.AUTO_BET_SECONDS}s betting)`);

    while (!lifecycle.stopping) {
      try {
        const roundId = await createRound(tableId);
        await transition(redis, roundId, "CREATED", "OPEN_FOR_BETS", env.AUTO_BET_SECONDS);
        await nap(env.AUTO_BET_SECONDS * 1000 + 500);
        if (lifecycle.stopping) break;
        await transition(redis, roundId, "OPEN_FOR_BETS", "BETS_CLOSED");
        await nap(1500);
        if (lifecycle.stopping) break;
        await transition(redis, roundId, "BETS_CLOSED", "DEALING");
        await nap(5000);
        if (lifecycle.stopping) break;
        await confirmResult(redis, roundId, crypto.randomInt(0, 37));   // 0..36 بتوزيع منتظم
        await nap(env.AUTO_PAUSE_SECONDS * 1000);
      } catch (e) {
        console.error("auto-roulette cycle failed", e);
        await voidStaleRounds(redis, tableId).catch(console.error);
        await nap(3000);
      }
    }
  } finally {
    await voidStaleRounds(redis, tableId).catch(() => {});
    await lc.query(`SELECT pg_advisory_unlock_all()`).catch(() => {});
    lc.release();
  }
}

function liveRoutes(redis: Redis, requireAuth: RequestHandler, requireAdmin: RequestHandler[]) {
  const router = Router();

  // آخر جولة على الطاولة (ليعرف اللاعب/المدير roundId عند الانضمام)
  router.get("/tables/:tableId/current", requireAuth, async (req, res, next) => {
    try {
      const tableId = z.string().regex(/^[\w:.\-]{1,100}$/).parse(req.params.tableId);
      const { rows } = await pool.query(
        `SELECT id, status, closes_at, result FROM live_rounds WHERE table_id=$1 ORDER BY created_at DESC LIMIT 1`, [tableId]);
      const r = rows[0];
      const hist = await pool.query(
        `SELECT result FROM live_rounds WHERE table_id=$1 AND status='RESULT_CONFIRMED' ORDER BY created_at DESC LIMIT 12`, [tableId]);
      res.json({
        round: r ? { id: r.id, status: r.status, closesAt: r.closes_at, result: r.result } : null,
        recent: hist.rows.map((x) => x.result?.number).filter((n) => typeof n === "number"),
      });
    } catch (e) { next(e); }
  });

  router.post("/bets", requireAuth, async (req, res, next) => {
    try {
      const k = req.header("Idempotency-Key");
      if (!k || k.length > 100) throw new HttpError(400, "Idempotency-Key header required (<=100 chars)");
      res.status(201).json(await placeLiveBet((req as any).user.id, LiveBetBody.parse(req.body), k));
    } catch (e) { next(e); }
  });

  // أوامر المشغّل/الموزّع
  router.post("/admin/rounds", requireAdmin, async (req, res, next) => {
    try { res.status(201).json({ roundId: await createRound(z.string().min(1).max(100).parse(req.body.tableId)) }); }
    catch (e) { next(e); }
  });
  router.post("/admin/rounds/:id/transition", requireAdmin, async (req, res, next) => {
    try {
      const b = z.object({
        from: z.enum(ROUND_STATES), to: z.enum(ROUND_STATES),
        bettingSeconds: z.number().int().min(5).max(300).optional(),
      }).parse(req.body);
      await transition(redis, uuidParam.parse(req.params.id), b.from, b.to, b.bettingSeconds);
      res.sendStatus(204);
    } catch (e) { next(e); }
  });
  router.post("/admin/rounds/:id/result", requireAdmin, async (req, res, next) => {
    try {
      await confirmResult(redis, uuidParam.parse(req.params.id), z.number().int().min(0).max(36).parse(req.body.number));
      res.sendStatus(204);
    } catch (e) { next(e); }
  });
  router.post("/admin/rounds/:id/void", requireAdmin, async (req, res, next) => {
    try { await voidRound(redis, uuidParam.parse(req.params.id)); res.sendStatus(204); } catch (e) { next(e); }
  });
  return router;
}

/* =====================================================================
 * 9) WebSocket Gateway: حالة الطاولة + الأسعار + الرصيد لحظياً
 *    العميل: {type:"auth", token} ثم {type:"subscribe", channel:"table:<id>" | "odds:<marketId>"}
 *    الرصيد يُدفع تلقائياً من balance:<userId>
 * ===================================================================== */
function startGateway(server: http.Server, redisSub: Redis, redis: Redis) {
  const wss = new WebSocketServer({
    server, path: "/ws", maxPayload: 4096,
    verifyClient: (info: { origin?: string }) => !info.origin || ORIGINS.includes(info.origin),
  });
  type Meta = { userId?: string; alive: boolean; channels: Set<string> };
  const byChannel = new Map<string, Set<WebSocket>>();
  const meta = new WeakMap<WebSocket, Meta>();

  const join = (ch: string, ws: WebSocket) => {
    if (!byChannel.has(ch)) byChannel.set(ch, new Set());
    byChannel.get(ch)!.add(ws);
    meta.get(ws)?.channels.add(ch);
  };

  redisSub.psubscribe("table:*", "odds:*", "balance:*").catch(console.error);
  redisSub.on("pmessage", (_p, channel, message) => {
    byChannel.get(channel)?.forEach((ws) => ws.readyState === WebSocket.OPEN && ws.send(message));
  });

  wss.on("connection", (ws) => {
    meta.set(ws, { alive: true, channels: new Set() });
    const authTimer = setTimeout(() => !meta.get(ws)?.userId && ws.close(4401, "auth timeout"), 5000);
    ws.on("pong", () => { const s = meta.get(ws); if (s) s.alive = true; });
    ws.on("error", () => ws.terminate());

    ws.on("message", async (raw) => {
      try {
        const m = JSON.parse(raw.toString());
        const st = meta.get(ws)!;
        if (m.type === "auth" && typeof m.token === "string") {
          const p: any = jwt.verify(m.token, env.JWT_ACCESS_SECRET, { algorithms: ["HS256"] });
          if (await redis.get(`bl:${p.jti}`)) throw new Error("revoked");
          const u = await pool.query(`SELECT status FROM users WHERE id=$1`, [p.sub]);
          if (u.rows[0]?.status !== "ACTIVE") throw new Error("inactive");
          st.userId = p.sub;
          join(`balance:${p.sub}`, ws);                 // الرصيد الخاص بالمستخدم فقط
          clearTimeout(authTimer);
          ws.send(JSON.stringify({ type: "auth.ok" }));
        } else if (m.type === "subscribe" && st.userId && typeof m.channel === "string") {
          // قنوات عامة فقط (معرّفات المزوّدين تحوي : و .)، وبسقف لعدد الاشتراكات
          if (/^(table|odds):[\w:.\-]{1,100}$/.test(m.channel) && st.channels.size < 50) join(m.channel, ws);
        }
      } catch { ws.close(4401, "unauthorized"); }
    });

    ws.on("close", () => {
      clearTimeout(authTimer);
      for (const ch of meta.get(ws)?.channels ?? []) {
        const s = byChannel.get(ch);
        s?.delete(ws);
        if (s && s.size === 0) byChannel.delete(ch);
      }
    });
  });

  // نبضات: أغلق الاتصالات الميتة
  const hb = setInterval(() => wss.clients.forEach((ws) => {
    const st = meta.get(ws);
    if (!st || !st.alive) return ws.terminate();
    st.alive = false; ws.ping();
  }), 30_000);
  hb.unref();
  wss.on("close", () => clearInterval(hb));
  return wss;
}

/* =====================================================================
 * 10) معالج الأخطاء + التجميع + التشغيل
 * ===================================================================== */
function errorHandler(err: any, _req: Request, res: Response, _next: NextFunction) {
  if (err instanceof z.ZodError) return void res.status(400).json({ errors: err.issues });
  if (err instanceof HttpError) return void res.status(err.status).json({ message: err.message });
  if (err?.code === "22P02") return void res.status(400).json({ message: "Invalid identifier" });
  if (err?.code === "23505") return void res.status(409).json({ message: "Duplicate" });
  if (err?.expose && err.status >= 400 && err.status < 500) return void res.status(err.status).json({ message: err.message }); // JSON تالف...
  console.error(err);
  res.status(500).json({ message: "Internal error" });
}

/* =====================================================================
 * الواجهة (UI) تُقدَّم من نفس الخادم على /  — لا تحتاج استضافة منفصلة
 * ===================================================================== */
const UI_HTML = "<!doctype html>\n<html lang=\"ar\" dir=\"rtl\">\n<head>\n<meta charset=\"utf-8\">\n<meta name=\"viewport\" content=\"width=device-width, initial-scale=1, viewport-fit=cover\">\n<meta name=\"theme-color\" content=\"#0e1522\">\n<title>المحفظة</title>\n<link rel=\"icon\" href=\"data:,\">\n<link rel=\"stylesheet\" href=\"/ui.css\">\n</head>\n<body>\n<div id=\"app\"></div>\n<div id=\"toast\" aria-live=\"polite\"></div>\n<noscript>يلزم تفعيل JavaScript لاستخدام هذه الصفحة.</noscript>\n<script src=\"/ui.js\"></script>\n</body>\n</html>\n";
const UI_CSS = ":root{--bg:#f4f6fa;--card:#fff;--text:#14213d;--muted:#6b7a90;--line:#e3e8f0;--pri:#0b7a5b;--pri-t:#fff;--bad:#c0392b;--red:#c0392b;--black:#222;--green:#1e8e3e;--field:#f4f6fa}\n@media (prefers-color-scheme:dark){:root{--bg:#0e1522;--card:#17202f;--text:#e8eef7;--muted:#93a1b5;--line:#26334a;--pri:#19a974;--pri-t:#04130d;--bad:#ff7b6b;--field:#0e1522}}\n*{box-sizing:border-box}\nhtml,body{margin:0;background:var(--bg);color:var(--text);font-family:system-ui,-apple-system,\"Segoe UI\",Tahoma,Arial,sans-serif;font-size:16px;line-height:1.5}\n.center{min-height:100dvh;display:flex;align-items:center;justify-content:center;padding:16px}\n.shell{min-height:100dvh;padding-bottom:calc(68px + env(safe-area-inset-bottom,0px))}\n.top{position:sticky;top:0;z-index:5;display:flex;justify-content:space-between;align-items:center;padding:calc(10px + env(safe-area-inset-top,0px)) 14px 10px;background:var(--card);border-bottom:1px solid var(--line)}\n.brand{font-weight:700;font-size:18px}\n.bal b{font-size:18px;direction:ltr;unicode-bidi:embed}\n.content{max-width:720px;margin:0 auto;padding:12px}\n.tabs{position:fixed;bottom:0;left:0;right:0;z-index:6;display:flex;background:var(--card);border-top:1px solid var(--line);padding-bottom:env(safe-area-inset-bottom,0px)}\n.tab{flex:1;padding:14px 4px;border:0;background:none;color:var(--muted);font-size:15px;font-family:inherit;cursor:pointer}\n.tab.on{color:var(--pri);font-weight:700;box-shadow:inset 0 -3px 0 var(--pri)}\n.card{background:var(--card);border:1px solid var(--line);border-radius:14px;padding:14px;margin-bottom:12px}\n.card h1,.card h2{margin:0 0 8px}\n.login{width:100%;max-width:380px}\n.muted{color:var(--muted)}.small{font-size:13px}.hide{display:none}\ninput,select{width:100%;padding:12px;margin:6px 0;border:1px solid var(--line);border-radius:10px;background:var(--field);color:var(--text);font-size:16px;font-family:inherit}\ninput:focus{outline:2px solid var(--pri);outline-offset:0}\n.btn{display:inline-block;padding:12px 16px;margin:6px 4px 6px 0;border:1px solid var(--line);border-radius:10px;background:var(--card);color:var(--text);font-size:16px;font-family:inherit;cursor:pointer}\n.btn.primary{background:var(--pri);color:var(--pri-t);border-color:var(--pri);font-weight:700}\n.btn.danger{color:var(--bad);border-color:var(--bad)}\n.btn:disabled{opacity:.45;cursor:not-allowed}\n.login .btn{width:100%}\n.row{display:flex;justify-content:space-between;align-items:center;width:100%;padding:12px;margin:0 0 8px;border:1px solid var(--line);border-radius:12px;background:var(--card);color:var(--text);font-family:inherit;font-size:16px;text-align:inherit;cursor:pointer}\n.badge{display:inline-block;margin-inline-start:8px;padding:1px 8px;border-radius:99px;font-size:12px}\n.badge.ok{background:rgba(30,142,62,.15);color:var(--green)}.badge.off{background:rgba(192,57,43,.15);color:var(--bad)}\n.kv{display:flex;justify-content:space-between;padding:6px 0;border-bottom:1px dashed var(--line)}\n.tx{display:flex;justify-content:space-between;align-items:center;padding:8px 0;border-bottom:1px solid var(--line)}\n.amt{font-weight:700;direction:ltr}.amt.in{color:var(--green)}.amt.out{color:var(--bad)}\n.creds{border:2px solid var(--pri);background:rgba(25,169,116,.08)}\n.creds code{display:block;direction:ltr;font-size:20px;font-weight:700;padding:6px 0;word-break:break-all}\n.grid{display:grid;grid-template-columns:repeat(3,1fr);gap:8px}\n.chip{padding:12px 4px;border:2px solid var(--line);border-radius:10px;background:var(--card);color:var(--text);font-family:inherit;font-size:16px;cursor:pointer}\n.chip.on{border-color:var(--pri);box-shadow:0 0 0 2px var(--pri) inset}\n.chip.red{color:var(--red)}\n.round{text-align:center;padding:8px 0}\n.state{font-size:20px;font-weight:700}\n.s-OPEN_FOR_BETS{color:var(--green)}.s-VOIDED{color:var(--bad)}\n.count{font-size:32px;font-weight:700;margin:6px 0}\n.num{display:inline-block;min-width:72px;padding:10px 16px;margin-top:8px;border-radius:50%;font-size:34px;font-weight:700;color:#fff}\n.num.red{background:var(--red)}.num.black{background:var(--black)}.num.green{background:var(--green)}\n#toast{position:fixed;top:calc(8px + env(safe-area-inset-top,0px));left:8px;right:8px;z-index:50;pointer-events:none}\n.toast{max-width:520px;margin:6px auto;padding:12px 14px;border-radius:12px;background:var(--pri);color:var(--pri-t);font-weight:600;box-shadow:0 4px 18px rgba(0,0,0,.25)}\n.toast.bad{background:var(--bad);color:#fff}\n\n.hist{display:flex;gap:6px;justify-content:center;flex-wrap:wrap;margin-top:12px}\n.mini{width:30px;height:30px;line-height:30px;border-radius:50%;color:#fff;font-size:14px;font-weight:700;text-align:center}\n.mini.red{background:var(--red)}.mini.black{background:var(--black)}.mini.green{background:var(--green)}\n\n.bal{text-align:center;line-height:1.2}.bal .cur{font-size:12px}\n.chips{display:flex;flex-wrap:wrap;gap:8px;justify-content:center;margin:12px 0}\n.coin{width:56px;height:56px;border-radius:50%;border:3px dashed rgba(255,255,255,.75);color:#fff;font-size:16px;font-weight:700;font-family:inherit;cursor:pointer;box-shadow:0 2px 6px rgba(0,0,0,.3)}\n.coin:active{transform:scale(.94)}\n.c200{background:#7f8c8d}.c1000{background:#2980b9}.c2000{background:#8e44ad}.c5000{background:#c0392b}.c10000{background:#d35400}.c20000{background:#16a085}.c50000{background:#2c3e50}\n.stakebar{display:flex;align-items:center;justify-content:space-between;gap:8px;margin:8px 0}\n.stake{font-size:26px;font-weight:700}\n\n.brandbox{display:flex;align-items:center;gap:8px}\n.lang{padding:6px 10px;font-size:13px;margin:0}\n.wide{width:100%;margin:8px 0}\n.center-t{text-align:center;margin-top:6px}\n.count{width:64px;height:64px;line-height:56px;margin:8px auto;border:5px solid var(--green);border-radius:50%;font-size:28px}\n.board{display:grid;grid-template-columns:1fr 1fr;gap:10px;margin:6px 0 10px}\n.tile{position:relative;border:0;border-radius:14px;padding:18px 8px;color:#fff;font-family:inherit;font-size:20px;font-weight:700;text-align:center;cursor:pointer;box-shadow:inset 0 0 0 3px rgba(255,255,255,.35)}\n.tile small{display:block;margin-top:4px;font-size:12px;font-weight:600;opacity:.9;letter-spacing:.5px}\n.tile.red{background:linear-gradient(160deg,#d64545,#8e1f1f)}\n.tile.black{background:linear-gradient(160deg,#3b3f4a,#15171c)}\n.tile:disabled,.nbtn:disabled{opacity:.55;cursor:not-allowed}\n.nums{display:grid;grid-template-columns:repeat(6,1fr);gap:6px;margin:8px 0}\n.nums .zero{grid-column:1/-1}\n.nbtn{position:relative;border:0;border-radius:10px;padding:11px 0;color:#fff;font-family:inherit;font-size:16px;font-weight:700;cursor:pointer;box-shadow:inset 0 0 0 2px rgba(255,255,255,.3)}\n.nbtn.red{background:#b83a3a}.nbtn.black{background:#2a2d35}.nbtn.green{background:#1e8e3e}\n.badge2{position:absolute;top:-7px;inset-inline-end:-4px;min-width:22px;height:22px;padding:0 5px;line-height:22px;border-radius:11px;background:#f1c40f;color:#222;font-size:12px;font-weight:700}\n.badge2.pend{outline:2px dashed #fff}\n.rail{display:flex;gap:8px;flex-wrap:wrap;justify-content:center;margin:10px 0}\n.ctl{display:flex;align-items:center;justify-content:space-between;gap:6px;margin:12px 0 6px}\n.lblbox{display:flex;align-items:center;gap:6px}\n.lbl{font-size:12px;color:var(--muted);text-transform:uppercase}\n.ic{width:46px;height:46px;border-radius:50%;border:1px solid var(--line);background:var(--card);color:var(--text);font-size:22px;font-family:inherit;cursor:pointer}\n.ic:disabled{opacity:.4;cursor:not-allowed}\n.chipbtn{width:62px;height:62px;border-radius:50%;border:4px dashed rgba(255,255,255,.8);color:#fff;font-size:16px;font-weight:700;font-family:inherit;cursor:pointer;box-shadow:0 2px 8px rgba(0,0,0,.35)}\n.foot{display:flex;justify-content:space-between;gap:8px;margin-top:12px;font-size:15px}\n.foot b{font-weight:700}.gold{color:#e0a800}.foot-r{text-align:end}\n.overlay{position:fixed;inset:0;z-index:40;display:flex;align-items:flex-end;background:rgba(0,0,0,.55)}\n.sheet{width:100%;max-width:560px;max-height:85dvh;overflow:auto;margin:0 auto;padding:16px 16px calc(16px + env(safe-area-inset-bottom,0px));border-radius:18px 18px 0 0;background:var(--card);color:var(--text)}\n\n.hist{display:flex;gap:3px;justify-content:center;margin:6px 0 10px;direction:ltr}\n.mini{flex:1;max-width:44px;width:auto;height:28px;line-height:28px;border-radius:4px;font-size:14px}\n.wheelbox{max-width:340px;margin:6px auto}\n.wheel{width:100%;height:auto;display:block}\n.rtable{display:grid;grid-template-columns:34px 34px 1fr 1fr 1fr;grid-template-rows:40px repeat(12,40px) 34px;gap:2px;direction:ltr;margin:6px 0;padding:3px;border-radius:10px;background:#0a1a33}\n.rc,.rb{position:relative;display:flex;align-items:center;justify-content:center;padding:0;border:0;border-radius:4px;color:#fff;font-family:inherit;font-size:18px;font-weight:700;cursor:pointer}\n.rc.red{background:#b83a3a}.rc.black{background:#16181f}.rc.green{background:#1e8e3e}\n.rb{background:#10243f;border:1px solid #2b4268}\n.rb.col{font-size:15px}\n.rb.redd{color:#e53935;font-size:24px}\n.rb.blkd{background:#c9d1dc;color:#111;font-size:24px}\n.rc:disabled,.rb:disabled{opacity:.55;cursor:not-allowed}\n.vt{writing-mode:vertical-rl;transform:rotate(180deg);font-size:13px;letter-spacing:1px;white-space:nowrap}\n";
const UI_JS = "(function () {\n  \"use strict\";\n  var API = \"/api/v1\";\n\n  /* ---------- اللغة (عربي / Français) ---------- */\n  var LANG = \"ar\";\n  try { LANG = localStorage.getItem(\"lang\") === \"fr\" ? \"fr\" : \"ar\"; } catch (e) { /* تجاهل */ }\n  function t(ar, fr) { return LANG === \"fr\" ? fr : ar; }\n  function setLang(l) { try { localStorage.setItem(\"lang\", l); } catch (e) { /* تجاهل */ } location.reload(); }\n  document.documentElement.lang = LANG;\n  document.documentElement.dir = LANG === \"fr\" ? \"ltr\" : \"rtl\";\n  document.title = t(\"المحفظة\", \"Portefeuille\");\n\n  var MIN_BET = 200, MAX_BET = 500000;                 // بالمليم\n  var CHIPS = [200, 1000, 2000, 5000, 10000, 20000, 50000];\n  var S = {\n    token: null, role: null, me: null, ws: null, wsAuthed: false, joined: null, tableId: \"roulette-1\",\n    round: null, tab: null, timers: {}, recent: [], myBets: null, lastBets: null,\n    pend: {}, stack: [], chip: 200, sync: null, landing: null, pendingBal: null\n  };\n  var refreshing = null;\n\n  /* ---------- أدوات ---------- */\n  function $(s, r) { return (r || document).querySelector(s); }\n  function el(tag, attrs, kids) {\n    var n = document.createElement(tag);\n    if (attrs) {\n      Object.keys(attrs).forEach(function (k) {\n        var v = attrs[k];\n        if (k === \"class\") n.className = v;\n        else if (k === \"text\") n.textContent = v;\n        else if (k.slice(0, 2) === \"on\") n.addEventListener(k.slice(2), v);\n        else if (v !== false && v != null) n.setAttribute(k, v);\n      });\n    }\n    (kids || []).forEach(function (c) {\n      if (c == null) return;\n      n.appendChild(typeof c === \"string\" ? document.createTextNode(c) : c);\n    });\n    return n;\n  }\n  function uuid() {\n    if (window.crypto && crypto.randomUUID) return crypto.randomUUID();\n    return Date.now().toString(16) + \"-\" + Math.random().toString(16).slice(2) + \"-\" + Math.random().toString(16).slice(2);\n  }\n  function isAdmin() { return S.role === \"ADMIN\" || S.role === \"SUPER_ADMIN\"; }\n  function fmtDate(v) { try { return new Date(v).toLocaleString(LANG === \"fr\" ? \"fr-FR\" : \"ar-TN-u-nu-latn\"); } catch (e) { return String(v); } }\n  function dinar(m) { return (Number(m) / 1000).toFixed(3); }\n  function money(m) {                                   // 0 ، 0.20 ، 1 ، 12.500\n    m = Number(m);\n    if (m % 1000 === 0) return String(m / 1000);\n    return m % 10 === 0 ? (m / 1000).toFixed(2) : (m / 1000).toFixed(3);\n  }\n  function toast(msg, bad) {\n    var n = el(\"div\", { class: \"toast\" + (bad ? \" bad\" : \"\"), text: msg });\n    $(\"#toast\").appendChild(n);\n    setTimeout(function () { n.remove(); }, 4500);\n  }\n  function kv(k, v) { return el(\"div\", { class: \"kv\" }, [el(\"span\", { class: \"muted\", text: k }), el(\"b\", { text: v, dir: \"ltr\" })]); }\n  function copyText(x) {\n    if (navigator.clipboard && navigator.clipboard.writeText) {\n      navigator.clipboard.writeText(x).then(function () { toast(t(\"تم النسخ\", \"Copié\")); }, function () { toast(t(\"انسخ النص يدوياً\", \"Copiez le texte manuellement\"), true); });\n    } else toast(t(\"انسخ النص يدوياً\", \"Copiez le texte manuellement\"), true);\n  }\n  function langBtn() {\n    return el(\"button\", { class: \"btn lang\", type: \"button\", text: LANG === \"fr\" ? \"العربية\" : \"Français\", onclick: function () { setLang(LANG === \"fr\" ? \"ar\" : \"fr\"); } });\n  }\n\n  var ERR = {\n    \"Insufficient balance\": t(\"الرصيد غير كافٍ\", \"Solde insuffisant\"),\n    \"Account blocked\": t(\"الحساب موقوف\", \"Compte suspendu\"),\n    \"Wallet frozen\": t(\"المحفظة مجمّدة\", \"Portefeuille gelé\"),\n    \"BETS_CLOSED\": t(\"الرهانات مغلقة الآن\", \"Les mises sont closes\"),\n    \"Round not found\": t(\"الجولة غير موجودة\", \"Manche introuvable\"),\n    \"Round state changed\": t(\"تغيّرت حالة الجولة، حدّث الصفحة\", \"L'état de la manche a changé, actualisez\"),\n    \"Round not in DEALING\": t(\"الجولة ليست في مرحلة التوزيع\", \"La manche n'est pas en phase de tirage\"),\n    \"Player not found\": t(\"اللاعب غير موجود\", \"Joueur introuvable\"),\n    \"Wallet not found\": t(\"المحفظة غير موجودة\", \"Portefeuille introuvable\"),\n    \"Duplicate\": t(\"عملية مكررة (المرجع مستخدم من قبل)\", \"Opération en double (référence déjà utilisée)\"),\n    \"Idempotency-Key reused with different payload\": t(\"مفتاح العملية مستخدم لطلب مختلف\", \"Clé d'opération déjà utilisée pour une autre requête\"),\n    \"بيانات الدخول غير صحيحة\": t(\"بيانات الدخول غير صحيحة\", \"Identifiants incorrects\"),\n    \"كلمة السر الحالية غير صحيحة\": t(\"كلمة السر الحالية غير صحيحة\", \"Mot de passe actuel incorrect\")\n  };\n  function errMsg(status, d) {\n    if (status === 429) return t(\"محاولات كثيرة، انتظر قليلاً ثم أعد المحاولة\", \"Trop de tentatives, patientez puis réessayez\");\n    if (d && d.errors && d.errors.length) {\n      return d.errors.map(function (i) { return (i.path && i.path.length ? i.path.join(\".\") + \": \" : \"\") + i.message; }).join(\" | \");\n    }\n    var m = d && d.message ? d.message : \"\";\n    if (ERR[m]) return ERR[m];\n    if (status === 403) return t(\"ليست لديك صلاحية لهذا الإجراء\", \"Vous n'avez pas l'autorisation\");\n    return m || (t(\"خطأ \", \"Erreur \") + status);\n  }\n\n  /* ---------- الاتصال بالـ API ---------- */\n  function refresh() {\n    if (!refreshing) {\n      refreshing = (async function () {\n        try {\n          var res = await fetch(API + \"/auth/refresh\", { method: \"POST\", credentials: \"same-origin\" });\n          if (res.status === 401) return false;\n          if (!res.ok) return null;\n          var d = await res.json();\n          S.token = d.accessToken; S.role = d.role;\n          return true;\n        } catch (e) { return null; }\n      })().then(function (r) { refreshing = null; return r; });\n    }\n    return refreshing;\n  }\n\n  async function api(method, path, body, opts) {\n    opts = opts || {};\n    var headers = {};\n    if (body !== undefined) headers[\"Content-Type\"] = \"application/json\";\n    if (S.token) headers[\"Authorization\"] = \"Bearer \" + S.token;\n    if (opts.idem) headers[\"Idempotency-Key\"] = opts.idem;\n    var res;\n    try {\n      res = await fetch(API + path, { method: method, headers: headers, credentials: \"same-origin\", body: body !== undefined ? JSON.stringify(body) : undefined });\n    } catch (e) { throw new Error(t(\"تعذّر الاتصال بالخادم\", \"Connexion au serveur impossible\")); }\n    var text = await res.text();\n    var data = null;\n    if (text) { try { data = JSON.parse(text); } catch (e) { data = { message: text }; } }\n    var authFail = res.status === 401 && (!data || data.message === \"Unauthorized\");\n    if (authFail && !opts.noRetry) {\n      var ok = await refresh();\n      if (ok) return api(method, path, body, { idem: opts.idem, noRetry: true });\n      if (ok === false) { logoutLocal(); throw new Error(t(\"انتهت الجلسة، سجّل الدخول من جديد\", \"Session expirée, reconnectez-vous\")); }\n      throw new Error(t(\"تعذّر الاتصال بالخادم\", \"Connexion au serveur impossible\"));\n    }\n    if (!res.ok) throw new Error(errMsg(res.status, data));\n    return data;\n  }\n\n  /* ---------- WebSocket ---------- */\n  function closeWs() {\n    var w = S.ws; S.ws = null; S.wsAuthed = false;\n    if (w) { try { w.onclose = null; w.close(); } catch (e) { /* تجاهل */ } }\n  }\n  function wsSubscribe(id) {\n    if (S.ws && S.wsAuthed && S.ws.readyState === 1) S.ws.send(JSON.stringify({ type: \"subscribe\", channel: \"table:\" + id }));\n  }\n  function connectWs() {\n    closeWs();\n    if (!S.token) return;\n    var proto = location.protocol === \"https:\" ? \"wss:\" : \"ws:\";\n    var ws = new WebSocket(proto + \"//\" + location.host + \"/ws\");\n    S.ws = ws;\n    ws.onopen = function () { ws.send(JSON.stringify({ type: \"auth\", token: S.token })); };\n    ws.onmessage = function (ev) { var m; try { m = JSON.parse(ev.data); } catch (e) { return; } onWs(m); };\n    ws.onclose = function (ev) {\n      if (S.ws !== ws) return;\n      S.ws = null; S.wsAuthed = false;\n      setTimeout(async function () {\n        if (!S.token) return;\n        if (ev.code === 4401) { var ok = await refresh(); if (ok === false) { logoutLocal(); return; } }\n        connectWs();\n      }, 3000);\n    };\n  }\n  function onWs(m) {\n    if (m.type === \"auth.ok\") { S.wsAuthed = true; if (S.joined) wsSubscribe(S.joined); }\n    else if (m.type === \"balance\") { setBalance(m.balance, m.balanceTnd); }\n    else if (S.joined && m.type === \"round.state\") {\n      forceLand();\n      if (!S.round || S.round.id !== m.roundId) { S.pend = {}; S.stack = []; }\n      S.round = { id: m.roundId, status: m.state, closesAt: m.closesAt, result: null };\n      if (m.state !== \"DEALING\") flushBal();\n      setIdle(); updateRoundUI();\n    } else if (S.joined && m.type === \"round.result\") {\n      if (W.g && W.g.isConnected !== false && S.round && S.round.id === m.roundId) { S.landing = { id: m.roundId, number: m.number }; startLanding(m.number); }\n      else finishResult(m.roundId, m.number);\n    } else if (S.joined && m.type === \"round.voided\") {\n      forceLand(); settleMyBets(m.roundId, null);\n      S.round = { id: m.roundId, status: \"VOIDED\", closesAt: null, result: null };\n      flushBal(); setIdle(); updateRoundUI();\n    }\n  }\n  function setBalance(raw, tnd) {\n    if (tnd == null) return;\n    if (S.landing || (S.round && S.round.status === \"DEALING\")) { S.pendingBal = [raw, tnd]; return; }   // لا نكشف النتيجة قبل انتهاء حركة العجلة\n    if (S.me) { S.me.availableBalanceTnd = tnd; if (raw != null) S.me.availableBalance = raw; }\n    var b = $(\"#bal\"); if (b) b.textContent = tnd;\n    var f = $(\"#fbal\"); if (f) f.textContent = money(raw != null ? raw : Math.round(Number(tnd) * 1000));\n  }\n\n  function flushBal() {\n    if (!S.pendingBal) return;\n    var pb = S.pendingBal; S.pendingBal = null; setBalance(pb[0], pb[1]);\n  }\n\n  /* ---------- الجلسة ---------- */\n  async function enterApp() {\n    S.me = await api(\"GET\", \"/auth/me\");\n    S.tab = isAdmin() ? \"players\" : \"casino\";\n    connectWs();\n    if (S.timers.ka) clearInterval(S.timers.ka);\n    S.timers.ka = setInterval(function () { if (S.token) refresh().then(function (r) { if (r === false) logoutLocal(); }); }, 12 * 60 * 1000);\n    render();\n  }\n  function logoutLocal() {\n    S.token = null; S.role = null; S.me = null; S.joined = null; S.round = null; S.pend = {}; S.stack = []; S.myBets = null; S.landing = null; S.pendingBal = null;\n    closeWs();\n    if (S.timers.ka) { clearInterval(S.timers.ka); S.timers.ka = null; }\n    render();\n  }\n  async function doLogout() { try { await api(\"POST\", \"/auth/logout\"); } catch (e) { /* تجاهل */ } logoutLocal(); }\n\n  /* ---------- العرض ---------- */\n  var root = $(\"#app\");\n  function render() {\n    S.sync = null;\n    forceLand(); W.g = null;\n    root.textContent = \"\";\n    root.appendChild(S.token && S.me ? shell() : loginView());\n  }\n\n  function loginView() {\n    var acc = el(\"input\", { type: \"text\", inputmode: \"numeric\", autocomplete: \"username\", placeholder: t(\"رقم الحساب\", \"Numéro de compte\"), required: \"\", maxlength: \"12\", dir: \"ltr\" });\n    var pw = el(\"input\", { type: \"password\", autocomplete: \"current-password\", placeholder: t(\"كلمة السر\", \"Mot de passe\"), required: \"\", dir: \"ltr\" });\n    var btn = el(\"button\", { class: \"btn primary\", type: \"submit\", text: t(\"دخول\", \"Connexion\") });\n    var form = el(\"form\", {\n      class: \"card login\",\n      onsubmit: async function (e) {\n        e.preventDefault();\n        btn.disabled = true;\n        try {\n          var d = await api(\"POST\", \"/auth/login\", { accountNumber: acc.value.trim(), password: pw.value });\n          S.token = d.accessToken; S.role = d.role;\n          await enterApp();\n        } catch (err) { toast(err.message, true); }\n        finally { btn.disabled = false; }\n      }\n    }, [el(\"h1\", { text: t(\"المحفظة\", \"Portefeuille\") }), el(\"p\", { class: \"muted\", text: t(\"سجّل الدخول برقم الحساب وكلمة السر\", \"Connectez-vous avec votre numéro de compte et votre mot de passe\") }), acc, pw, btn, langBtn()]);\n    return el(\"div\", { class: \"center\" }, [form]);\n  }\n\n  function shell() {\n    var tabs = isAdmin()\n      ? [[\"players\", t(\"اللاعبون\", \"Joueurs\")], [\"table\", t(\"الطاولة\", \"Table\")], [\"audit\", t(\"المطابقة\", \"Audit\")], [\"account\", t(\"حسابي\", \"Compte\")]]\n      : [[\"casino\", t(\"الألعاب\", \"Jeux\")], [\"history\", t(\"الحركات\", \"Opérations\")], [\"account\", t(\"حسابي\", \"Compte\")]];\n    var views = { players: playersView, table: tableView, audit: auditView, account: accountView, casino: casinoView, history: historyView };\n    var head = el(\"header\", { class: \"top\" }, [\n      el(\"div\", { class: \"brandbox\" }, [el(\"div\", { class: \"brand\", text: isAdmin() ? t(\"لوحة الإدارة\", \"Administration\") : t(\"المحفظة\", \"Portefeuille\") }), langBtn()]),\n      isAdmin() ? null : el(\"div\", { class: \"bal\" }, [\n        el(\"span\", { class: \"muted\", text: t(\"الرصيد \", \"Solde \") }), el(\"b\", { id: \"bal\", text: S.me.availableBalanceTnd }),\n        el(\"div\", { class: \"cur muted small\", text: t(\"العملة التونسية\", \"Monnaie tunisienne\") })\n      ])\n    ]);\n    var content = el(\"main\", { class: \"content\" }, [views[S.tab]()]);\n    var nav = el(\"nav\", { class: \"tabs\" }, tabs.map(function (x) {\n      return el(\"button\", { class: \"tab\" + (S.tab === x[0] ? \" on\" : \"\"), type: \"button\", text: x[1], onclick: function () { S.tab = x[0]; render(); } });\n    }));\n    return el(\"div\", { class: \"shell\" }, [head, content, nav]);\n  }\n\n  /* ----- حسابي ----- */\n  var ROLE = { PLAYER: t(\"لاعب\", \"Joueur\"), ADMIN: t(\"مدير\", \"Administrateur\"), SUPER_ADMIN: t(\"مدير عام\", \"Super administrateur\") };\n  function accountView() {\n    var cur = el(\"input\", { type: \"password\", autocomplete: \"current-password\", placeholder: t(\"كلمة السر الحالية\", \"Mot de passe actuel\"), required: \"\", dir: \"ltr\" });\n    var n1 = el(\"input\", { type: \"password\", autocomplete: \"new-password\", placeholder: t(\"كلمة السر الجديدة (8 أحرف فأكثر)\", \"Nouveau mot de passe (8 caractères min.)\"), required: \"\", minlength: \"8\", dir: \"ltr\" });\n    var n2 = el(\"input\", { type: \"password\", autocomplete: \"new-password\", placeholder: t(\"أعد كتابة كلمة السر الجديدة\", \"Répétez le nouveau mot de passe\"), required: \"\", minlength: \"8\", dir: \"ltr\" });\n    var form = el(\"form\", {\n      class: \"card\",\n      onsubmit: async function (e) {\n        e.preventDefault();\n        if (n1.value !== n2.value) return toast(t(\"كلمتا السر غير متطابقتين\", \"Les mots de passe ne correspondent pas\"), true);\n        if (n1.value === cur.value) return toast(t(\"الكلمة الجديدة يجب أن تختلف عن الحالية\", \"Le nouveau mot de passe doit être différent\"), true);\n        try {\n          await api(\"POST\", \"/auth/change-password\", { currentPassword: cur.value, newPassword: n1.value });\n          toast(t(\"تم تغيير كلمة السر، سجّل الدخول من جديد\", \"Mot de passe modifié, reconnectez-vous\"));\n          logoutLocal();\n        } catch (err) { toast(err.message, true); }\n      }\n    }, [el(\"h2\", { text: t(\"تغيير كلمة السر\", \"Changer le mot de passe\") }), cur, n1, n2, el(\"button\", { class: \"btn primary\", type: \"submit\", text: t(\"حفظ\", \"Enregistrer\") })]);\n    return el(\"div\", {}, [\n      el(\"div\", { class: \"card\" }, [el(\"h2\", { text: t(\"حسابي\", \"Mon compte\") }), kv(t(\"رقم الحساب\", \"N° de compte\"), S.me.accountNumber), kv(t(\"الدور\", \"Rôle\"), ROLE[S.me.role] || S.me.role), kv(t(\"العملة\", \"Devise\"), S.me.currency)]),\n      form,\n      el(\"button\", { class: \"btn danger\", type: \"button\", text: t(\"تسجيل الخروج\", \"Déconnexion\"), onclick: doLogout })\n    ]);\n  }\n\n  /* ----- الحركات (لاعب) ----- */\n  var TX = {\n    ADMIN_CREDIT: t(\"شحن من الإدارة\", \"Crédit administrateur\"), ADMIN_DEBIT: t(\"سحب من الإدارة\", \"Débit administrateur\"),\n    LIVE_BET: t(\"رهان مباشر\", \"Mise en direct\"), LIVE_WIN: t(\"ربح مباشر\", \"Gain en direct\"), LIVE_REFUND: t(\"استرداد رهان\", \"Remboursement de mise\"),\n    BET: t(\"رهان لعبة\", \"Mise de jeu\"), WIN: t(\"ربح لعبة\", \"Gain de jeu\"), ROLLBACK: t(\"إلغاء عملية\", \"Annulation\"),\n    BET_LOCK: t(\"رهان رياضي\", \"Pari sportif\"), BET_SETTLE: t(\"تسوية رهان\", \"Règlement du pari\"), BET_RESETTLE: t(\"إعادة تسوية رهان\", \"Nouveau règlement\")\n  };\n  function historyView() {\n    var title = t(\"آخر الحركات\", \"Dernières opérations\");\n    var box = el(\"div\", { class: \"card\" }, [el(\"h2\", { text: title }), el(\"p\", { class: \"muted\", text: t(\"جارٍ التحميل...\", \"Chargement...\") })]);\n    api(\"GET\", \"/auth/transactions\").then(function (rows) {\n      box.textContent = \"\";\n      box.appendChild(el(\"h2\", { text: title }));\n      if (!rows.length) box.appendChild(el(\"p\", { class: \"muted\", text: t(\"لا توجد حركات بعد\", \"Aucune opération pour le moment\") }));\n      rows.forEach(function (r) {\n        var inc = r.direction === \"IN\";\n        box.appendChild(el(\"div\", { class: \"tx\" }, [\n          el(\"div\", {}, [el(\"b\", { text: TX[r.type] || r.type }), el(\"div\", { class: \"muted small\", text: fmtDate(r.createdAt) })]),\n          el(\"div\", { class: \"amt \" + (inc ? \"in\" : \"out\"), text: (inc ? \"+\" : \"-\") + r.amountTnd })\n        ]));\n      });\n    }).catch(function (e) { toast(e.message, true); });\n    return box;\n  }\n\n  /* ----- الروليت (لاعب) ----- */\n  var STATE = {\n    CREATED: t(\"الجولة قيد التجهيز\", \"Manche en préparation\"), OPEN_FOR_BETS: t(\"الرهانات مفتوحة\", \"Les mises sont ouvertes\"),\n    BETS_CLOSED: t(\"أُغلقت الرهانات\", \"Mises closes\"), DEALING: t(\"جارٍ التوزيع\", \"Tirage en cours\"),\n    RESULT_CONFIRMED: t(\"ظهرت النتيجة\", \"Résultat\"), VOIDED: t(\"أُلغيت الجولة وأُعيدت الرهانات\", \"Manche annulée, mises remboursées\")\n  };\n  var RED = [1, 3, 5, 7, 9, 12, 14, 16, 18, 19, 21, 23, 25, 27, 30, 32, 34, 36];\n  function numColor(n) { return n === 0 ? \"green\" : (RED.indexOf(n) >= 0 ? \"red\" : \"black\"); }\n  var TABLE_RE = /^[\\w:.\\-]{1,100}$/;\n  var ORDER = [0, 32, 15, 19, 4, 21, 2, 25, 17, 34, 6, 27, 13, 36, 11, 30, 8, 23, 10, 5, 24, 16, 33, 1, 20, 14, 31, 9, 22, 18, 29, 7, 28, 12, 35, 3, 26];\n  var STEP = 360 / 37;\n\n  /** مضاعف الدفع الإجمالي (الرهان + الربح) لكل نوع رهان، مطابق لما في الخادم */\n  function winMult(key, n) {\n    if (key.charAt(0) === \"N\") return Number(key.slice(1)) === n ? 36 : 0;\n    if (n === 0) return 0;\n    switch (key) {\n      case \"RED\": return RED.indexOf(n) >= 0 ? 2 : 0;\n      case \"BLACK\": return RED.indexOf(n) < 0 ? 2 : 0;\n      case \"EVEN\": return n % 2 === 0 ? 2 : 0;\n      case \"ODD\": return n % 2 === 1 ? 2 : 0;\n      case \"LOW\": return n <= 18 ? 2 : 0;\n      case \"HIGH\": return n >= 19 ? 2 : 0;\n      case \"D1\": return n <= 12 ? 3 : 0;\n      case \"D2\": return n >= 13 && n <= 24 ? 3 : 0;\n      case \"D3\": return n >= 25 ? 3 : 0;\n      case \"C1\": return n % 3 === 1 ? 3 : 0;\n      case \"C2\": return n % 3 === 2 ? 3 : 0;\n      case \"C3\": return n % 3 === 0 ? 3 : 0;\n    }\n    return 0;\n  }\n  function keyOf(b) { return b.type === \"NUMBER\" ? \"N\" + b.pick : b.type; }\n  function placedByKey() {\n    var o = {};\n    if (S.myBets && S.round && S.myBets.roundId === S.round.id) S.myBets.bets.forEach(function (b) { var k = keyOf(b); o[k] = (o[k] || 0) + b.amount; });\n    return o;\n  }\n  function settleMyBets(roundId, n) {\n    var mb = S.myBets;\n    if (!mb || mb.roundId !== roundId || !mb.bets.length) return;\n    S.myBets = null;\n    var agg = {};\n    mb.bets.forEach(function (b) { var k = keyOf(b); agg[k] = (agg[k] || 0) + b.amount; });\n    S.lastBets = agg;\n    if (n === null) { toast(t(\"أُلغيت الجولة وأُعيدت رهاناتك\", \"Manche annulée, vos mises sont remboursées\")); return; }\n    var total = 0;\n    mb.bets.forEach(function (b) { total += b.amount * winMult(keyOf(b), n); });\n    if (total > 0) toast(t(\"ربحت \", \"Vous avez gagné \") + dinar(total) + \" TND 🎉\");\n    else toast(t(\"لم يحالفك الحظ هذه الجولة\", \"Pas de chance cette manche\"), true);\n  }\n  function isOpen() {\n    var r = S.round;\n    return !!(r && r.status === \"OPEN_FOR_BETS\" && (!r.closesAt || new Date(r.closesAt).getTime() > Date.now()));\n  }\n  function tickCount() {\n    var c = $(\"#count\");\n    if (c && S.round && S.round.closesAt) {\n      var s = Math.max(0, Math.ceil((new Date(S.round.closesAt).getTime() - Date.now()) / 1000));\n      c.textContent = String(s);\n    }\n    if (S.sync) S.sync();\n  }\n\n  /* ----- العجلة المتحركة (SVG) ----- */\n  var SVGNS = \"http://www.w3.org/2000/svg\";\n  var W = { angle: 0, ballAngle: 0, rb: 132, showBall: false, mode: \"idle\", t0: 0, a0: 0, a1: 0, dur: 4200, pendingNum: 0, g: null, ballG: null, ballC: null, pockets: [], hl: -1, last: 0, raf: 0 };\n  function sv(tag, attrs, kids) {\n    var n = document.createElementNS(SVGNS, tag);\n    Object.keys(attrs || {}).forEach(function (k) { n.setAttribute(k, String(attrs[k])); });\n    (kids || []).forEach(function (c) { n.appendChild(c); });\n    return n;\n  }\n  function polar(r, deg) { var a = deg * Math.PI / 180; return (150 + r * Math.sin(a)).toFixed(2) + \",\" + (150 - r * Math.cos(a)).toFixed(2); }\n  function buildWheel() {\n    var g = sv(\"g\", { transform: \"rotate(0 150 150)\" });\n    W.pockets = [];\n    ORDER.forEach(function (n, i) {\n      var a1 = (i - 0.5) * STEP, a2 = (i + 0.5) * STEP;\n      var path = sv(\"path\", {\n        d: \"M\" + polar(124, a1) + \" A124 124 0 0 1 \" + polar(124, a2) + \" L\" + polar(88, a2) + \" A88 88 0 0 0 \" + polar(88, a1) + \" Z\",\n        fill: n === 0 ? \"#1e8e3e\" : (RED.indexOf(n) >= 0 ? \"#b83a3a\" : \"#1d1f26\"), stroke: \"#d9b44a\", \"stroke-width\": \"0.8\"\n      });\n      g.appendChild(path); W.pockets.push(path);\n      var tx = sv(\"text\", { x: 150, y: 44, \"text-anchor\": \"middle\", \"dominant-baseline\": \"middle\", fill: \"#fff\", \"font-size\": 10, \"font-weight\": 700, transform: \"rotate(\" + (i * STEP).toFixed(3) + \" 150 150)\" });\n      tx.textContent = String(n);\n      g.appendChild(tx);\n    });\n    g.appendChild(sv(\"circle\", { cx: 150, cy: 150, r: 84, fill: \"#2b1608\", stroke: \"#c9a13b\", \"stroke-width\": 3 }));\n    [0, 90].forEach(function (a) {\n      g.appendChild(sv(\"line\", { x1: 150, y1: 70, x2: 150, y2: 230, stroke: \"#c9a13b\", \"stroke-width\": 3, transform: \"rotate(\" + a + \" 150 150)\" }));\n    });\n    g.appendChild(sv(\"circle\", { cx: 150, cy: 150, r: 22, fill: \"#c9a13b\", stroke: \"#7a5a12\", \"stroke-width\": 2 }));\n    g.appendChild(sv(\"circle\", { cx: 150, cy: 150, r: 8, fill: \"#7a5a12\" }));\n    var ballC = sv(\"circle\", { cx: 150, cy: 18, r: 5.5, fill: \"#f5f5f5\", stroke: \"#999\", \"stroke-width\": 0.6, opacity: 0 });\n    var ballG = sv(\"g\", { transform: \"rotate(0 150 150)\" }, [ballC]);\n    W.g = g; W.ballG = ballG; W.ballC = ballC;\n    return sv(\"svg\", { viewBox: \"0 0 300 300\", class: \"wheel\" }, [\n      sv(\"circle\", { cx: 150, cy: 150, r: 148, fill: \"#5a2d12\", stroke: \"#c9a13b\", \"stroke-width\": 3 }),\n      sv(\"circle\", { cx: 150, cy: 150, r: 134, fill: \"#1b0f07\" }),\n      g, ballG,\n      sv(\"polygon\", { points: \"141,1 159,1 150,21\", fill: \"#e0a800\", stroke: \"#7a5a12\", \"stroke-width\": 1 })\n    ]);\n  }\n  function applyWheel() {\n    if (!W.g) return;\n    W.g.setAttribute(\"transform\", \"rotate(\" + W.angle.toFixed(2) + \" 150 150)\");\n    W.ballG.setAttribute(\"transform\", \"rotate(\" + W.ballAngle.toFixed(2) + \" 150 150)\");\n    W.ballC.setAttribute(\"cy\", String(150 - W.rb));\n    W.ballC.setAttribute(\"opacity\", W.showBall ? \"1\" : \"0\");\n  }\n  function highlight(n) {\n    if (W.hl >= 0 && W.pockets[W.hl]) { W.pockets[W.hl].setAttribute(\"stroke\", \"#d9b44a\"); W.pockets[W.hl].setAttribute(\"stroke-width\", \"0.8\"); }\n    W.hl = n == null ? -1 : ORDER.indexOf(n);\n    if (W.hl >= 0 && W.pockets[W.hl]) { W.pockets[W.hl].setAttribute(\"stroke\", \"#ffe066\"); W.pockets[W.hl].setAttribute(\"stroke-width\", \"3\"); }\n  }\n  function setIdle() { W.mode = \"idle\"; W.showBall = false; highlight(null); }\n  function alignTo(n) {\n    W.angle = -ORDER.indexOf(n) * STEP; W.ballAngle = 0; W.rb = 108; W.showBall = true; W.mode = \"landed\";\n    highlight(n); applyWheel();\n  }\n  function startLanding(n) {\n    var i = ORDER.indexOf(n);\n    var delta = (((-i * STEP - W.angle) % 360) + 360) % 360;\n    W.a0 = W.angle; W.a1 = W.angle + 360 + delta;\n    W.t0 = (typeof performance !== \"undefined\" ? performance.now() : Date.now());\n    W.pendingNum = n; W.mode = \"landing\";\n  }\n  function finishResult(roundId, n) {\n    settleMyBets(roundId, n);\n    S.recent.unshift(n); S.recent = S.recent.slice(0, 12);\n    S.round = { id: roundId, status: \"RESULT_CONFIRMED\", closesAt: null, result: { number: n } };\n    flushBal();\n    updateRoundUI();\n  }\n  function forceLand() {\n    if (!S.landing) return;\n    var L = S.landing; S.landing = null;\n    alignTo(L.number); finishResult(L.id, L.number);\n  }\n  function landed() {\n    W.angle = ((W.a1 % 360) + 360) % 360; W.ballAngle = 0; W.rb = 108; W.showBall = true; W.mode = \"landed\";\n    highlight(W.pendingNum);\n    var L = S.landing; S.landing = null;\n    if (L) finishResult(L.id, L.number);\n  }\n  function wheelFrame(ts) {\n    W.raf = 0;\n    if (!W.g || W.g.isConnected === false) return;\n    var dt = Math.min(0.1, W.last ? (ts - W.last) / 1000 : 0); W.last = ts;\n    if (W.mode === \"landing\") {\n      var p = Math.min(1, (ts - W.t0) / W.dur), e = 1 - (1 - p) * (1 - p);\n      W.angle = W.a0 + (W.a1 - W.a0) * e;\n      W.ballAngle = -(1 - e) * 1080;\n      W.rb = 108 + 24 * (1 - e);\n      W.showBall = true;\n      if (p >= 1) landed();\n    } else if (W.mode === \"idle\") {\n      var st = S.round && S.round.status, fast = st === \"BETS_CLOSED\" || st === \"DEALING\";\n      W.angle += (fast ? 240 : 14) * dt;\n      W.showBall = fast;\n      if (fast) { W.ballAngle -= 360 * dt; W.rb = 132; }\n    }\n    applyWheel();\n    if (typeof requestAnimationFrame === \"function\") W.raf = requestAnimationFrame(wheelFrame);\n  }\n  function startWheelLoop() {\n    if (!W.raf && typeof requestAnimationFrame === \"function\") { W.last = 0; W.raf = requestAnimationFrame(wheelFrame); }\n  }\n\n  /* ----- حالة الجولة والتاريخ ----- */\n  function updateRoundUI() {\n    var hb = $(\"#hist\");\n    if (hb) {\n      hb.textContent = \"\";\n      S.recent.forEach(function (x) { hb.appendChild(el(\"div\", { class: \"mini \" + numColor(x), text: String(x), dir: \"ltr\" })); });\n    }\n    var box = $(\"#roundStatus\");\n    if (box) {\n      var r = S.round;\n      box.textContent = \"\";\n      if (!S.joined) box.appendChild(el(\"p\", { class: \"muted\", text: t(\"جارٍ الانضمام للطاولة...\", \"Connexion à la table...\") }));\n      else if (!r) box.appendChild(el(\"p\", { class: \"muted\", text: t(\"لا توجد جولة على هذه الطاولة بعد\", \"Aucune manche sur cette table pour le moment\") }));\n      else {\n        box.appendChild(el(\"div\", { class: \"state s-\" + r.status, text: STATE[r.status] || r.status }));\n        if (r.status === \"OPEN_FOR_BETS\" && r.closesAt) box.appendChild(el(\"div\", { class: \"count\", id: \"count\", dir: \"ltr\" }));\n        if (r.status === \"RESULT_CONFIRMED\" && r.result && r.result.number != null) {\n          box.appendChild(el(\"div\", { class: \"num \" + numColor(r.result.number), text: String(r.result.number), dir: \"ltr\" }));\n        }\n      }\n    }\n    tickCount();\n  }\n  async function joinTable(id) {\n    if (!TABLE_RE.test(id)) return toast(t(\"اسم الطاولة: أحرف إنجليزية وأرقام و - _ : . فقط\", \"Nom de table : lettres latines, chiffres et - _ : . uniquement\"), true);\n    try {\n      var d = await api(\"GET\", \"/live/tables/\" + encodeURIComponent(id) + \"/current\");\n      var changed = S.joined && S.joined !== id;\n      S.tableId = id; S.joined = id; S.round = d.round; S.recent = d.recent || [];\n      if (d.round && d.round.status === \"RESULT_CONFIRMED\" && d.round.result && W.g) alignTo(d.round.result.number); else if (W.g) setIdle();\n      if (changed) { S.pend = {}; S.stack = []; connectWs(); } else wsSubscribe(id);\n      updateRoundUI();\n    } catch (e) { toast(e.message, true); }\n  }\n\n  function openMenu() {\n    var tid = el(\"input\", { type: \"text\", value: S.tableId, dir: \"ltr\", maxlength: \"100\" });\n    var overlay;\n    function close() { overlay.remove(); }\n    var sheet = el(\"div\", { class: \"sheet\" }, [\n      el(\"h2\", { text: t(\"القائمة\", \"Menu\") }),\n      el(\"div\", { class: \"muted small\", text: t(\"اللغة\", \"Langue\") }),\n      el(\"div\", {}, [\n        el(\"button\", { class: \"btn\" + (LANG === \"ar\" ? \" primary\" : \"\"), type: \"button\", text: \"العربية\", onclick: function () { setLang(\"ar\"); } }),\n        el(\"button\", { class: \"btn\" + (LANG === \"fr\" ? \" primary\" : \"\"), type: \"button\", text: \"Français\", onclick: function () { setLang(\"fr\"); } })\n      ]),\n      el(\"div\", { class: \"muted small\", text: t(\"الطاولة\", \"Table\") }), tid,\n      el(\"button\", { class: \"btn\", type: \"button\", text: t(\"انضمام\", \"Rejoindre\"), onclick: function () { close(); joinTable(tid.value.trim()); } }),\n      el(\"h2\", { text: t(\"قواعد اللعبة\", \"Règles du jeu\") }),\n      el(\"p\", { class: \"small\", text: t(\"أحمر، أسود، زوجي، فردي، 1-18، 19-36: تدفع 1× (يعود رهانك مع ربح مثله).\", \"Rouge, noir, pair, impair, 1-18, 19-36 : paient 1× (mise rendue + gain égal).\") }),\n      el(\"p\", { class: \"small\", text: t(\"الدزينات (1-12، 13-24، 25-36) والأعمدة 2:1: تدفع 2×.\", \"Douzaines (1-12, 13-24, 25-36) et colonnes 2:1 : paient 2×.\") }),\n      el(\"p\", { class: \"small\", text: t(\"رقم مباشر: يدفع 35×.\", \"Plein : paie 35×.\") }),\n      el(\"p\", { class: \"small\", text: t(\"الصفر يخسر كل الرهانات ما عدا رهان الرقم 0.\", \"Le zéro fait perdre toutes les mises sauf celle sur le 0.\") }),\n      el(\"p\", { class: \"small\", dir: \"ltr\", text: \"TND \" + money(MIN_BET) + \" – \" + money(MAX_BET) }),\n      el(\"button\", { class: \"btn primary\", type: \"button\", text: t(\"إغلاق\", \"Fermer\"), onclick: close })\n    ]);\n    overlay = el(\"div\", { class: \"overlay\", onclick: function (e) { if (e.target === overlay) close(); } }, [sheet]);\n    document.body.appendChild(overlay);\n  }\n\n  function casinoView() {\n    var tiles = {};                                       // key -> {btn, badge}\n    function cell(key, cls, content) {\n      var badge = el(\"span\", { class: \"badge2 hide\", text: \"\" });\n      var btn = el(\"button\", { type: \"button\", class: cls, onclick: function () { addChip(key); } }, [content, badge]);\n      tiles[key] = { btn: btn, badge: badge };\n      return btn;\n    }\n    function area(n, r1, c1, r2, c2) { n.style.gridArea = r1 + \" / \" + c1 + \" / \" + r2 + \" / \" + c2; return n; }\n    function vt(s) { return el(\"span\", { class: \"vt\", text: s }); }\n\n    /* طاولة الرهان كما في الصورة: 0 بالأعلى، 12 صفاً × 3 أعمدة، الرهانات الخارجية يساراً، و2:1 بالأسفل */\n    var grid = el(\"div\", { class: \"rtable\", dir: \"ltr\" });\n    grid.appendChild(area(cell(\"N0\", \"rc green\", \"0\"), 1, 3, 2, 6));\n    for (var n = 1; n <= 36; n++) {\n      var row = Math.ceil(n / 3) + 1, col = ((n - 1) % 3) + 3;\n      grid.appendChild(area(cell(\"N\" + n, \"rc \" + numColor(n), String(n)), row, col, row + 1, col + 1));\n    }\n    [[\"LOW\", vt(\"1-18\"), \"rb\"], [\"EVEN\", vt(t(\"زوجي\", \"PAIR\")), \"rb\"], [\"RED\", \"◆\", \"rb redd\"], [\"BLACK\", \"◆\", \"rb blkd\"], [\"ODD\", vt(t(\"فردي\", \"IMPAIR\")), \"rb\"], [\"HIGH\", vt(\"19-36\"), \"rb\"]]\n      .forEach(function (o, i) { grid.appendChild(area(cell(o[0], o[2], o[1]), 2 + i * 2, 1, 4 + i * 2, 2)); });\n    [[\"D1\", \"1-12\"], [\"D2\", \"13-24\"], [\"D3\", \"25-36\"]]\n      .forEach(function (d, i) { grid.appendChild(area(cell(d[0], \"rb\", vt(d[1])), 2 + i * 4, 2, 6 + i * 4, 3)); });\n    [[\"C1\", 3], [\"C2\", 4], [\"C3\", 5]]\n      .forEach(function (c) { grid.appendChild(area(cell(c[0], \"rb col\", \"2:1\"), 14, c[1], 15, c[1] + 1)); });\n\n    var go = el(\"button\", { class: \"btn primary wide\", id: \"betBtn\", type: \"button\", text: t(\"راهن\", \"Parier\"), onclick: confirmBets });\n    var chipBtn = el(\"button\", { class: \"chipbtn\", type: \"button\", onclick: function () { rail.className = rail.className === \"rail\" ? \"rail hide\" : \"rail\"; } });\n    var rail = el(\"div\", { class: \"rail hide\" }, CHIPS.map(function (c) {\n      return el(\"button\", { type: \"button\", class: \"coin c\" + c, text: money(c), onclick: function () { S.chip = c; rail.className = \"rail hide\"; sync(); } });\n    }));\n    var undoBtn = el(\"button\", { class: \"ic\", type: \"button\", text: \"↺\", onclick: undo });\n    var dblBtn = el(\"button\", { class: \"ic\", type: \"button\", text: \"×2\", onclick: doubleAll });\n    var repBtn = el(\"button\", { class: \"ic\", type: \"button\", text: \"↻\", onclick: repeatLast });\n    var menuBtn = el(\"button\", { class: \"ic\", type: \"button\", text: \"☰\", onclick: openMenu });\n    var ctl = el(\"div\", { class: \"ctl\", dir: \"ltr\" }, [\n      repBtn,\n      el(\"div\", { class: \"lblbox\" }, [el(\"span\", { class: \"lbl\", text: t(\"تراجع\", \"Annuler\") }), undoBtn]),\n      chipBtn,\n      el(\"div\", { class: \"lblbox\" }, [dblBtn, el(\"span\", { class: \"lbl\", text: t(\"مضاعفة\", \"Doubler\") })]),\n      menuBtn\n    ]);\n    var totalEl = el(\"b\", { id: \"ftotal\", text: \"0\" });\n    var balEl = el(\"b\", { id: \"fbal\", text: money(S.me.availableBalance != null ? S.me.availableBalance : Math.round(Number(S.me.availableBalanceTnd) * 1000)) });\n    var foot = el(\"div\", { class: \"foot\" }, [\n      el(\"div\", {}, [\n        el(\"div\", {}, [el(\"span\", { text: t(\"إجمالي الرهان \", \"Mise totale \") }), el(\"b\", { class: \"gold\", text: \"TND \" }), totalEl]),\n        el(\"div\", {}, [el(\"span\", { text: t(\"الرصيد \", \"Solde \") }), el(\"b\", { class: \"gold\", text: \"TND \" }), balEl])\n      ]),\n      el(\"div\", { class: \"foot-r muted\", dir: \"ltr\" }, [el(\"div\", { text: t(\"روليت تلقائي\", \"Auto-Roulette\") }), el(\"b\", { class: \"gold\", text: \"TND \" + money(MIN_BET) + \" – \" + money(MAX_BET) })])\n    ]);\n\n    function pendTotal() { return Object.keys(S.pend).reduce(function (a, k) { return a + S.pend[k]; }, 0); }\n    function sync() {\n      var open = isOpen();\n      var placed = placedByKey();\n      Object.keys(tiles).forEach(function (k) {\n        var tl = tiles[k];\n        var amt = (placed[k] || 0) + (S.pend[k] || 0);\n        if (tl.btn.disabled === open) tl.btn.disabled = !open;\n        if (amt > 0) { tl.badge.textContent = money(amt); tl.badge.className = \"badge2\" + (S.pend[k] ? \" pend\" : \"\"); }\n        else tl.badge.className = \"badge2 hide\";\n      });\n      var tot = pendTotal(), placedTot = Object.keys(placed).reduce(function (a, k) { return a + placed[k]; }, 0);\n      totalEl.textContent = money(tot + placedTot);\n      chipBtn.textContent = money(S.chip);\n      chipBtn.className = \"chipbtn c\" + S.chip;\n      var hasPend = tot > 0;\n      go.disabled = !(open && hasPend);\n      undoBtn.disabled = !S.stack.length;\n      dblBtn.disabled = !(hasPend && open);\n      repBtn.disabled = !(open && S.lastBets && Object.keys(S.lastBets).length);\n    }\n    S.sync = sync;\n\n    function addChip(key) {\n      if (!isOpen()) return;\n      var cur = (S.pend[key] || 0) + (placedByKey()[key] || 0);\n      if (cur + S.chip > MAX_BET) return toast(t(\"تجاوزت الحد الأقصى للرهان\", \"Limite de mise maximale dépassée\"), true);\n      S.pend[key] = (S.pend[key] || 0) + S.chip;\n      S.stack.push({ key: key, amount: S.chip });\n      sync();\n    }\n    function undo() {\n      var e = S.stack.pop(); if (!e) return;\n      S.pend[e.key] = (S.pend[e.key] || 0) - e.amount;\n      if (S.pend[e.key] <= 0) delete S.pend[e.key];\n      sync();\n    }\n    function doubleAll() {\n      var over = false;\n      Object.keys(S.pend).forEach(function (k) {\n        var add = S.pend[k];\n        if ((S.pend[k] + (placedByKey()[k] || 0)) + add > MAX_BET) { over = true; return; }\n        S.pend[k] += add; S.stack.push({ key: k, amount: add });\n      });\n      if (over) toast(t(\"بعض الرهانات تجاوزت الحد الأقصى\", \"Certaines mises dépassent la limite\"), true);\n      sync();\n    }\n    function repeatLast() {\n      if (!S.lastBets) return toast(t(\"لا توجد رهانات سابقة\", \"Aucune mise précédente\"), true);\n      S.pend = {}; S.stack = [];\n      Object.keys(S.lastBets).forEach(function (k) {\n        var a = Math.min(S.lastBets[k], MAX_BET);\n        if (a >= MIN_BET) { S.pend[k] = a; S.stack.push({ key: k, amount: a }); }\n      });\n      sync();\n    }\n    async function confirmBets() {\n      if (!isOpen()) return toast(t(\"الرهانات غير مفتوحة الآن\", \"Les mises ne sont pas ouvertes\"), true);\n      var keys = Object.keys(S.pend).filter(function (k) { return S.pend[k] >= MIN_BET; });\n      if (!keys.length) return toast(t(\"اختر رهانك أولاً\", \"Choisissez d'abord votre mise\"), true);\n      go.disabled = true;\n      try {\n        for (var i = 0; i < keys.length; i++) {\n          var k = keys[i], amt = S.pend[k];\n          var body = { roundId: S.round.id, betType: k.charAt(0) === \"N\" ? \"NUMBER\" : k, amount: amt };\n          if (body.betType === \"NUMBER\") body.pick = k.slice(1);\n          var r = await api(\"POST\", \"/live/bets\", body, { idem: uuid() });\n          if (!r.replayed) {\n            if (!S.myBets || S.myBets.roundId !== body.roundId) S.myBets = { roundId: body.roundId, bets: [] };\n            S.myBets.bets.push({ type: body.betType, pick: body.pick, amount: amt });\n          }\n          delete S.pend[k];\n          S.stack = S.stack.filter(function (e) { return e.key !== k; });\n          if (r.balanceTnd) setBalance(r.balance, r.balanceTnd);\n        }\n        toast(t(\"تم قبول رهانك\", \"Mise acceptée\"));\n      } catch (err) { toast(err.message, true); }\n      finally { sync(); }\n    }\n\n    var wheelSvg = buildWheel();\n    if (S.round && S.round.status === \"RESULT_CONFIRMED\" && S.round.result) alignTo(S.round.result.number); else if (!S.landing) setIdle();\n    applyWheel(); startWheelLoop();\n    var game = el(\"div\", { class: \"card\" }, [\n      el(\"h2\", { text: t(\"الروليت الأوروبي — جولات تلقائية\", \"Roulette européenne — manches automatiques\") }),\n      el(\"div\", { class: \"hist\", id: \"hist\" }),\n      el(\"div\", { class: \"wheelbox\" }, [wheelSvg]),\n      el(\"div\", { class: \"round\", id: \"roundStatus\" })\n    ]);\n    var board = el(\"div\", { class: \"card\" }, [grid, rail, ctl, go, foot]);\n    setTimeout(function () { joinTable(S.joined || S.tableId); sync(); }, 0);\n    return el(\"div\", {}, [game, board]);\n  }\n\n  /* ----- المدير: اللاعبون ----- */\n  function credsCard(title, account, password) {\n    return el(\"div\", { class: \"card creds\" }, [\n      el(\"h2\", { text: title }),\n      el(\"p\", { class: \"muted small\", text: t(\"احفظ هذه البيانات الآن، كلمة السر لن تظهر مرة أخرى.\", \"Enregistrez ces informations maintenant, le mot de passe ne sera plus affiché.\") }),\n      el(\"div\", { class: \"muted small\", text: t(\"رقم الحساب\", \"N° de compte\") }), el(\"code\", { text: account }),\n      el(\"div\", { class: \"muted small\", text: t(\"كلمة السر\", \"Mot de passe\") }), el(\"code\", { text: password }),\n      el(\"button\", { class: \"btn\", type: \"button\", text: t(\"نسخ رقم الحساب\", \"Copier le n° de compte\"), onclick: function () { copyText(account); } }),\n      el(\"button\", { class: \"btn\", type: \"button\", text: t(\"نسخ كلمة السر\", \"Copier le mot de passe\"), onclick: function () { copyText(password); } })\n    ]);\n  }\n\n  function playersView() {\n    var q = el(\"input\", { type: \"text\", inputmode: \"numeric\", placeholder: t(\"بحث برقم الحساب\", \"Rechercher par n° de compte\"), dir: \"ltr\", maxlength: \"12\" });\n    var list = el(\"div\", {});\n    var detail = el(\"div\", {});\n    var creds = el(\"div\", {});\n\n    function load() {\n      var term = q.value.replace(/\\D/g, \"\");\n      api(\"GET\", \"/admin/users?limit=100\" + (term ? \"&q=\" + encodeURIComponent(term) : \"\")).then(function (rows) {\n        list.textContent = \"\";\n        if (!rows.length) list.appendChild(el(\"p\", { class: \"muted\", text: t(\"لا يوجد لاعبون\", \"Aucun joueur\") }));\n        rows.forEach(function (p) {\n          list.appendChild(el(\"button\", { class: \"row\", type: \"button\", onclick: function () { select(p); } }, [\n            el(\"div\", {}, [el(\"b\", { text: p.accountNumber, dir: \"ltr\" }),\n              el(\"span\", { class: \"badge \" + (p.status === \"ACTIVE\" ? \"ok\" : \"off\"), text: p.status === \"ACTIVE\" ? t(\"نشط\", \"Actif\") : t(\"موقوف\", \"Suspendu\") })]),\n            el(\"div\", { class: \"muted\", dir: \"ltr\", text: p.availableBalanceTnd + \" TND\" })\n          ]));\n        });\n      }).catch(function (e) { toast(e.message, true); });\n    }\n\n    function select(p) {\n      detail.textContent = \"\";\n      detail.appendChild(el(\"div\", { class: \"card\" }, [el(\"p\", { class: \"muted\", text: t(\"جارٍ التحميل...\", \"Chargement...\") })]));\n      api(\"GET\", \"/admin/wallets/\" + p.id).then(function (w) { draw(p, w); detail.scrollIntoView({ behavior: \"smooth\", block: \"start\" }); })\n        .catch(function (e) { toast(e.message, true); });\n    }\n\n    function draw(p, w) {\n      detail.textContent = \"\";\n      var amt = el(\"input\", { type: \"number\", inputmode: \"decimal\", step: \"0.001\", min: \"0.001\", placeholder: t(\"المبلغ بالدينار\", \"Montant en dinars\"), dir: \"ltr\" });\n      var reason = el(\"input\", { type: \"text\", placeholder: t(\"السبب (3 أحرف فأكثر)\", \"Motif (3 caractères min.)\"), maxlength: \"255\" });\n      var ref = el(\"input\", { type: \"text\", placeholder: t(\"مرجع العملية (اختياري)\", \"Référence (facultatif)\"), maxlength: \"100\", dir: \"ltr\" });\n      async function adjust(op) {\n        var v = parseFloat(amt.value);\n        if (!(v > 0) || Math.abs(v * 1000 - Math.round(v * 1000)) > 1e-6) return toast(t(\"أدخل مبلغاً صحيحاً (3 خانات عشرية كحد أقصى)\", \"Saisissez un montant valide (3 décimales max.)\"), true);\n        if (reason.value.trim().length < 3) return toast(t(\"اكتب سبباً من 3 أحرف على الأقل\", \"Saisissez un motif d'au moins 3 caractères\"), true);\n        var msg = op === \"CREDIT\"\n          ? t(\"شحن \", \"Créditer \") + v.toFixed(3) + t(\" د.ت للحساب \", \" TND au compte \") + p.accountNumber + t(\"؟\", \" ?\")\n          : t(\"سحب \", \"Débiter \") + v.toFixed(3) + t(\" د.ت من الحساب \", \" TND du compte \") + p.accountNumber + t(\"؟\", \" ?\");\n        if (!window.confirm(msg)) return;\n        var body = { amount: v, reason: reason.value.trim(), referenceId: ref.value.trim() || (\"ADM-\" + Date.now() + \"-\" + Math.floor(Math.random() * 1000)) };\n        try {\n          var r = await api(\"POST\", \"/admin/wallets/\" + p.id + \"/\" + (op === \"CREDIT\" ? \"credit\" : \"debit\"), body, { idem: uuid() });\n          toast(t(\"تمت العملية. الرصيد الجديد: \", \"Opération effectuée. Nouveau solde : \") + r.userBalanceTnd + \" TND\");\n          load(); select(p);\n        } catch (e) { toast(e.message, true); }\n      }\n      var txs = (w.recent || []).map(function (x) {\n        var inc = x.direction === \"IN\";\n        return el(\"div\", { class: \"tx\" }, [\n          el(\"div\", {}, [el(\"b\", { text: TX[x.type] || x.type }), el(\"div\", { class: \"muted small\", text: fmtDate(x.created_at) + (x.reason ? \" — \" + x.reason : \"\") })]),\n          el(\"div\", { class: \"amt \" + (inc ? \"in\" : \"out\"), text: (inc ? \"+\" : \"-\") + dinar(x.amount) })\n        ]);\n      });\n      var active = p.status === \"ACTIVE\";\n      detail.appendChild(el(\"div\", { class: \"card\" }, [\n        el(\"h2\", { text: t(\"اللاعب \", \"Joueur \") + p.accountNumber }),\n        kv(t(\"المتاح\", \"Disponible\"), w.availableBalanceTnd + \" TND\"), kv(t(\"المقفول\", \"Bloqué\"), w.lockedBalanceTnd + \" TND\"), kv(t(\"حالة المحفظة\", \"État du portefeuille\"), w.status),\n        el(\"h2\", { text: t(\"شحن / سحب رصيد\", \"Crédit / Débit\") }), amt, reason, ref,\n        el(\"button\", { class: \"btn primary\", type: \"button\", text: t(\"شحن\", \"Créditer\"), onclick: function () { adjust(\"CREDIT\"); } }),\n        el(\"button\", { class: \"btn danger\", type: \"button\", text: t(\"سحب\", \"Débiter\"), onclick: function () { adjust(\"DEBIT\"); } }),\n        el(\"h2\", { text: t(\"إجراءات الحساب\", \"Actions du compte\") }),\n        el(\"button\", { class: \"btn\" + (active ? \" danger\" : \"\"), type: \"button\", text: active ? t(\"إيقاف الحساب\", \"Suspendre le compte\") : t(\"تفعيل الحساب\", \"Activer le compte\"), onclick: async function () {\n          if (!window.confirm(active ? t(\"إيقاف هذا الحساب وتجميد محفظته؟\", \"Suspendre ce compte et geler son portefeuille ?\") : t(\"تفعيل هذا الحساب؟\", \"Activer ce compte ?\"))) return;\n          try { await api(\"PATCH\", \"/admin/users/\" + p.id + \"/status\", { status: active ? \"SUSPENDED\" : \"ACTIVE\" }); toast(t(\"تم التحديث\", \"Mis à jour\")); p.status = active ? \"SUSPENDED\" : \"ACTIVE\"; load(); select(p); }\n          catch (e) { toast(e.message, true); }\n        } }),\n        el(\"button\", { class: \"btn\", type: \"button\", text: t(\"إعادة تعيين كلمة السر\", \"Réinitialiser le mot de passe\"), onclick: async function () {\n          if (!window.confirm(t(\"إنشاء كلمة سر جديدة لهذا اللاعب؟ ستُبطل جلساته الحالية.\", \"Créer un nouveau mot de passe pour ce joueur ? Ses sessions seront fermées.\"))) return;\n          try { var r = await api(\"POST\", \"/admin/users/\" + p.id + \"/reset-password\"); creds.textContent = \"\"; creds.appendChild(credsCard(t(\"كلمة سر جديدة\", \"Nouveau mot de passe\"), r.accountNumber, r.password)); creds.scrollIntoView({ behavior: \"smooth\" }); }\n          catch (e) { toast(e.message, true); }\n        } }),\n        el(\"h2\", { text: t(\"آخر الحركات\", \"Dernières opérations\") }), txs.length ? el(\"div\", {}, txs) : el(\"p\", { class: \"muted\", text: t(\"لا توجد حركات\", \"Aucune opération\") })\n      ]));\n    }\n\n    var top = el(\"form\", {\n      class: \"card\",\n      onsubmit: function (e) { e.preventDefault(); load(); }\n    }, [el(\"h2\", { text: t(\"اللاعبون\", \"Joueurs\") }), q,\n      el(\"button\", { class: \"btn\", type: \"submit\", text: t(\"بحث\", \"Rechercher\") }),\n      el(\"button\", { class: \"btn primary\", type: \"button\", text: t(\"+ لاعب جديد\", \"+ Nouveau joueur\"), onclick: async function () {\n        try { var r = await api(\"POST\", \"/admin/users\"); creds.textContent = \"\"; creds.appendChild(credsCard(t(\"تم إنشاء اللاعب\", \"Joueur créé\"), r.accountNumber, r.password)); creds.scrollIntoView({ behavior: \"smooth\" }); load(); }\n        catch (e) { toast(e.message, true); }\n      } })]);\n    load();\n    return el(\"div\", {}, [top, creds, list, detail]);\n  }\n\n  /* ----- المدير: الطاولة ----- */\n  function tableView() {\n    var tid = el(\"input\", { type: \"text\", value: S.tableId, dir: \"ltr\", maxlength: \"100\", placeholder: t(\"اسم الطاولة\", \"Nom de la table\") });\n    var panel = el(\"div\", { class: \"card\" });\n    var cur = null;\n\n    function tableId() {\n      var id = tid.value.trim();\n      if (!TABLE_RE.test(id)) { toast(t(\"اسم الطاولة: أحرف إنجليزية وأرقام و - _ : . فقط\", \"Nom de table : lettres latines, chiffres et - _ : . uniquement\"), true); return null; }\n      S.tableId = id; return id;\n    }\n    function load() {\n      var id = tableId(); if (!id) return;\n      api(\"GET\", \"/live/tables/\" + encodeURIComponent(id) + \"/current\").then(function (d) { cur = d.round; draw(); })\n        .catch(function (e) { toast(e.message, true); });\n    }\n    async function act(fn) { try { await fn(); } catch (e) { toast(e.message, true); } load(); }\n    function transition(from, to, secs) {\n      return act(function () { return api(\"POST\", \"/live/admin/rounds/\" + cur.id + \"/transition\", { from: from, to: to, bettingSeconds: secs }); });\n    }\n    function btn(text, cls, fn) { return el(\"button\", { class: \"btn \" + cls, type: \"button\", text: text, onclick: fn }); }\n\n    function draw() {\n      panel.textContent = \"\";\n      panel.appendChild(el(\"h2\", { text: t(\"التحكم بالجولة\", \"Contrôle de la manche\") }));\n      var st = cur ? cur.status : null;\n      if (!cur) panel.appendChild(el(\"p\", { class: \"muted\", text: t(\"لا توجد جولة على هذه الطاولة\", \"Aucune manche sur cette table\") }));\n      else panel.appendChild(el(\"div\", { class: \"round\" }, [el(\"div\", { class: \"state s-\" + st, text: STATE[st] || st }),\n        st === \"RESULT_CONFIRMED\" && cur.result ? el(\"div\", { class: \"num \" + numColor(cur.result.number), text: String(cur.result.number), dir: \"ltr\" }) : null]));\n      if (!cur || st === \"RESULT_CONFIRMED\" || st === \"VOIDED\") {\n        panel.appendChild(btn(t(\"إنشاء جولة جديدة\", \"Créer une nouvelle manche\"), \"primary\", function () {\n          var id = tableId(); if (!id) return;\n          act(function () { return api(\"POST\", \"/live/admin/rounds\", { tableId: id }); });\n        }));\n        return;\n      }\n      if (st === \"CREATED\") {\n        var secs = el(\"input\", { type: \"number\", min: \"5\", max: \"300\", value: \"20\", dir: \"ltr\" });\n        panel.appendChild(el(\"label\", { class: \"muted small\", text: t(\"مدة الرهان بالثواني (5 إلى 300)\", \"Durée des mises en secondes (5 à 300)\") }));\n        panel.appendChild(secs);\n        panel.appendChild(btn(t(\"فتح الرهانات\", \"Ouvrir les mises\"), \"primary\", function () { transition(\"CREATED\", \"OPEN_FOR_BETS\", parseInt(secs.value, 10) || 20); }));\n      }\n      if (st === \"OPEN_FOR_BETS\") panel.appendChild(btn(t(\"إغلاق الرهانات\", \"Clore les mises\"), \"primary\", function () { transition(\"OPEN_FOR_BETS\", \"BETS_CLOSED\"); }));\n      if (st === \"BETS_CLOSED\") panel.appendChild(btn(t(\"بدء التوزيع\", \"Lancer le tirage\"), \"primary\", function () { transition(\"BETS_CLOSED\", \"DEALING\"); }));\n      if (st === \"DEALING\") {\n        var num = el(\"input\", { type: \"number\", min: \"0\", max: \"36\", step: \"1\", placeholder: t(\"الرقم الفائز 0-36\", \"Numéro gagnant 0-36\"), dir: \"ltr\" });\n        panel.appendChild(num);\n        panel.appendChild(btn(t(\"تأكيد النتيجة وتسوية الرهانات\", \"Confirmer le résultat et régler les mises\"), \"primary\", function () {\n          var n = Number(num.value);\n          if (num.value === \"\" || !Number.isInteger(n) || n < 0 || n > 36) return toast(t(\"أدخل رقماً من 0 إلى 36\", \"Saisissez un nombre de 0 à 36\"), true);\n          if (!window.confirm(t(\"تأكيد الرقم \", \"Confirmer le numéro \") + n + t(\" ودفع الأرباح؟ لا يمكن التراجع.\", \" et payer les gains ? Action irréversible.\"))) return;\n          act(function () { return api(\"POST\", \"/live/admin/rounds/\" + cur.id + \"/result\", { number: n }); });\n        }));\n      }\n      panel.appendChild(btn(t(\"إلغاء الجولة واسترداد الرهانات\", \"Annuler la manche et rembourser les mises\"), \"danger\", function () {\n        if (!window.confirm(t(\"إلغاء الجولة وإرجاع كل الرهانات المفتوحة؟\", \"Annuler la manche et rembourser toutes les mises ouvertes ?\"))) return;\n        act(function () { return api(\"POST\", \"/live/admin/rounds/\" + cur.id + \"/void\"); });\n      }));\n    }\n\n    var top = el(\"div\", { class: \"card\" }, [el(\"h2\", { text: t(\"الروليت المباشر\", \"Roulette en direct\") }), tid,\n      el(\"p\", { class: \"muted small\", text: t(\"الطاولة roulette-1 تُدار تلقائياً من الخادم. استخدم اسماً آخر للتحكم اليدوي.\", \"La table roulette-1 est gérée automatiquement par le serveur. Utilisez un autre nom pour un contrôle manuel.\") }),\n      el(\"button\", { class: \"btn\", type: \"button\", text: t(\"تحميل الجولة الحالية\", \"Charger la manche en cours\"), onclick: load })]);\n    load();\n    return el(\"div\", {}, [top, panel]);\n  }\n\n  /* ----- المدير: المطابقة ----- */\n  function auditView() {\n    var out = el(\"div\", {});\n    return el(\"div\", { class: \"card\" }, [\n      el(\"h2\", { text: t(\"مطابقة الدفتر\", \"Rapprochement du grand livre\") }),\n      el(\"p\", { class: \"muted\", text: t(\"يجمع كل الأرصدة (المتاحة والمقفولة) في النظام، والنتيجة السليمة صفر.\", \"Additionne tous les soldes (disponibles et bloqués) du système. Le résultat correct est zéro.\") }),\n      el(\"button\", { class: \"btn primary\", type: \"button\", text: t(\"فحص الآن\", \"Vérifier maintenant\"), onclick: async function () {\n        try {\n          var r = await api(\"GET\", \"/admin/wallets/_audit/reconcile\");\n          out.textContent = \"\";\n          out.appendChild(el(\"div\", { class: \"state \" + (r.balanced ? \"s-OPEN_FOR_BETS\" : \"s-VOIDED\"), text: r.balanced ? t(\"الدفتر متوازن ✔\", \"Grand livre équilibré ✔\") : t(\"عدم توازن! المجموع: \", \"Déséquilibre ! Total : \") + r.total + t(\" مليم\", \" millimes\") }));\n        } catch (e) { toast(e.message, true); }\n      } }),\n      out\n    ]);\n  }\n\n  /* ---------- الإقلاع ---------- */\n  setInterval(tickCount, 500);\n  (async function init() {\n    var ok = await refresh();\n    if (ok) { try { await enterApp(); return; } catch (e) { /* ننتقل لصفحة الدخول */ } }\n    render();\n  })();\n})();\n";

function buildApp(redis: Redis) {
  const { requireAuth, requireAdmin } = makeAuthMiddleware(redis);
  const app = express();

  app.set("trust proxy", 1);
  app.use(helmet({
    contentSecurityPolicy: { useDefaults: true, directives: { "connect-src": ["'self'", "ws:", "wss:"] } },
  }));
  app.use(cors({ origin: ORIGINS, credentials: true }));
  app.use(cookieParser());
  // نحتفظ بالجسم الخام للتحقق من توقيع webhooks المزوّدين
  app.use(express.json({ limit: "100kb", verify: (req: any, _res, buf) => { req.rawBody = buf; } }));

  app.get("/healthz", async (_req, res) => {
    try { await pool.query("SELECT 1"); await redis.ping(); res.json({ ok: true }); }
    catch { res.status(503).json({ ok: false }); }
  });

  const noCache = (res: Response) => { res.setHeader("Cache-Control", "no-cache"); };
  app.get("/", (_req, res) => { noCache(res); res.type("html").send(UI_HTML); });
  app.get("/ui.css", (_req, res) => { noCache(res); res.type("text/css").send(UI_CSS); });
  app.get("/ui.js", (_req, res) => { noCache(res); res.type("application/javascript").send(UI_JS); });

  app.use("/api/v1/auth", authRoutes(redis, requireAuth));
  app.use("/api/v1/admin/users", adminUserRoutes(requireAdmin));
  app.use("/api/v1/admin/wallets", adminWalletRoutes(requireAdmin));
  app.use("/api/v1/bets", sportsRoutes(redis, requireAuth));
  app.use("/api/v1/games", gameRoutes(redis, requireAuth));
  app.use("/api/v1/live", liveRoutes(redis, requireAuth, requireAdmin));
  app.use("/provider", providerRoutes(redis));      // احمِه أيضاً بـ IP allowlist على مستوى الـ proxy
  app.use(errorHandler);
  return app;
}

/** ينشئ الجداول (idempotent) وأول مدير إن لم يوجد. قفل Advisory يمنع التعارض بين نسختين */
async function initDb() {
  const c = await pool.connect();
  try {
    await c.query("SELECT pg_advisory_lock(727001)");
    await c.query(SCHEMA_SQL);
    console.log("✔ schema ready");
    let adminJustCreated = false;
    if (env.AUTO_CREATE_ADMIN === "1") {
      const { rows } = await c.query(`SELECT 1 FROM users WHERE role='SUPER_ADMIN' LIMIT 1`);
      if (!rows[0]) {
        adminJustCreated = true;
        const r = await createUserWithWallet("SUPER_ADMIN");
        console.log("✔ Admin created — احفظ البيانات الآن (لن تظهر مرة أخرى):");
        console.log(`  رقم الحساب : ${r.accountNumber}`);
        console.log(`  كلمة السر  : ${r.password}`);
      }
    }
    // استرجاع الدخول: ضع RESET_ADMIN=1 في Environment ثم احذفه بعد أول دخول ناجح
    if (process.env.RESET_ADMIN === "1" && !adminJustCreated) {
      const a = await c.query(`SELECT id, account_number FROM users WHERE role='SUPER_ADMIN' ORDER BY created_at LIMIT 1`);
      if (a.rows[0]) {
        // اختيارياً: RESET_ADMIN_PASSWORD (8 إلى 128 حرفاً) لتحدد كلمة السر بنفسك بدل قراءتها من السجل
        const custom = process.env.RESET_ADMIN_PASSWORD;
        const usedCustom = !!custom && custom.length >= 8 && custom.length <= 128;
        const pw = usedCustom ? (custom as string) : crypto.randomBytes(9).toString("base64url");
        await c.query(
          `UPDATE users SET password_hash=$2, failed_attempts=0, locked_until=NULL, status='ACTIVE' WHERE id=$1`,
          [a.rows[0].id, await hashPassword(pw)]);
        await c.query(`UPDATE refresh_tokens SET revoked_at = COALESCE(revoked_at, now()) WHERE user_id=$1`, [a.rows[0].id]);
        console.log("✔ RESET_ADMIN: تم تعيين كلمة سر جديدة للمدير — احفظها الآن ثم احذف المتغير RESET_ADMIN:");
        console.log(`  رقم الحساب : ${a.rows[0].account_number}`);
        console.log(usedCustom ? "  كلمة السر  : (هي التي وضعتَها في RESET_ADMIN_PASSWORD)" : `  كلمة السر  : ${pw}`);
      } else console.log("RESET_ADMIN: لا يوجد حساب مدير في هذه القاعدة");
    }
  } finally {
    await c.query("SELECT pg_advisory_unlock(727001)").catch(() => {});
    c.release();
  }
}

async function main() {
  // ---- أوامر سطر الأوامر ----
  if (process.argv.includes("--init-db")) {
    await pool.query(SCHEMA_SQL);
    console.log(`✔ schema ready (currency default: ${CURRENCY}, house wallet ensured)`);
    await pool.end();
    return;
  }
  if (process.argv.includes("--create-admin")) {
    const r = await createUserWithWallet("SUPER_ADMIN");
    console.log("✔ Admin created — احفظ البيانات الآن (لن تظهر مرة أخرى):");
    console.log(`  رقم الحساب : ${r.accountNumber}`);
    console.log(`  كلمة السر  : ${r.password}`);
    await pool.end();
    return;
  }

  // ---- الخادم ----
  if (env.AUTO_INIT_DB === "1") await initDb();
  const redis = new Redis(env.REDIS_URL);
  const redisSub = new Redis(env.REDIS_URL);
  redis.on("error", (e) => console.error("redis error", e));
  redisSub.on("error", (e) => console.error("redisSub error", e));

  const app = buildApp(redis);
  const server = http.createServer(app);
  const wss = startGateway(server, redisSub, redis);
  server.listen(env.PORT, "0.0.0.0", () => console.log(`API listening on :${env.PORT} (currency ${CURRENCY})`));

  // يُفضّل تشغيل العمال كعملية منفصلة في الإنتاج (RUN_WORKERS=1 على نسخة مخصصة)
  const consumers: Consumer[] = [];
  const autoLoops: Promise<void>[] = [];
  let producer: Producer | undefined;
  let outboxLoop: Promise<void> | undefined;
  if (env.RUN_WORKERS === "1") {
    if (env.KAFKA_BROKERS) {
      const kafka = new Kafka({ clientId: "platform", brokers: env.KAFKA_BROKERS.split(",") });
      producer = kafka.producer({ idempotent: true });
      await producer.connect();
      consumers.push(await runOddsConsumer(kafka, redis));
      consumers.push(await runResultsConsumer(kafka, redis));
    } else {
      console.log("KAFKA_BROKERS not set: running Outbox -> Redis only (no odds/results consumers)");
    }
    outboxLoop = runOutboxPublisher(producer, redis);
    for (const t of env.AUTO_ROULETTE_TABLES.split(",").map((x) => x.trim()).filter(Boolean)) autoLoops.push(runAutoRoulette(redis, t));
  }

  // ---- إيقاف آمن ----
  let down = false;
  const shutdown = async (sig: string) => {
    if (down) return;
    down = true;
    console.log(`${sig}: shutting down`);
    lifecycle.stopping = true;
    wss.clients.forEach((ws) => ws.close(1001, "server shutdown"));
    server.close();
    await Promise.allSettled(consumers.map((c) => c.disconnect()));
    await outboxLoop?.catch(() => {});
    await Promise.race([Promise.allSettled(autoLoops), sleep(8000)]);
    await producer?.disconnect().catch(() => {});
    await pool.end().catch(() => {});
    redis.disconnect(); redisSub.disconnect();
    process.exit(0);
  };
  process.on("SIGTERM", () => void shutdown("SIGTERM"));
  process.on("SIGINT", () => void shutdown("SIGINT"));
}

process.on("unhandledRejection", (e) => console.error("unhandledRejection", e));
main().catch((e) => { console.error(e); process.exit(1); });

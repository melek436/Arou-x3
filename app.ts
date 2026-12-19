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

/** العملة: دينار تونسي. المليم = أصغر وحدة (3 خانات عشرية) */
const CURRENCY = "TND";
const MILLIMES_PER_DINAR = 1000;
const tnd = (millimes: number | string | bigint) => (Number(millimes) / MILLIMES_PER_DINAR).toFixed(3);
const toMillimes = (dinars: number) => Math.round(dinars * MILLIMES_PER_DINAR);

// حدود الرهان بالمليم
const MIN_STAKE = 500;            // 0.500 د.ت
const MAX_STAKE = 1_000_000;      // 1000 د.ت
const LIVE_MIN = 500;             // 0.500 د.ت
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
  betType: z.enum(["RED", "BLACK", "NUMBER"]),                      // مثال: روليت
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

/** إجمالي ما يُدفع للاعب (الرهان + الربح) */
function roulettePayout(bet: { bet_type: string; pick: string | null; amount: string }, n: number): bigint {
  const amt = BigInt(bet.amount);
  if (bet.bet_type === "RED")    return n !== 0 && RED.has(n) ? amt * 2n : 0n;
  if (bet.bet_type === "BLACK")  return n !== 0 && !RED.has(n) ? amt * 2n : 0n;
  if (bet.bet_type === "NUMBER") return bet.pick !== null && Number(bet.pick) === n ? amt * 36n : 0n;
  return 0n;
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

function liveRoutes(redis: Redis, requireAuth: RequestHandler, requireAdmin: RequestHandler[]) {
  const router = Router();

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

function buildApp(redis: Redis) {
  const { requireAuth, requireAdmin } = makeAuthMiddleware(redis);
  const app = express();

  app.set("trust proxy", 1);
  app.use(helmet());
  app.use(cors({ origin: ORIGINS, credentials: true }));
  app.use(cookieParser());
  // نحتفظ بالجسم الخام للتحقق من توقيع webhooks المزوّدين
  app.use(express.json({ limit: "100kb", verify: (req: any, _res, buf) => { req.rawBody = buf; } }));

  app.get("/healthz", async (_req, res) => {
    try { await pool.query("SELECT 1"); await redis.ping(); res.json({ ok: true }); }
    catch { res.status(503).json({ ok: false }); }
  });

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
    if (env.AUTO_CREATE_ADMIN === "1") {
      const { rows } = await c.query(`SELECT 1 FROM users WHERE role='SUPER_ADMIN' LIMIT 1`);
      if (!rows[0]) {
        const r = await createUserWithWallet("SUPER_ADMIN");
        console.log("✔ Admin created — احفظ البيانات الآن (لن تظهر مرة أخرى):");
        console.log(`  رقم الحساب : ${r.accountNumber}`);
        console.log(`  كلمة السر  : ${r.password}`);
      }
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

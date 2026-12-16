/* =====================================================================
 * wallet-ledger-platform — ملف واحد (app.ts)
 * العملة الافتراضية: الدينار التونسي (TND) — كل المبالغ تُخزَّن بالمليم (1 دينار = 1000 مليم)
 *
 * ---------- package.json ----------
 * {
 *   "name": "wallet-ledger-platform", "version": "0.2.0", "private": true,
 *   "scripts": {
 *     "dev": "tsx watch app.ts",
 *     "build": "tsc",
 *     "start": "node dist/app.js",
 *     "db:init": "tsx app.ts --init-db",
 *     "admin:create": "tsx app.ts --create-admin"
 *   },
 *   "dependencies": {
 *     "argon2": "^0.41.1", "cookie-parser": "^1.4.7", "cors": "^2.8.5", "express": "^4.21.0",
 *     "express-rate-limit": "^7.5.0", "helmet": "^8.0.0", "ioredis": "^5.4.1",
 *     "jsonwebtoken": "^9.0.2", "kafkajs": "^2.2.4", "pg": "^8.13.0", "ws": "^8.18.0", "zod": "^3.23.8"
 *   },
 *   "devDependencies": {
 *     "@types/cookie-parser": "^1.4.7", "@types/cors": "^2.8.17", "@types/express": "^4.17.21",
 *     "@types/jsonwebtoken": "^9.0.7", "@types/node": "^22.0.0", "@types/pg": "^8.11.10",
 *     "@types/ws": "^8.5.12", "tsx": "^4.19.0", "typescript": "^5.6.0"
 *   }
 * }
 *
 * ---------- tsconfig.json ----------
 * { "compilerOptions": { "target": "ES2022", "module": "commonjs", "strict": true,
 *   "esModuleInterop": true, "skipLibCheck": true, "outDir": "dist" }, "include": ["app.ts"] }
 *
 * ---------- .env (مثال) ----------
 * DATABASE_URL=postgres://user:pass@localhost:5432/platform
 * REDIS_URL=redis://localhost:6379
 * WEB_ORIGIN=https://your-frontend.example      (يمكن عدة أصول مفصولة بفاصلة)
 * JWT_ACCESS_SECRET=<32+ chars>   JWT_REFRESH_SECRET=<32+ chars مختلف>
 * KAFKA_BROKERS=localhost:9092    RUN_WORKERS=1
 * PROVIDERS_JSON={"pragmatic":{"secret":"..."}}
 *
 * ---------- التشغيل ----------
 * 1) npm run db:init        → ينشئ الجداول + محفظة النظام (HOUSE)
 * 2) npm run admin:create   → ينشئ حساب المدير ويطبع رقم الحساب وكلمة السر (مرة واحدة)
 * 3) npm run dev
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
const env = z.object({
  DATABASE_URL: z.string().min(1),
  REDIS_URL: z.string().min(1),
  WEB_ORIGIN: z.string().min(1),                       // لا "*" أبداً
  JWT_ACCESS_SECRET: z.string().min(32),
  JWT_REFRESH_SECRET: z.string().min(32),
  NODE_ENV: z.string().default("development"),
  PORT: z.coerce.number().int().default(3000),
  KAFKA_BROKERS: z.string().default("localhost:9092"),
  RUN_WORKERS: z.string().default("0"),
  LIVE_BET_DELAY_MS: z.coerce.number().int().min(0).default(5000),
  PROVIDERS_JSON: z.string().default("{}"),
}).parse(process.env);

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

const pool = new Pool({ connectionString: env.DATABASE_URL, max: 20 });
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
  httpOnly: true, secure: env.NODE_ENV === "production", sameSite: "strict" as const,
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

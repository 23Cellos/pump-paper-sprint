// pump-paper-sprint: a conservative, fee-aware pump.fun paper-trading bot.
//
// Protocol: agent-fun/replay/v2 (see the kit's protocol.schema.json, which is
// authoritative). The harness sends one JSON line at a time on stdin:
// a `hello` message (capital, caps, latency, fees), then one `batch` per slot
// (seq, slot, events, marks, fills, account), then `done`. For every batch we
// write exactly one `reply` line on stdout echoing that batch's seq, with the
// orders decided on that slot. `hello` and `done` get no reply. stdout carries
// replies only; nothing else is ever printed there.
//
// Determinism: no network, no randomness, no wall clock. Every decision is a
// pure function of the hello config and the batches seen so far, keyed on slot
// numbers, so the two graded executions produce byte-identical action logs.
// Malformed input lines are skipped (never crash); a batch that fails to
// process still gets one well-formed empty reply echoing its seq.
//
// Strategy summary (see STRATEGY.md for the full parameter list): buy small
// (about 0.1 SOL, at most 3 concurrent positions, at most 0.6 SOL exposure)
// only when a mint passes hard microstructure filters -- age window, real
// reserve band, at least a dozen distinct buyers with no dominant buyer,
// buy-dominated recent flow with non-rising sell pressure, price near its
// rolling median rather than chasing a green candle, reserve not draining,
// no single wallet dumping, and a take-profit target at least 3x the
// round-trip fee cost -- and exit on take profit (+15%), stop loss (-8%),
// a trailing stop armed at +8% (5% trail), a time stop, or hard flow reversal.

import { createInterface } from 'node:readline';

// ---------------------------------------------------------------- parameters

const LAMPORTS_PER_SOL = 1_000_000_000n;
const BPS_DENOMINATOR = 10_000n;

// Fallbacks from competition.yaml, used when hello omits a field.
const FALLBACK_CAPITAL_LAMPORTS = 10_000_000_000n; // 10 SOL
const FALLBACK_PROTOCOL_BPS = 95;
const FALLBACK_CREATOR_BPS = 30;
const FALLBACK_BASE_FEE_LAMPORTS = 5_000n;
const FALLBACK_PRIORITY_FEE_LAMPORTS = 100_000n;
const FALLBACK_MAX_ORDER_BPS_OF_REAL_RESERVE = 100;
const FALLBACK_MAX_ORDERS_PER_BATCH = 16;
const FALLBACK_MAX_OPEN_POSITIONS = 5;

// Our own tighter limits (never looser than the harness caps).
const MAX_OPEN_POSITIONS = 3;
const POSITION_TARGET_LAMPORTS = 100_000_000n; // 0.1 SOL per entry
const MAX_EXPOSURE_LAMPORTS = 600_000_000n; // 0.6 SOL total
const MAX_SESSION_ENTRIES = 60; // hard cap on buy orders sent this session
const MAX_ENTRIES_PER_BATCH = 2;
const MAX_REALIZED_LOSS_LAMPORTS = 300_000_000n; // stop opening after 0.3 SOL realized loss
const MIN_ORDER_LAMPORTS = 10_000_000n; // 0.01 SOL (the guardrail's minimum round trip)
const BUY_CAP_MARGIN_BPS = 9_500n; // use at most 95% of the harness per-order reserve cap

// Session timing (all in slots, never wall clock).
const WARMUP_SLOTS = 200; // no new entries in the first 200 slots of the run
const COOLDOWN_SLOTS = 300; // after any exit, wait this long before re-entering the mint
const NO_NEW_BEFORE_END_SLOTS = 600; // if hello reveals an end slot, stop opening this close to it
const FLATTEN_BEFORE_END_SLOTS = 120; // ... and flatten everything this close to it

// Entry microstructure windows and thresholds.
const MIN_AGE_SLOTS = 100; // neither brand new...
const MAX_AGE_SLOTS = 5_000; // ...nor stale
const MIN_REAL_RESERVE_LAMPORTS = 3_000_000_000n; // 3 SOL: not near-empty
const MAX_REAL_RESERVE_LAMPORTS = 28_000_000_000n; // 28 SOL: not already huge
const FLOW_WINDOW_SLOTS = 200; // rolling flow window, in slots
const FLOW_RECENT_SLOTS = 100; // second half of the window, for sell-pressure trend
const MAX_FLOW_TRADES = 300; // per-mint rolling trade list bound
const MAX_PRICE_SAMPLES = 200; // per-mint rolling price-sample bound
const MIN_WINDOW_TRADES = 10;
const MIN_FLOW_VOLUME_LAMPORTS = 300_000_000n; // 0.3 SOL traded in the window
const MIN_DISTINCT_BUYERS = 12; // at least a dozen distinct buyers (per-mint Set)
const MIN_BUY_SHARE = 0.55; // buy volume must dominate sell volume
const MAX_BUYER_DOMINANCE = 0.35; // no single buyer over 35% of recent buy volume
const MAX_SELLER_DOMINANCE = 0.5; // one wallet dumping over half of recent sell volume blocks entry
const SELL_PRESSURE_TOLERANCE = 0.05; // recent sell share may exceed the earlier share by at most 5 points
const RESERVE_DRAIN_BLOCK = 0.2; // real reserve down 20%+ over the window blocks entry
const MIN_PRICE_SAMPLES = 8;
const MEDIAN_LOW = 0.85; // pullback/consolidation band around the rolling median...
const MEDIAN_HIGH = 1.06; // ...never chase above it
const WINDOW_UP_MAX = 0.15; // skip if price is up over 15% across the recent window
const ONE_SLOT_JUMP_MAX = 0.08; // skip if price jumped over 8% in one slot

// Exits.
const TAKE_PROFIT = 0.15; // +15% from entry price
const STOP_LOSS = 0.08; // -8% from entry price
const TRAIL_ACTIVATION = 0.08; // arm the trailing stop once up 8%
const TRAIL_DISTANCE = 0.05; // trail 5% below the peak price
const MAX_HOLD_SLOTS = 1_200; // time stop
const HARD_REVERSAL_SELL_RATIO = 1.5; // sell volume at least 1.5x buy volume...
const HARD_REVERSAL_MIN_SELL_LAMPORTS = 200_000_000n; // ...and at least 0.2 SOL of it
const HARD_REVERSAL_MIN_SELLERS = 8; // many distinct sellers with sell volume ahead
const RESERVE_SHARP_DROP = 0.25; // real reserve down 25%+ from its held peak exits

// Slippage tolerances sent with orders (bps). Risk exits get room to fill.
const BUY_SLIPPAGE_BPS = 300;
const SELL_PROFIT_SLIPPAGE_BPS = 500;
const SELL_RISK_SLIPPAGE_BPS = 1_000;

// Bounded per-mint state: prune quiet mints periodically.
const PRUNE_EVERY_BATCHES = 200;
const PRUNE_QUIET_SLOTS = 5_000;
const MAX_TRACKED_MINTS = 5_000;

const PUBKEY_RE = /^[1-9A-HJ-NP-Za-km-z]{32,44}$/;

// ------------------------------------------------------------------- helpers

type Obj = Record<string, unknown>;

function isObj(v: unknown): v is Obj {
  return typeof v === 'object' && v !== null && !Array.isArray(v);
}

/** Parse a u64-ish value (decimal string, safe integer, or bigint); 0 on anything else. */
function toBig(v: unknown): bigint {
  try {
    if (typeof v === 'bigint') return v >= 0n ? v : 0n;
    if (typeof v === 'number') return Number.isSafeInteger(v) && v >= 0 ? BigInt(v) : 0n;
    if (typeof v === 'string' && /^(0|[1-9][0-9]{0,19})$/.test(v)) return BigInt(v);
  } catch {
    return 0n;
  }
  return 0n;
}

/** First present field among `keys`, as a bigint lamport/amount value. */
function bigField(o: Obj, keys: string[]): bigint {
  for (const k of keys) if (o[k] !== undefined) return toBig(o[k]);
  return 0n;
}

/** Parse a safe integer slot/seq/bps value; null when not a safe non-negative integer. */
function toSlot(v: unknown): number | null {
  if (typeof v === 'number' && Number.isSafeInteger(v) && v >= 0) return v;
  if (typeof v === 'string' && /^(0|[1-9][0-9]{0,19})$/.test(v)) {
    const n = Number(v);
    return Number.isSafeInteger(n) ? n : null;
  }
  return null;
}

/** Fee bps fields arrive as decimal strings; parse them as numbers, 0 when absent. */
function toBps(v: unknown): number {
  const n = toSlot(v);
  return n === null ? 0 : n;
}

function median(values: number[]): number {
  if (values.length === 0) return 0;
  const sorted = [...values].sort((a, b) => a - b);
  const mid = Math.floor(sorted.length / 2);
  return sorted.length % 2 === 1 ? sorted[mid]! : (sorted[mid - 1]! + sorted[mid]!) / 2;
}

/** Marginal SOL price per token from curve reserves: virtual quote over virtual tokens. */
function priceFromReserves(virtualQuote: bigint, virtualToken: bigint, realQuote: bigint, realToken: bigint): number {
  if (virtualToken > 0n && virtualQuote > 0n) return Number(virtualQuote) / Number(virtualToken);
  if (realToken > 0n && realQuote > 0n) return Number(realQuote) / Number(realToken);
  return 0;
}

// --------------------------------------------------------------------- types

interface TradeRec {
  slot: number;
  user: string;
  isBuy: boolean;
  sol: bigint;
  price: number;
  realQuote: bigint;
}

interface PriceSample {
  slot: number;
  price: number;
}

interface MintState {
  mint: string;
  createdSlot: number | null;
  firstSeenSlot: number;
  lastSeenSlot: number;
  complete: boolean;
  virtualQuote: bigint;
  virtualToken: bigint;
  realQuote: bigint;
  realToken: bigint;
  price: number;
  protocolBps: number; // latest observed per-mint fee bps (0 = unknown, use fallback)
  creatorBps: number;
  buyers: Set<string>; // every distinct buyer seen on this mint (pruned with the mint)
  trades: TradeRec[]; // rolling, bounded to FLOW_WINDOW_SLOTS / MAX_FLOW_TRADES
  samples: PriceSample[]; // rolling, bounded to FLOW_WINDOW_SLOTS / MAX_PRICE_SAMPLES
  peakRealQuote: bigint;
}

interface OwnPosition {
  entryPrice: number; // SOL per token from the buy fill (quote / tokens)
  entrySlot: number; // fill slot
  peakPrice: number;
  entryCostLamports: bigint; // reconciled with the authoritative account cost
  tokenAmount: bigint;
  peakRealQuote: bigint; // real reserve peak while held (for sharp-drop exits)
  exitPending: boolean;
  exitReason: string; // 'stop' | 'profit' | 'trail' | 'time' | 'flow' | 'end' | ''
}

interface PendingOrder {
  side: 'buy' | 'sell';
  mint: string;
  amount: bigint; // quote lamports for a buy, token amount for a sell
  decidedSlot: number;
  exitReason: string;
}

interface FlowStats {
  trades: number;
  buyVol: bigint;
  sellVol: bigint;
  distinctSellers: number;
  maxBuyerShare: number; // largest single buyer's share of buy volume
  maxSellerShare: number; // largest single seller's share of sell volume
  sellPressureRising: boolean;
}

interface AuthPosition {
  tokenAmount: bigint;
  costLamports: bigint;
}

// ------------------------------------------------------------------ bot state

// Config from hello, with competition.yaml fallbacks. Defaults are installed up
// front so even a batch arriving before hello is answered, never crashed on.
let capitalLamports = FALLBACK_CAPITAL_LAMPORTS;
let protocolBpsFallback = FALLBACK_PROTOCOL_BPS;
let creatorBpsFallback = FALLBACK_CREATOR_BPS;
let baseFeeLamports = FALLBACK_BASE_FEE_LAMPORTS;
let priorityFeeLamports = FALLBACK_PRIORITY_FEE_LAMPORTS;
let maxOrderBpsOfRealReserve = FALLBACK_MAX_ORDER_BPS_OF_REAL_RESERVE;
let maxOrdersPerBatch = FALLBACK_MAX_ORDERS_PER_BATCH;
let harnessMaxOpenPositions = FALLBACK_MAX_OPEN_POSITIONS;
let endSlot: number | null = null; // only when hello reveals one; the schema normally does not

let firstSlot: number | null = null;
let batchCounter = 0;
let clientCounter = 0;
let totalEntries = 0; // buy orders sent this session
let realizedPnlLamports = 0n; // from filled sells only
let cashLamports = FALLBACK_CAPITAL_LAMPORTS;

const mints = new Map<string, MintState>();
const ownPositions = new Map<string, OwnPosition>();
const authPositions = new Map<string, AuthPosition>();
const pending = new Map<string, PendingOrder>();
const cooldownUntil = new Map<string, number>();
const blacklist = new Set<string>(); // mints that stopped out: never re-entered

function txFeeLamports(): bigint {
  return baseFeeLamports + priorityFeeLamports;
}

function effectiveMaxOpenPositions(): number {
  return Math.max(1, Math.min(MAX_OPEN_POSITIONS, harnessMaxOpenPositions));
}

function applyHello(hello: Obj): void {
  const caps = isObj(hello.caps) ? hello.caps : {};
  const fees = isObj(hello.fees) ? hello.fees : {};
  const capital = isObj(hello.capital) ? hello.capital : {};
  const capLamports = toBig(capital.lamports);
  if (capLamports > 0n) {
    capitalLamports = capLamports;
    cashLamports = capLamports;
  }
  const proto = toSlot(fees.protocol_bps_fallback);
  if (proto !== null) protocolBpsFallback = proto;
  const creator = toSlot(fees.creator_bps_fallback);
  if (creator !== null) creatorBpsFallback = creator;
  const base = toBig(fees.base_fee_lamports);
  if (base > 0n) baseFeeLamports = base;
  const priority = toBig(fees.priority_fee_lamports);
  if (priority > 0n) priorityFeeLamports = priority;
  const orderBps = toSlot(caps.max_order_bps_of_real_reserve);
  if (orderBps !== null && orderBps <= 10_000) maxOrderBpsOfRealReserve = orderBps;
  const perBatch = toSlot(caps.max_orders_per_batch);
  if (perBatch !== null && perBatch > 0) maxOrdersPerBatch = perBatch;
  const open = toSlot(caps.max_open_positions);
  if (open !== null && open > 0) harnessMaxOpenPositions = open;
  // The v2 schema carries no end slot; accept one defensively if a hello ever sends it
  // (end_slot / endSlot / final_slot / window_end_slot, top-level or under `window`).
  const windowObj = isObj(hello.window) ? hello.window : null;
  for (const src of [hello, ...(windowObj ? [windowObj] : [])]) {
    for (const key of ['end_slot', 'endSlot', 'final_slot', 'window_end_slot']) {
      const v = toSlot(src[key]);
      if (v !== null) {
        endSlot = v;
        return;
      }
    }
  }
}

// -------------------------------------------------------------- mint tracking

function mintState(mint: string, slot: number): MintState {
  let m = mints.get(mint);
  if (m === undefined) {
    m = {
      mint,
      createdSlot: null,
      firstSeenSlot: slot,
      lastSeenSlot: slot,
      complete: false,
      virtualQuote: 0n,
      virtualToken: 0n,
      realQuote: 0n,
      realToken: 0n,
      price: 0,
      protocolBps: 0,
      creatorBps: 0,
      buyers: new Set<string>(),
      trades: [],
      samples: [],
      peakRealQuote: 0n,
    };
    mints.set(mint, m);
  }
  return m;
}

function pruneMintWindow(m: MintState, slot: number): void {
  const floor = slot - FLOW_WINDOW_SLOTS;
  while (m.trades.length > 0 && m.trades[0]!.slot < floor) m.trades.shift();
  while (m.trades.length > MAX_FLOW_TRADES) m.trades.shift();
  while (m.samples.length > 0 && m.samples[0]!.slot < floor) m.samples.shift();
  while (m.samples.length > MAX_PRICE_SAMPLES) m.samples.shift();
}

function pushSample(m: MintState, slot: number, price: number): void {
  if (price > 0 && Number.isFinite(price)) m.samples.push({ slot, price });
}

function updateReserves(m: MintState, virtualQuote: bigint, virtualToken: bigint, realQuote: bigint, realToken: bigint, slot: number): void {
  if (virtualQuote > 0n) m.virtualQuote = virtualQuote;
  if (virtualToken > 0n) m.virtualToken = virtualToken;
  if (realQuote > 0n) m.realQuote = realQuote;
  if (realToken > 0n) m.realToken = realToken;
  m.price = priceFromReserves(m.virtualQuote, m.virtualToken, m.realQuote, m.realToken);
  if (m.realQuote > m.peakRealQuote) m.peakRealQuote = m.realQuote;
  m.lastSeenSlot = slot;
}

// ------------------------------------------------------------------- fees
//
// Round-trip fee cost, in bps of the entry size:
//   2 * (protocol_bps + creator_bps)                    -- curve fee on each side
//   + 2 * (base_fee + priority_fee) * 10000 / size      -- fixed fees on each side
// Per-mint fee bps from the latest TradeEvent win over the hello fallbacks.
// The fixed part is why tiny entries are never sent: on a 0.01 SOL order the
// fixed round trip alone is ~210 bps. Entry requires the take-profit target
// (1500 bps) to be at least 3x the whole round-trip cost.

function roundTripCostBps(sizeLamports: bigint, mint: MintState): number {
  if (sizeLamports <= 0n) return Number.POSITIVE_INFINITY;
  const protocolBps = mint.protocolBps > 0 ? mint.protocolBps : protocolBpsFallback;
  const creatorBps = mint.creatorBps > 0 ? mint.creatorBps : creatorBpsFallback;
  const curveBps = 2 * (protocolBps + creatorBps);
  const fixedBps = (2 * Number(txFeeLamports()) * 10_000) / Number(sizeLamports);
  return curveBps + fixedBps;
}

// --------------------------------------------------------------------- flow

function flowStats(m: MintState, slot: number): FlowStats {
  const floor = slot - FLOW_WINDOW_SLOTS;
  const recentFloor = slot - FLOW_RECENT_SLOTS;
  let buyVol = 0n;
  let sellVol = 0n;
  let recentBuy = 0n;
  let recentSell = 0n;
  let priorBuy = 0n;
  let priorSell = 0n;
  let count = 0;
  const sellers = new Set<string>();
  const byBuyer = new Map<string, bigint>();
  const bySeller = new Map<string, bigint>();
  for (const t of m.trades) {
    if (t.slot < floor || t.slot > slot) continue;
    count += 1;
    if (t.isBuy) {
      buyVol += t.sol;
      byBuyer.set(t.user, (byBuyer.get(t.user) ?? 0n) + t.sol);
    } else {
      sellVol += t.sol;
      sellers.add(t.user);
      bySeller.set(t.user, (bySeller.get(t.user) ?? 0n) + t.sol);
    }
    if (t.slot >= recentFloor) {
      if (t.isBuy) recentBuy += t.sol;
      else recentSell += t.sol;
    } else {
      if (t.isBuy) priorBuy += t.sol;
      else priorSell += t.sol;
    }
  }
  let maxBuyShare = 0;
  if (buyVol > 0n) {
    for (const v of byBuyer.values()) {
      const share = Number(v) / Number(buyVol);
      if (share > maxBuyShare) maxBuyShare = share;
    }
  }
  let maxSellShare = 0;
  if (sellVol > 0n) {
    for (const v of bySeller.values()) {
      const share = Number(v) / Number(sellVol);
      if (share > maxSellShare) maxSellShare = share;
    }
  }
  // Sell pressure rising: the recent half's sell share beats the earlier half's
  // by more than the tolerance (only meaningful when both halves traded).
  let rising = false;
  const recentTotal = recentBuy + recentSell;
  const priorTotal = priorBuy + priorSell;
  if (recentTotal > 0n && priorTotal > 0n) {
    const recentShare = Number(recentSell) / Number(recentTotal);
    const priorShare = Number(priorSell) / Number(priorTotal);
    rising = recentShare > priorShare + SELL_PRESSURE_TOLERANCE;
  }
  return { trades: count, buyVol, sellVol, distinctSellers: sellers.size, maxBuyerShare: maxBuyShare, maxSellerShare: maxSellShare, sellPressureRising: rising };
}

// ---------------------------------------------------------------- fill intake

function nextClientId(): string {
  clientCounter += 1;
  return `o${clientCounter}`;
}

function applyFills(batch: Obj, slot: number): void {
  const fills = Array.isArray(batch.fills) ? batch.fills : [];
  for (const raw of fills) {
    if (!isObj(raw)) continue;
    const clientId = typeof raw.client_id === 'string' ? raw.client_id : '';
    const pend = pending.get(clientId);
    if (pend !== undefined) pending.delete(clientId);
    const mint = typeof raw.mint === 'string' ? raw.mint : pend?.mint ?? '';
    if (!mint) continue;
    const side = raw.side === 'buy' || raw.side === 'sell' ? raw.side : pend?.side;
    const status = typeof raw.status === 'string' ? raw.status : '';
    if (status !== 'filled') {
      // Rejected/failed: clear any exit-pending flag so a later batch can retry the exit.
      const own = ownPositions.get(mint);
      if (own !== undefined && side === 'sell') own.exitPending = false;
      continue;
    }
    const quote = toBig(raw.quote_lamports);
    const tokens = toBig(raw.token_amount);
    const txFee = toBig(raw.tx_fee_lamports);
    const fillSlot = toSlot(raw.slot) ?? toSlot(raw.decided_slot) ?? slot;
    if (side === 'buy') {
      if (tokens <= 0n || quote <= 0n) continue;
      const entryPrice = Number(quote) / Number(tokens);
      const ms = mints.get(mint);
      const existing = ownPositions.get(mint);
      if (existing !== undefined) {
        // One position per mint and no adds, so this is only a defensive merge.
        const totalTokens = existing.tokenAmount + tokens;
        existing.entryPrice = totalTokens > 0n ? Number(existing.entryCostLamports + quote) / Number(totalTokens) : entryPrice;
        existing.entryCostLamports += quote;
        existing.tokenAmount = totalTokens;
        if (entryPrice > existing.peakPrice) existing.peakPrice = entryPrice;
      } else {
        ownPositions.set(mint, {
          entryPrice,
          entrySlot: fillSlot,
          peakPrice: entryPrice,
          entryCostLamports: quote + txFee,
          tokenAmount: tokens,
          peakRealQuote: ms?.realQuote ?? 0n,
          exitPending: false,
          exitReason: '',
        });
      }
    } else if (side === 'sell') {
      // Realized PnL: proceeds net of the sell tx fee, minus the cost basis of the tokens sold.
      const own = ownPositions.get(mint);
      const auth = authPositions.get(mint);
      let basis = 0n;
      if (own !== undefined && own.tokenAmount > 0n && tokens > 0n) {
        basis = tokens >= own.tokenAmount ? own.entryCostLamports : (own.entryCostLamports * tokens) / own.tokenAmount;
      } else if (auth !== undefined && auth.tokenAmount > 0n && tokens > 0n) {
        basis = tokens >= auth.tokenAmount ? auth.costLamports : (auth.costLamports * tokens) / auth.tokenAmount;
      }
      const netProceeds = quote > txFee ? quote - txFee : 0n;
      if (basis > 0n || netProceeds > 0n) realizedPnlLamports += netProceeds - basis;
      const reason = pend?.exitReason || own?.exitReason || '';
      if (reason === 'stop') blacklist.add(mint);
      cooldownUntil.set(mint, slot + COOLDOWN_SLOTS);
      ownPositions.delete(mint);
    }
  }
}

/** Reconcile our view with the authoritative account the harness sends in every batch. */
function applyAccount(batch: Obj, slot: number): void {
  const account = isObj(batch.account) ? batch.account : null;
  if (account === null) return;
  const cash = toBig(account.cash_lamports);
  // cash_lamports "0" is a legitimate (if unlikely) value; only adopt a parsed
  // cash when the field is present at all, which toBig already handles.
  if (account.cash_lamports !== undefined) cashLamports = cash;
  const positions = Array.isArray(account.positions) ? account.positions : [];
  const next = new Map<string, AuthPosition>();
  for (const raw of positions) {
    if (!isObj(raw)) continue;
    const mint = typeof raw.mint === 'string' ? raw.mint : '';
    const tokens = toBig(raw.token_amount);
    if (!mint || tokens <= 0n) continue;
    next.set(mint, { tokenAmount: tokens, costLamports: toBig(raw.cost_lamports) });
  }
  authPositions.clear();
  for (const [mint, p] of next) authPositions.set(mint, p);
  // Synthesize/update our position records from the authoritative ones.
  for (const [mint, p] of next) {
    const own = ownPositions.get(mint);
    if (own === undefined) {
      const entryPrice = p.tokenAmount > 0n && p.costLamports > 0n ? Number(p.costLamports) / Number(p.tokenAmount) : 0;
      const ms = mints.get(mint);
      ownPositions.set(mint, {
        entryPrice,
        entrySlot: slot,
        peakPrice: ms !== undefined && ms.price > entryPrice ? ms.price : entryPrice,
        entryCostLamports: p.costLamports,
        tokenAmount: p.tokenAmount,
        peakRealQuote: ms?.realQuote ?? 0n,
        exitPending: false,
        exitReason: '',
      });
    } else {
      own.entryCostLamports = p.costLamports;
      own.tokenAmount = p.tokenAmount;
    }
  }
  // Positions the account no longer holds (harness closes, filled sells) are gone.
  for (const mint of [...ownPositions.keys()]) {
    if (!next.has(mint)) ownPositions.delete(mint);
  }
}

// --------------------------------------------------------------------- pruning

function pruneQuietMints(slot: number): void {
  const held = new Set<string>([...authPositions.keys(), ...ownPositions.keys(), ...blacklist]);
  for (const p of pending.values()) held.add(p.mint);
  for (const [mint, m] of mints) {
    if (!held.has(mint) && m.lastSeenSlot < slot - PRUNE_QUIET_SLOTS) mints.delete(mint);
  }
  if (mints.size > MAX_TRACKED_MINTS) {
    const quiet = [...mints.values()]
      .filter((m) => !held.has(m.mint))
      .sort((a, b) => a.lastSeenSlot - b.lastSeenSlot || (a.mint < b.mint ? -1 : 1));
    let excess = mints.size - MAX_TRACKED_MINTS;
    for (const m of quiet) {
      if (excess <= 0) break;
      mints.delete(m.mint);
      excess -= 1;
    }
  }
  for (const [mint, until] of cooldownUntil) {
    if (until <= slot) cooldownUntil.delete(mint);
  }
}

// ------------------------------------------------------------------- decisions

type Order =
  | { side: 'buy'; client_id: string; mint: string; quote_lamports: string; max_slippage_bps: number }
  | { side: 'sell'; client_id: string; mint: string; token_amount: string; max_slippage_bps: number };

function pendingBuyMints(): Set<string> {
  const s = new Set<string>();
  for (const p of pending.values()) if (p.side === 'buy') s.add(p.mint);
  return s;
}

function pendingSellMints(): Set<string> {
  const s = new Set<string>();
  for (const p of pending.values()) if (p.side === 'sell') s.add(p.mint);
  return s;
}

function decideOrders(slot: number, tradedMints: ReadonlySet<string>): Order[] {
  const orders: Order[] = [];
  const tx = txFeeLamports();
  let freeCash = cashLamports;
  let exposure = 0n;
  for (const p of authPositions.values()) exposure += p.costLamports;
  for (const p of pending.values()) {
    freeCash -= tx;
    if (p.side === 'buy') {
      freeCash -= p.amount;
      exposure += p.amount;
    }
  }
  const buyPending = pendingBuyMints();
  const sellPending = pendingSellMints();
  const committed = new Set<string>([...authPositions.keys(), ...buyPending]);
  const flattenNow = endSlot !== null && endSlot - slot <= FLATTEN_BEFORE_END_SLOTS;
  const noNew = endSlot !== null && endSlot - slot <= NO_NEW_BEFORE_END_SLOTS;

  // 1. Exits first, in mint order (deterministic), for every held position.
  const heldMints = [...authPositions.keys()].sort();
  for (const mint of heldMints) {
    if (orders.length >= maxOrdersPerBatch) break;
    if (sellPending.has(mint)) continue;
    const auth = authPositions.get(mint)!;
    const own = ownPositions.get(mint);
    const ms = mints.get(mint);
    if (ms !== undefined && ms.complete) continue; // the harness closes completed curves itself
    if (own === undefined || own.entryPrice <= 0) continue;
    if (ms !== undefined && ms.price > own.peakPrice) own.peakPrice = ms.price;
    if (ms !== undefined && ms.realQuote > own.peakRealQuote) own.peakRealQuote = ms.realQuote;
    const price = ms?.price ?? 0;
    const gain = price > 0 ? price / own.entryPrice - 1 : 0;

    let reason = '';
    let slippage = SELL_RISK_SLIPPAGE_BPS;
    if (flattenNow) {
      reason = 'end';
    } else if (price > 0 && gain <= -STOP_LOSS) {
      reason = 'stop';
    } else if (price > 0 && gain >= TAKE_PROFIT) {
      reason = 'profit';
      slippage = SELL_PROFIT_SLIPPAGE_BPS;
    } else if (price > 0 && own.peakPrice >= own.entryPrice * (1 + TRAIL_ACTIVATION) && price <= own.peakPrice * (1 - TRAIL_DISTANCE)) {
      reason = 'trail';
      slippage = SELL_PROFIT_SLIPPAGE_BPS;
    } else {
      // Immediate exit if flow reverses hard.
      let hardFlow = false;
      if (ms !== undefined) {
        const flow = flowStats(ms, slot);
        const sellsDominate = flow.sellVol >= HARD_REVERSAL_MIN_SELL_LAMPORTS && flow.sellVol * 2n >= flow.buyVol * 3n;
        const manySellers = flow.distinctSellers >= HARD_REVERSAL_MIN_SELLERS && flow.sellVol > flow.buyVol && flow.sellVol > 0n;
        hardFlow = sellsDominate || manySellers;
      }
      const reserveDropped = own.peakRealQuote > 0n && ms !== undefined && ms.realQuote <= own.peakRealQuote * BigInt(Math.round((1 - RESERVE_SHARP_DROP) * 100)) / 100n;
      if (hardFlow || reserveDropped) {
        reason = 'flow';
      } else if (slot - own.entrySlot >= MAX_HOLD_SLOTS) {
        reason = 'time';
      }
    }
    if (!reason) continue;
    if (freeCash < tx) continue;
    const clientId = nextClientId();
    orders.push({ side: 'sell', client_id: clientId, mint, token_amount: auth.tokenAmount.toString(), max_slippage_bps: slippage });
    pending.set(clientId, { side: 'sell', mint, amount: auth.tokenAmount, decidedSlot: slot, exitReason: reason });
    own.exitPending = true;
    own.exitReason = reason;
    freeCash -= tx;
  }

  // 2. New entries. Global session guards first.
  const warmup = firstSlot !== null && slot - firstSlot < WARMUP_SLOTS;
  const lossStopped = realizedPnlLamports <= -MAX_REALIZED_LOSS_LAMPORTS;
  if (warmup || noNew || flattenNow || lossStopped) return orders;
  if (totalEntries >= MAX_SESSION_ENTRIES) return orders;

  // Candidates: mints that traded in this batch (collected while applying the
  // batch's events, so this never scans every tracked mint), in mint order.
  const candidates = [...tradedMints].sort();
  let entriesThisBatch = 0;
  for (const mint of candidates) {
    if (orders.length >= maxOrdersPerBatch || entriesThisBatch >= MAX_ENTRIES_PER_BATCH) break;
    if (committed.size >= effectiveMaxOpenPositions()) break;
    if (exposure >= MAX_EXPOSURE_LAMPORTS) break;
    if (totalEntries >= MAX_SESSION_ENTRIES) break;
    if (!PUBKEY_RE.test(mint)) continue;
    if (authPositions.has(mint) || buyPending.has(mint) || sellPending.has(mint)) continue;
    if (blacklist.has(mint)) continue;
    const cool = cooldownUntil.get(mint);
    if (cool !== undefined && slot < cool) continue;
    const ms = mints.get(mint)!;
    if (ms.complete) continue;

    // Age window since creation (first-seen slot when no CreateEvent was seen).
    const created = ms.createdSlot ?? ms.firstSeenSlot;
    const age = slot - created;
    if (age < MIN_AGE_SLOTS || age > MAX_AGE_SLOTS) continue;

    // Real reserve band.
    if (ms.realQuote < MIN_REAL_RESERVE_LAMPORTS || ms.realQuote > MAX_REAL_RESERVE_LAMPORTS) continue;

    // Size: about 0.1 SOL, never more than 95% of the harness reserve cap.
    const capLamports = (ms.realQuote * BigInt(maxOrderBpsOfRealReserve) * BUY_CAP_MARGIN_BPS) / (BPS_DENOMINATOR * BPS_DENOMINATOR);
    let size = POSITION_TARGET_LAMPORTS < capLamports ? POSITION_TARGET_LAMPORTS : capLamports;
    if (size > MAX_EXPOSURE_LAMPORTS - exposure) size = MAX_EXPOSURE_LAMPORTS - exposure;
    if (size < MIN_ORDER_LAMPORTS) continue;

    // Fee filter: take-profit target must be at least 3x the round-trip cost.
    if (TAKE_PROFIT * 10_000 < 3 * roundTripCostBps(size, ms)) continue;

    // Distinct buyers and recent flow.
    if (ms.buyers.size < MIN_DISTINCT_BUYERS) continue;
    pruneMintWindow(ms, slot);
    const flow = flowStats(ms, slot);
    if (flow.trades < MIN_WINDOW_TRADES) continue;
    if (flow.buyVol + flow.sellVol < MIN_FLOW_VOLUME_LAMPORTS) continue;
    if (flow.buyVol <= flow.sellVol) continue;
    if (Number(flow.buyVol) / Number(flow.buyVol + flow.sellVol) < MIN_BUY_SHARE) continue;
    if (flow.sellPressureRising) continue;
    if (flow.maxBuyerShare > MAX_BUYER_DOMINANCE) continue;
    if (flow.maxSellerShare > MAX_SELLER_DOMINANCE) continue;

    // Reserve draining fast over the window blocks entry.
    const firstTrade = ms.trades.length > 0 ? ms.trades[0]! : null;
    if (firstTrade !== null && firstTrade.realQuote > 0n && ms.realQuote * 100n < firstTrade.realQuote * BigInt(Math.round((1 - RESERVE_DRAIN_BLOCK) * 100))) continue;

    // Price must sit in a pullback / quiet consolidation near its rolling median.
    if (ms.price <= 0 || ms.samples.length < MIN_PRICE_SAMPLES) continue;
    const med = median(ms.samples.map((s) => s.price));
    if (med <= 0) continue;
    if (ms.price > med * MEDIAN_HIGH || ms.price < med * MEDIAN_LOW) continue;
    const firstSample = ms.samples[0]!;
    if (firstSample.price > 0 && ms.price / firstSample.price - 1 > WINDOW_UP_MAX) continue;
    // One-slot jump: latest price vs the last sample from an earlier slot.
    let prevPrice = 0;
    for (let i = ms.samples.length - 1; i >= 0; i -= 1) {
      if (ms.samples[i]!.slot < slot) {
        prevPrice = ms.samples[i]!.price;
        break;
      }
    }
    if (prevPrice > 0 && ms.price / prevPrice - 1 > ONE_SLOT_JUMP_MAX) continue;

    if (freeCash < size + tx) continue;

    const clientId = nextClientId();
    orders.push({ side: 'buy', client_id: clientId, mint, quote_lamports: size.toString(), max_slippage_bps: BUY_SLIPPAGE_BPS });
    pending.set(clientId, { side: 'buy', mint, amount: size, decidedSlot: slot, exitReason: '' });
    buyPending.add(mint);
    committed.add(mint);
    exposure += size;
    freeCash -= size + tx;
    totalEntries += 1;
    entriesThisBatch += 1;
  }
  return orders;
}

// ---------------------------------------------------------------- batch intake

function applyMarks(batch: Obj, slot: number): void {
  const marks = Array.isArray(batch.marks) ? batch.marks : [];
  for (const raw of marks) {
    if (!isObj(raw)) continue;
    const mint = typeof raw.mint === 'string' ? raw.mint : '';
    if (!mint) continue;
    const mSlot = toSlot(raw.slot) ?? slot;
    const m = mintState(mint, mSlot);
    updateReserves(
      m,
      bigField(raw, ['virtual_quote_reserves', 'virtual_sol_reserves']),
      toBig(raw.virtual_token_reserves),
      bigField(raw, ['real_quote_reserves', 'real_sol_reserves']),
      toBig(raw.real_token_reserves),
      mSlot,
    );
    pushSample(m, mSlot, m.price);
    pruneMintWindow(m, slot);
  }
}

function applyEvents(batch: Obj, slot: number): Set<string> {
  const tradedMints = new Set<string>();
  const events = Array.isArray(batch.events) ? batch.events : [];
  for (const raw of events) {
    if (!isObj(raw)) continue;
    const mint = typeof raw.mint === 'string' ? raw.mint : '';
    if (!mint) continue;
    const eSlot = toSlot(raw.slot) ?? slot;
    const m = mintState(mint, eSlot);
    const kind = typeof raw.event === 'string' ? raw.event : '';
    if (kind === 'CreateEvent') {
      if (m.createdSlot === null) m.createdSlot = eSlot;
      updateReserves(
        m,
        bigField(raw, ['virtual_quote_reserves', 'virtual_sol_reserves']),
        toBig(raw.virtual_token_reserves),
        bigField(raw, ['real_quote_reserves', 'real_sol_reserves']),
        toBig(raw.real_token_reserves),
        eSlot,
      );
      pushSample(m, eSlot, m.price);
      const creatorBps = toBps(raw.creator_fee_bps);
      if (creatorBps > 0) m.creatorBps = creatorBps;
    } else if (kind === 'TradeEvent') {
      updateReserves(
        m,
        bigField(raw, ['virtual_quote_reserves', 'virtual_sol_reserves']),
        toBig(raw.virtual_token_reserves),
        bigField(raw, ['real_quote_reserves', 'real_sol_reserves']),
        toBig(raw.real_token_reserves),
        eSlot,
      );
      const isBuy = raw.is_buy === true;
      const user = typeof raw.user === 'string' ? raw.user : '';
      const sol = bigField(raw, ['sol_amount', 'quote_amount']);
      if (isBuy && user) m.buyers.add(user);
      m.trades.push({ slot: eSlot, user, isBuy, sol, price: m.price, realQuote: m.realQuote });
      pushSample(m, eSlot, m.price);
      tradedMints.add(mint);
      const feeBps = toBps(raw.fee_basis_points);
      if (feeBps > 0) m.protocolBps = feeBps;
      const creatorBps = toBps(raw.creator_fee_basis_points);
      if (creatorBps > 0) m.creatorBps = creatorBps;
    } else if (kind === 'CompleteEvent') {
      m.complete = true;
      m.lastSeenSlot = eSlot;
    } else {
      m.lastSeenSlot = eSlot;
    }
    pruneMintWindow(m, slot);
  }
  return tradedMints;
}

function processBatch(batch: Obj): Order[] {
  const slot = toSlot(batch.slot) ?? 0;
  if (firstSlot === null) firstSlot = slot;
  batchCounter += 1;
  // Fills first, then the authoritative account, then marks and events --
  // the same fold order the SDK shim uses -- so decisions see fresh state.
  applyFills(batch, slot);
  applyAccount(batch, slot);
  applyMarks(batch, slot);
  const tradedMints = applyEvents(batch, slot);
  const orders = decideOrders(slot, tradedMints);
  if (batchCounter % PRUNE_EVERY_BATCHES === 0) pruneQuietMints(slot);
  return orders.slice(0, Math.max(0, maxOrdersPerBatch));
}

// ----------------------------------------------------------------------- main

async function main(): Promise<void> {
  const rl = createInterface({ input: process.stdin, crlfDelay: Infinity });
  for await (const line of rl) {
    const trimmed = line.trim();
    if (trimmed === '') continue;
    let msg: unknown;
    try {
      msg = JSON.parse(trimmed);
    } catch {
      continue; // malformed line: skip it, never crash, never reply to it
    }
    if (!isObj(msg)) continue;
    const type = typeof msg.type === 'string' ? msg.type : '';
    try {
      if (type === 'hello') {
        applyHello(msg);
        continue;
      }
      if (type === 'done') {
        const doneAccount = isObj(msg.account) ? msg.account : null;
        if (doneAccount !== null) {
          cashLamports = toBig(doneAccount.cash_lamports);
        }
        rl.close();
        break;
      }
      if (type === 'batch') {
        const seq = toSlot(msg.seq);
        if (seq === null) continue; // cannot echo an unparseable seq; skip the line
        let orders: Order[] = [];
        try {
          orders = processBatch(msg);
        } catch {
          orders = []; // a failed batch still gets exactly one well-formed reply
        }
        const reply = { type: 'reply', seq, orders };
        process.stdout.write(`${JSON.stringify(reply)}\n`);
        continue;
      }
      // Unknown message types are ignored.
    } catch {
      continue;
    }
  }
}

void main();

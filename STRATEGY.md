# Strategy

`pump-paper-sprint` is a conservative, fee-aware paper bot for pump.fun
bonding curves under the `agent-fun/replay/v2` protocol. It reads the `hello`
config, then one JSON batch per slot on stdin, and answers every batch with
exactly one `reply` line carrying that slot's orders. Starting capital comes
from `hello.capital.lamports` (10 SOL in the competition config) and the score
is net PnL after every fee, so protecting capital beats activity: most slots
produce no orders at all.

All decisions are deterministic functions of slot numbers and the messages
seen: no network, no randomness (client ids are a plain counter `o1`, `o2`,
...), no wall clock. Per-mint state is bounded rolling state only (trades and
price samples inside a 200-slot window, capped lists), and quiet mints are
pruned periodically. Account state (cash and positions) is reconciled from
the authoritative `account` in every batch, with entry price, entry slot and
peak price taken from the protocol `fills`.

## Entry constraints (all must hold)

Evaluated only for mints that traded in the current batch, in mint order:

- **Age window:** slot age since creation (CreateEvent slot, or first-seen
  slot if none) between 100 and 5,000 slots — neither brand new nor stale.
- **Real reserve band:** real SOL reserve between 3 SOL and 28 SOL — not
  near-empty, not already huge (near graduation).
- **Distinct buyers:** at least 12 distinct buyers in the per-mint `buyers`
  Set, and no single buyer over 35% of recent buy volume in the window.
- **Rolling flow (last 200 slots):** at least 10 trades and 0.3 SOL of volume;
  buy volume greater than sell volume with at least a 55% buy share; sell
  pressure not rising (the recent 100-slot sell share may exceed the earlier
  100-slot share by at most 5 points); no single wallet over 50% of recent
  sell volume (a dump blocks entry); real reserve not down 20% or more across
  the window (fast drain blocks entry).
- **Price location:** price inside a pullback / quiet-consolidation band
  around its rolling median (0.85x to 1.06x median, at least 8 price samples),
  never chasing a green candle: skip if price is up more than 15% over the
  recent window, or jumped more than 8% in one slot (latest price vs the last
  sample from an earlier slot).
- **Fee filter:** see below.
- **Session guards:** not in the first 200 warmup slots; no new entries after
  0.3 SOL of realized losses; at most 60 buy orders per session; none within
  600 slots of a hello-revealed end slot; mint not blacklisted (it stopped
  out before) and not in its 300-slot post-exit cooldown; curve not complete.

## Sizing

About 0.1 SOL per entry, capped at 95% of the harness per-order cap
(`max_order_bps_of_real_reserve` of the mint's real SOL reserve, 100 bps =
1% in the competition config), never below 0.01 SOL. At most 3 concurrent
positions (and never more than the harness `max_open_positions`), at most
0.6 SOL total exposure counting pending buys and authoritative position
costs, one position per mint, at most 2 new entries per batch, and never
more orders in a reply than `max_orders_per_batch`. Buys carry 300 bps
slippage tolerance.

## Fee math

Round-trip cost in bps of the entry size:

```
2 * (protocol_bps + creator_bps)                curve fee, each side
+ 2 * (base_fee + priority_fee) * 10000 / size  fixed fees, each side
```

Per-mint `fee_basis_points` / `creator_fee_basis_points` from the latest
TradeEvent win over the hello fallbacks (95 + 30 bps in competition.yaml;
base 5,000 and priority 100,000 lamports). With the fallbacks, curve fees
alone are 250 bps round trip (about 2.5%) and fixed fees add about 21 bps
on a 0.1 SOL order. Entry requires the take-profit target (1,500 bps) to be
at least 3x the round-trip cost, so trades whose fixed fees would eat the
target — tiny orders against small reserves — are never sent.

## Exits (checked every batch, before any entry)

For every held position, in mint order, using the latest mark/trade price
against the fill-derived entry price:

- **Take profit:** +15% from entry price (500 bps sell slippage).
- **Stop loss:** -8% from entry price (1,000 bps sell slippage); a mint that
  stops out is blacklisted for the rest of the session.
- **Trailing stop:** once the peak price is at least +8% over entry, exit if
  price falls 5% from the peak (500 bps sell slippage).
- **Time stop:** exit 1,200 slots after the entry fill slot regardless.
- **Hard flow reversal:** sell volume at least 1.5x buy volume (and at least
  0.2 SOL) over the rolling window, or at least 8 distinct sellers with sell
  volume ahead, or the real reserve down 25%+ from its peak while held.
- **End of window:** if the hello config reveals an end slot, flatten
  everything within 120 slots of it (the v2 schema normally reveals none, so
  the harness's own flatten on `done` remains the backstop).

Risk exits (stop, flow, time, end) use 1,000 bps sell slippage so they can
fill; profit exits use 500 bps. The full authoritative token amount is sold
in one order. After any filled exit the mint cools down for 300 slots;
rejected/failed sells clear the exit-pending flag so the next batch retries.
Realized PnL is booked on filled sells (proceeds net of the sell tx fee minus
cost basis) and drives the 0.3 SOL loss stop for new entries.

## Local tests

Synthetic input built in `/tmp` (not in the repo): a hello line, then batches
at slots 1000–1220 for two mints — GOOD (14 distinct buyers, 12 SOL real
reserve, quiet price near 0.100) and PUMP (same shape, but price steps
0.100 → 0.110 → 0.120 → 0.140, chasing territory) — plus one malformed line
between batches, a filled buy for GOOD (client `o1`), a mark 20% above entry,
a filled take-profit sell, and `done`. Run as `node main.ts < input`.

**Pass 1 result** — asserted programmatically, all passed:

- Exactly one well-formed `reply` per batch (7 replies, seqs 0–6 echoing the
  batch seqs); the malformed line produced no reply and no crash (exit 0).
- Seq 0–3: no orders (creation, then warmup).
- Seq 4 (slot 1200): exactly one buy — GOOD, `o1`, 100,000,000 lamports
  (0.1 SOL), 300 bps slippage. No order for PUMP at any point (+40% over the
  window and a one-step jump over 8% correctly block it).
- Seq 5: exactly one sell — GOOD, all 1,000,000,000 tokens, 500 bps slippage
  (the +20% mark trips the +15% take profit).
- Seq 6: no orders. A second run produced byte-identical output (`diff`
  clean).

The first pass-1 run also caught a scale inconsistency in the synthetic
fixture itself (reserve price vs fill token amount off by 1000x, which made
the exit fire as a stop instead of a take profit); the fixture was corrected
and the take-profit path then verified as above.

**Pass 2** — one improvement from the test/review: entry candidates were
found by scanning every tracked mint on every batch. That scan is now
bounded to the mints that actually traded in the current batch (collected
while applying the batch's events; the comment already specified that set).
The synthetic test was re-run after the edit: output byte-identical to
pass 1, and identical again on a second run.

**Kit check** — the prescribed command
(`node ../pump-kit/<kit>/cli/makefun.mjs check --kit ../pump-kit/<kit> --repo .`)
stops before checking files with "is not in a git repository" (exit 1): no
commit exists yet, which is the expected pre-commit stop. The tool's own
`--worktree` variant, run as a supplement, passes `snapshot` (4 files within
caps), `license_osi` (SPDX MIT) and `entrypoint` (`main.ts` selects node22);
its only failure is `transcripts_present` (no transcript bundle uploaded —
bundling the build sessions is a submission step, outside this task's scope),
with `repo_readme` skipped locally for lack of a remote and weighed at
submission.

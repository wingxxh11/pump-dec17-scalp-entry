// Pump.fun 6h paper sprint bot (Dec 17 entry).
//
// Strategy in one paragraph: a brand-new coin's first prints are mostly
// launch bundles exiting into whoever chases, so this bot ignores every
// coin until it is at least ~100 slots old. From then on it buys only
// when three conditions coincide: the real SOL reserve is deep enough
// that our own exit will not move the curve much, lifetime buy flow
// (measured in SOL, not trade count) clearly dominates sell flow, and
// the price sits in a momentum band above launch — proven, not vertical.
// Stake scales with the coin's real reserve under the per-order cap, one
// position per coin ever, at most five open. Exits are fixed rules:
// stop, take-profit, trailing drop after the trade has worked, and a
// confirm-or-leave timer for trades that go nowhere.
//
// The guardrail needs round trips on 20+ distinct coins in 6 hours. If
// the elapsed-time projection falls short late in the window, only the
// buy-share bar relaxes, in two steps; the reserve floor never does
// (measured: relaxing reserve floods the book with weak coins).
//
// Exit-liquidity ladder (revision, measured on this kit): once a trade
// is up 18%, bank part of it instead of waiting for the full take-profit
// print — half normally, three quarters when the position is large
// against the coin's current real reserve, because that exit is the one
// that moves the curve. The remainder keeps the same take-profit, with a
// looser trailing drop so a banked winner is not shaken out early. A
// one-batch signal-persistence (lag) gate was measured and rejected: it
// cut dev PnL by over 40%, so entries stay same-batch.
//
// Fully deterministic: decisions are pure functions of the event stream.
// Paper money only; nothing here touches real funds.

import { readFileSync } from 'node:fs';
import { runBot } from './vendor/makefun-bot.ts';
import type { Batch, BotState, OrderInput } from './vendor/makefun-bot.ts';

// Knobs live in params.json so local grade sweeps can vary them without
// code edits; the committed params.json is the shipped configuration.
let params: Record<string, unknown> = {};
try {
  params = JSON.parse(readFileSync(new URL('./params.json', import.meta.url), 'utf8'));
} catch {
  params = {};
}
const num = (name: string, fallback: number): number => {
  const v = Number(params[name]);
  return params[name] !== undefined && Number.isFinite(v) ? v : fallback;
};

const MODE = typeof params.PUMP_MODE === 'string' ? params.PUMP_MODE : 'momentum';
const MIN_AGE = num('PUMP_MIN_AGE', 100); // slots before a coin is eligible
const MIN_REAL = num('PUMP_MIN_REAL', 16); // real reserve floor, SOL
const MIN_SHARE = num('PUMP_MIN_SHARE', 0.71); // lifetime buy share of SOL flow (0.705-0.72 plateau on dev, 0.71 peak)
const MOM_LO = num('PUMP_MOM_LO', 1.5); // price / launch price band
const MOM_HI = num('PUMP_MOM_HI', 6.0);
const STAKE_FRAC = num('PUMP_STAKE_FRAC', 0.0095); // stake = frac * real reserve
const STAKE_SOL = num('PUMP_STAKE', 0.2); // used only if STAKE_FRAC is 0
const STOP = num('PUMP_STOP', 0.88);
const TAKE = num('PUMP_TAKE', 1.22);
const TRAIL_ARM = num('PUMP_TRAIL_ARM', 1.15);
const TRAIL_DROP = num('PUMP_TRAIL_DROP', 0.75);
const CONFIRM = num('PUMP_CONFIRM', 450); // slots to prove itself
const CONFIRM_RATIO = num('PUMP_CONFIRM_RATIO', 1.05);
const MAX_OPEN = num('PUMP_MAX_OPEN', 5);
const FRESH = num('PUMP_FRESH', 50); // signal must be a live print
const DIP_PEAK = num('PUMP_DIP_PEAK', 2.2); // dip mode: prior peak multiple
const DIP_LO = num('PUMP_DIP_LO', 0.5); // dip mode: pullback band vs peak
const DIP_HI = num('PUMP_DIP_HI', 0.78);
const FLOW_SHARE = num('PUMP_FLOW_SHARE', 0.55); // flow mode: recent buy share
const LADDER_AT = num('PUMP_LADDER_AT', 1.18); // bank part of a winner here
const LADDER_FRAC = num('PUMP_LADDER_FRAC', 0.5); // fraction banked (deep exit)
const LADDER_FRAC_THIN = num('PUMP_LADDER_FRAC_THIN', 0.75); // thin exit
const LADDER_THIN = num('PUMP_LADDER_THIN', 0.012); // position / real reserve
const LADDER_TRAIL_DROP = num('PUMP_LADDER_TRAIL_DROP', 0.82); // after banking

const LAMPORTS = 1_000_000_000;

interface Coin {
  bornSlot: number;
  launchPrice: number;
  price: number;
  peakPrice: number;
  realSol: number;
  buySol: number;
  sellSol: number;
  recentSides: boolean[]; // true = buy, last 24 trades
  lastTradeSlot: number;
  traded: boolean;
}

interface Position {
  entryPrice: number;
  entrySlot: number;
  peakRatio: number;
  exitSent: boolean;
  ladderDone: boolean; // partial bank already filled
  partialSent: boolean; // partial bank order in flight
}

const coins = new Map<string, Coin>();
const held = new Map<string, Position>();
const pending = new Set<string>();
const distinct = new Set<string>();
let firstSlot = -1;

const priceOf = (quote: string, token: string): number => {
  const t = Number(BigInt(token));
  return t === 0 ? 0 : Number(BigInt(quote)) / t;
};

function freshCoin(slot: number, price: number): Coin {
  return {
    bornSlot: slot, launchPrice: price, price, peakPrice: price,
    realSol: 0, buySol: 0, sellSol: 0, recentSides: [],
    lastTradeSlot: slot, traded: false,
  };
}

function observe(batch: Batch): void {
  for (const ev of batch.events) {
    if (ev.event === 'CreateEvent') {
      coins.set(ev.mint, freshCoin(ev.slot,
        priceOf(ev.virtual_quote_reserves, ev.virtual_token_reserves)));
    } else if (ev.event === 'TradeEvent') {
      let coin = coins.get(ev.mint);
      if (!coin) {
        // First seen via a trade: anchor at this print, age from now
        // (conservative — it must still age MIN_AGE slots for us).
        coin = freshCoin(ev.slot,
          priceOf(ev.virtual_quote_reserves, ev.virtual_token_reserves));
        coins.set(ev.mint, coin);
      }
      coin.price = priceOf(ev.virtual_quote_reserves, ev.virtual_token_reserves);
      if (coin.price > coin.peakPrice) coin.peakPrice = coin.price;
      coin.realSol = Number(BigInt(ev.real_quote_reserves)) / LAMPORTS;
      const sol = Number(BigInt(ev.quote_amount)) / LAMPORTS;
      if (ev.is_buy) coin.buySol += sol; else coin.sellSol += sol;
      coin.lastTradeSlot = ev.slot;
      coin.recentSides.push(ev.is_buy);
      if (coin.recentSides.length > 24) coin.recentSides.shift();
    }
  }
  for (const fill of batch.fills) {
    if (fill.status !== 'filled') {
      if (fill.side === 'buy') pending.delete(fill.mint);
      continue;
    }
    if (fill.side === 'buy') {
      pending.delete(fill.mint);
      const coin = coins.get(fill.mint);
      held.set(fill.mint, {
        entryPrice: coin ? coin.price : 0,
        entrySlot: fill.slot, peakRatio: 1, exitSent: false,
        ladderDone: false, partialSent: false,
      });
      distinct.add(fill.mint);
    } else {
      const pos = held.get(fill.mint);
      if (pos && pos.partialSent && !pos.exitSent) {
        // The ladder bank filled; the remainder is still ours to manage.
        pos.partialSent = false;
        pos.ladderDone = true;
      } else {
        held.delete(fill.mint);
      }
    }
  }
}

// Late-window guardrail insurance: relax only the buy-share bar, and
// only when the distinct-coin projection misses the 20-coin minimum.
// ~54k slots in 6h at ~2.5 slots/s.
function shareRelax(slot: number): number {
  if (firstSlot < 0) return 0;
  const elapsed = slot - firstSlot;
  if (elapsed < 26000) return 0;
  const done = distinct.size;
  const projected = done + (done / Math.max(1, elapsed)) * (54000 - elapsed);
  if (projected >= 24) return 0;
  return projected >= 20 ? 0.05 : 0.1;
}

function signal(coin: Coin, slot: number, relax: number): boolean {
  if (coin.traded) return false;
  if (slot - coin.bornSlot < MIN_AGE) return false;
  if (slot - coin.lastTradeSlot > FRESH) return false; // stale print
  if (coin.realSol < MIN_REAL) return false;
  const flow = coin.buySol + coin.sellSol;
  if (flow <= 0 || coin.launchPrice <= 0) return false;
  if (coin.buySol / flow < MIN_SHARE - relax) return false;
  const multiple = coin.price / coin.launchPrice;
  if (MODE === 'dip') {
    if (coin.peakPrice / coin.launchPrice < DIP_PEAK) return false;
    const pullback = coin.price / coin.peakPrice;
    return pullback >= DIP_LO && pullback <= DIP_HI;
  }
  if (multiple < MOM_LO || multiple > MOM_HI) return false;
  if (MODE === 'flow') {
    if (coin.recentSides.length < 12) return false;
    const recent = coin.recentSides.filter(Boolean).length / coin.recentSides.length;
    if (recent < FLOW_SHARE) return false;
  }
  return true;
}

function onBatch(state: BotState, batch: Batch): OrderInput[] {
  if (firstSlot < 0) firstSlot = batch.slot;
  observe(batch);
  const orders: OrderInput[] = [];

  // Exits first, full size, one sell per position.
  for (const [mint, pos] of held) {
    if (pos.exitSent || pos.entryPrice <= 0) continue;
    const coin = coins.get(mint);
    const holding = state.positions.get(mint);
    if (!coin || !holding) continue;
    const ratio = coin.price / pos.entryPrice;
    if (ratio > pos.peakRatio) pos.peakRatio = ratio;
    const age = batch.slot - pos.entrySlot;
    // Depth-aware ladder: price our exit against the curve we exit into.
    if (!pos.ladderDone && !pos.partialSent && ratio >= LADDER_AT && ratio < TAKE) {
      const posSol = (Number(BigInt(holding.token_amount)) * coin.price) / LAMPORTS;
      const depthFrac = coin.realSol > 0 ? posSol / coin.realSol : 1;
      const frac = depthFrac > LADDER_THIN ? LADDER_FRAC_THIN : LADDER_FRAC;
      const amount = BigInt(Math.floor(Number(BigInt(holding.token_amount)) * frac));
      if (amount > 0n) {
        pos.partialSent = true;
        orders.push({
          side: 'sell', mint,
          token_amount: amount, max_slippage_bps: 1500,
        });
        continue;
      }
    }
    const trailDrop = pos.ladderDone ? LADDER_TRAIL_DROP : TRAIL_DROP;
    const leave =
      ratio <= STOP ||
      ratio >= TAKE ||
      (pos.peakRatio >= TRAIL_ARM && ratio <= pos.peakRatio * trailDrop) ||
      (age >= CONFIRM && ratio < CONFIRM_RATIO);
    if (leave) {
      pos.exitSent = true;
      orders.push({
        side: 'sell', mint,
        token_amount: holding.token_amount, max_slippage_bps: 1500,
      });
    }
  }

  // Entries: rank qualifying coins by flow dominance weighted by depth.
  if (held.size + pending.size < MAX_OPEN) {
    const relax = shareRelax(batch.slot);
    const ranked: { mint: string; coin: Coin; score: number }[] = [];
    for (const [mint, coin] of coins) {
      if (held.has(mint) || pending.has(mint)) continue;
      if (!signal(coin, batch.slot, relax)) continue;
      const share = coin.buySol / Math.max(1e-9, coin.buySol + coin.sellSol);
      ranked.push({ mint, coin, score: share * Math.min(coin.realSol, 40) });
    }
    ranked.sort((a, b) => b.score - a.score);
    let budget = Number(state.cash) / LAMPORTS - 0.05;
    const capBps = state.hello.caps.max_order_bps_of_real_reserve;
    for (const { mint, coin } of ranked) {
      if (held.size + pending.size >= MAX_OPEN) break;
      const capSol = (coin.realSol * capBps) / 10000;
      const wanted = STAKE_FRAC > 0 ? coin.realSol * STAKE_FRAC : STAKE_SOL;
      const stake = Math.min(wanted, capSol * 0.95);
      if (stake < 0.02 || stake > budget) continue;
      coin.traded = true;
      pending.add(mint);
      budget -= stake;
      orders.push({
        side: 'buy', mint,
        quote_lamports: BigInt(Math.floor(stake * LAMPORTS)),
        max_slippage_bps: 1500,
      });
    }
  }

  return orders.slice(0, state.hello.caps.max_orders_per_batch);
}

await runBot({ onBatch });

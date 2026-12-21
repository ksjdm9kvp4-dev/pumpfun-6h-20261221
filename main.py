"""Pump.fun 6-hour paper sprint bot (agent-fun/replay/v2, Python).

Strategy: mean reversion after a drawdown on matured bonding curves.

A curve that ran up, then dropped 28-55% from its recent (2500-slot) high
while still holding a moderate amount of real SOL, tends to bounce part of
the way back when buyers step in again. Entry requires the curve to be at
least 800 slots old (fresh launches are dominated by bundled wallets that
dump), the high to have come with real liquidity, at least 4 buys among
the last 6 trades with the latest trade a buy, positive net SOL flow over
the last 40 slots, and no meaningful creator selling. Chasing strength
instead was tested on the dev window and lost consistently; buying the
dip with confirmed re-entry flow did not.

Sizing starts at 0.18 SOL and adds 0.30 SOL tranches (each within the
1%-of-real-reserve cap) only while the position is near break-even or
better and flow stays positive, up to 1.2 SOL per position. Exits sell
the whole position on the first of: take profit at +30% of cost, a 12%
stop loss, an 18% trailing stop from the peak liquidation value once the
trade has been in profit, a sharp negative flow fade, a large sell into
the position, or a 300-slot time limit (700 while clearly in profit).

Guardrail pacing: the competition needs round trips of at least 0.01 SOL
on at least 20 coins. If completed round trips lag a pace that reaches
30 coins well before the window ends, the bot opens one tiny probe round
trip (0.012 SOL) on a liquid curve with non-negative recent flow and
sells it as soon as the buy lands.

Deterministic: no clock, no randomness, no I/O; iteration only over
insertion-ordered dicts fed by the batch stream.
"""

import os
import sys
from collections import deque

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "vendor"))

import makefun_bot  # noqa: E402

SOL = 1_000_000_000
CURVE_FEE = 0.0125  # protocol + creator fee, for liquidation estimates

# Entry signal
WINDOW = 40            # recent-flow window (slots)
HIGH_WINDOW = 2500     # lookback for the recent high
MIN_AGE = 800          # slots since CreateEvent before an entry is allowed
MIN_RQ_SOL = 3.0       # real SOL reserve bounds at entry
MAX_RQ_SOL = 70.0
DD_MIN = 0.28          # drawdown from the recent high, lower bound
DD_MAX = 0.55          # ... and upper bound (a collapse is not a dip)
MIN_HIGH_RQ_SOL = 4.0  # real SOL the curve held at its recent high
MIN_RECENT_BUYS = 4    # buys among the last RECENT_TRADES trades
RECENT_TRADES = 6
MIN_FLOW_SOL = 0.2     # net SOL flow over WINDOW slots
MAX_CREATOR_SELL_SOL = 0.5

# Sizing
INITIAL_SOL = 0.18
ADD_SOL = 0.30
STAKE_SOL = 1.2        # most SOL committed to one position
MIN_BUY_SOL = 0.01
MAX_EXPOSURE_SOL = 7.0
BUY_SLIP_BPS = 1200
SELL_SLIP_BPS = 10_000

# Exits
STOP_LOSS = 0.12
TRAIL = 0.18
TRAIL_ARM = 0.08       # trailing stop arms once value >= cost * 1.08
TAKE_PROFIT = 0.30
FADE_WINDOW = 15
FADE_NET_SOL = -1.5
BIG_SELL_SOL = 2.0
MAX_HOLD = 300         # slots; extended while clearly in profit
MAX_HOLD_UP = 700
COOLDOWN = 300
MAX_ENTRIES_PER_MINT = 2

# Guardrail probes
PROBE_SOL = 0.012
TARGET_ROUND_TRIPS = 30
PACE_SLOTS = 43_200    # reach the target by ~80% of a 6h window


class Tape:
    __slots__ = ("created", "creator", "trades", "entries", "last_exit", "creator_sold")

    def __init__(self):
        self.created = None
        self.creator = None
        self.trades = deque()  # (slot, is_buy, sol, user, price, real_quote_sol)
        self.entries = 0
        self.last_exit = -10**12
        self.creator_sold = 0.0


class Held:
    __slots__ = ("opened", "peak", "invested", "exiting", "filled", "last_add_price", "last_value")

    def __init__(self, opened, invested, price):
        self.opened = opened
        self.peak = 0.0
        self.invested = invested
        self.exiting = False
        self.filled = False
        self.last_add_price = price
        self.last_value = 0.0


tapes = {}
held = {}
probes = set()          # mints with a probe round trip in flight
bought_coins = set()    # mints with a filled buy
round_trip_coins = set()
first_slot = None
batch_count = 0


def tape_of(mint):
    t = tapes.get(mint)
    if t is None:
        t = Tape()
        tapes[mint] = t
    return t


def flow(t, now, window):
    net = 0.0
    for slot, is_buy, sol, _user, _price, _rq in reversed(t.trades):
        if slot <= now - window:
            break
        net += sol if is_buy else -sol
    return net


def entry_signal(t, now, rq_sol):
    if rq_sol < MIN_RQ_SOL or rq_sol > MAX_RQ_SOL:
        return False
    if t.created is None or now - t.created < MIN_AGE:
        return False
    if t.creator_sold > MAX_CREATOR_SELL_SOL:
        return False
    if not t.trades:
        return False
    price = t.trades[-1][4]
    high = 0.0
    high_rq = 0.0
    for slot, _buy, _sol, _user, p, rq in t.trades:
        if slot <= now - HIGH_WINDOW:
            continue
        if p > high:
            high = p
            high_rq = rq
    if high <= 0 or high_rq < MIN_HIGH_RQ_SOL:
        return False
    dd = 1.0 - price / high
    if dd < DD_MIN or dd > DD_MAX:
        return False
    recent = list(t.trades)[-RECENT_TRADES:]
    if not recent[-1][1]:
        return False
    if sum(1 for tr in recent if tr[1]) < MIN_RECENT_BUYS:
        return False
    if flow(t, now, WINDOW) < MIN_FLOW_SOL:
        return False
    return True


def on_batch(state, batch):
    global first_slot, batch_count
    now = batch["slot"]
    if first_slot is None:
        first_slot = now
    batch_count += 1

    for f in batch["fills"]:
        cid = f["client_id"]
        if f["status"] == "filled" and not cid.startswith("_"):
            if f["side"] == "buy":
                bought_coins.add(f["mint"])
            elif f["mint"] in bought_coins:
                round_trip_coins.add(f["mint"])

    traded = []
    traded_set = set()
    big_sell = set()
    for e in batch["events"]:
        kind = e["event"]
        mint = e["mint"]
        if kind == "CreateEvent":
            t = tape_of(mint)
            t.created = e["slot"]
            t.creator = e.get("creator") or e.get("user")
        elif kind == "TradeEvent":
            t = tape_of(mint)
            sol = int(e["sol_amount"]) / SOL
            vq = int(e["virtual_quote_reserves"])
            vt = int(e["virtual_token_reserves"])
            price = vq / vt if vt else 0.0
            t.trades.append((e["slot"], bool(e["is_buy"]), sol, e["user"], price,
                             int(e["real_quote_reserves"]) / SOL))
            if not e["is_buy"] and t.creator is not None and e["user"] == t.creator:
                t.creator_sold += sol
            if mint not in traded_set:
                traded_set.add(mint)
                traded.append(mint)
            if not e["is_buy"] and sol >= BIG_SELL_SOL:
                big_sell.add(mint)

    keep_from = now - HIGH_WINDOW - 5
    for mint in traded:
        dq = tapes[mint].trades
        while dq and dq[0][0] <= keep_from:
            dq.popleft()

    # Bound memory: drop stale tapes that are neither held nor probed.
    if batch_count % 4000 == 0:
        stale = [
            m for m, t in tapes.items()
            if m not in held and m not in probes and m not in state.positions
            and (not t.trades or t.trades[-1][0] <= now - 3000)
            and now - t.last_exit > COOLDOWN
        ]
        for m in stale:
            del tapes[m]

    marks = {m["mint"]: m for m in batch["marks"]}
    pending_by_mint = {}
    sell_pending = set()
    for po in state.pending.values():
        m = po.order["mint"]
        pending_by_mint[m] = pending_by_mint.get(m, 0) + 1
        if po.order["side"] == "sell":
            sell_pending.add(m)

    orders = []
    cap_orders = state.hello["caps"]["max_orders_per_batch"]
    tx_sol = state.tx_fee_lamports() / SOL

    # Exits first.
    for mint in list(held.keys()):
        h = held[mint]
        pos = state.positions.get(mint)
        curve = state.curves.get(mint)
        if pos is None:
            if mint not in pending_by_mint:
                del held[mint]
                t = tape_of(mint)
                if h.filled:
                    t.last_exit = now
                else:
                    t.entries = max(0, t.entries - 1)
            continue
        h.filled = True
        if curve is None or curve.complete:
            continue
        mk = marks.get(mint)
        vq = int(mk["virtual_quote_reserves"]) if mk else curve.virtual_quote_reserves
        vt = int(mk["virtual_token_reserves"]) if mk else curve.virtual_token_reserves
        tokens = pos.token_amount
        if vt + tokens <= 0:
            continue
        value = (tokens * vq / (vt + tokens) / SOL) * (1.0 - CURVE_FEE) - tx_sol
        cost = pos.cost_lamports / SOL
        if value > h.peak:
            h.peak = value
        h.last_value = value
        exit_now = h.exiting
        if not exit_now and cost > 0 and value >= cost * (1.0 + TAKE_PROFIT):
            exit_now = True
        if not exit_now and cost > 0 and value < cost * (1.0 - STOP_LOSS):
            exit_now = True
        if not exit_now and cost > 0 and h.peak >= cost * (1.0 + TRAIL_ARM) \
                and value < h.peak * (1.0 - TRAIL):
            exit_now = True
        if not exit_now and flow(tape_of(mint), now, FADE_WINDOW) < FADE_NET_SOL \
                and value < cost * 1.10:
            exit_now = True
        if not exit_now and mint in big_sell and h.peak > 0 and value < h.peak * 0.92:
            exit_now = True
        age = now - h.opened
        if not exit_now and age > MAX_HOLD and value < cost * 1.10:
            exit_now = True
        if not exit_now and age > MAX_HOLD_UP:
            exit_now = True
        if not exit_now:
            continue
        h.exiting = True
        if mint in sell_pending or len(orders) >= cap_orders:
            continue
        orders.append({"side": "sell", "mint": mint, "token_amount": tokens,
                       "max_slippage_bps": SELL_SLIP_BPS})
        sell_pending.add(mint)

    # Probe exits: sell the whole probe as soon as its buy has landed.
    for mint in list(probes):
        pos = state.positions.get(mint)
        curve = state.curves.get(mint)
        if pos is None:
            if mint not in pending_by_mint:
                probes.discard(mint)
            continue
        if curve is None or curve.complete or mint in sell_pending:
            continue
        if len(orders) >= cap_orders:
            break
        orders.append({"side": "sell", "mint": mint, "token_amount": pos.token_amount,
                       "max_slippage_bps": SELL_SLIP_BPS})
        sell_pending.add(mint)

    # Entries and adds.
    free = state.free_cash_lamports() / SOL
    # Sells decided above do not free cash yet; buys decided here do consume it.
    for o in orders:
        if o["side"] == "buy":
            free -= o["quote_lamports"] / SOL + tx_sol
        else:
            free -= tx_sol
    slots_left = state.hello["caps"]["max_open_positions"] - state.committed_position_count()
    exposure = 0.0
    for mint, h in held.items():
        pos = state.positions.get(mint)
        exposure += max(h.invested, (pos.cost_lamports / SOL) if pos else 0.0)

    for mint in traded:
        if len(orders) >= cap_orders:
            break
        curve = state.curves.get(mint)
        if curve is None or curve.complete:
            continue
        if mint in pending_by_mint or mint in probes:
            continue
        t = tapes[mint]
        h = held.get(mint)
        if curve.virtual_token_reserves <= 0:
            continue
        price = curve.virtual_quote_reserves / curve.virtual_token_reserves
        rq_sol = curve.real_quote_reserves / SOL
        if h is None:
            if slots_left <= 0:
                continue
            if t.entries >= MAX_ENTRIES_PER_MINT or now - t.last_exit < COOLDOWN:
                continue
            if not entry_signal(t, now, rq_sol):
                continue
            want = INITIAL_SOL
        else:
            if h.exiting or not h.filled or h.invested >= STAKE_SOL - MIN_BUY_SOL:
                continue
            pos = state.positions.get(mint)
            if pos is None:
                continue
            if h.last_value < (pos.cost_lamports / SOL) * 0.94:
                continue
            if flow(t, now, WINDOW) < MIN_FLOW_SOL:
                continue
            if rq_sol > MAX_RQ_SOL:
                continue
            want = min(ADD_SOL, STAKE_SOL - h.invested)
        cap_sol = state.max_buy_lamports(mint) / SOL
        amount = min(cap_sol, want, MAX_EXPOSURE_SOL - exposure, free - tx_sol)
        if amount < MIN_BUY_SOL:
            continue
        lamports = int(amount * SOL)
        orders.append({"side": "buy", "mint": mint, "quote_lamports": lamports,
                       "max_slippage_bps": BUY_SLIP_BPS})
        free -= amount + tx_sol
        exposure += amount
        if h is None:
            held[mint] = Held(now, amount, price)
            t.entries += 1
            slots_left -= 1
        else:
            h.invested += amount
            h.last_add_price = price

    # Guardrail pacing probe.
    elapsed = now - first_slot
    expected = TARGET_ROUND_TRIPS * min(1.0, elapsed / PACE_SLOTS)
    if not probes and slots_left > 0 and len(round_trip_coins) < expected \
            and len(orders) < cap_orders and free >= PROBE_SOL + 2 * tx_sol:
        min_rq = PROBE_SOL * 10_000 / state.hello["caps"]["max_order_bps_of_real_reserve"]
        for mint in traded:
            if mint in held or mint in probes or mint in pending_by_mint:
                continue
            if mint in bought_coins:
                continue
            curve = state.curves.get(mint)
            if curve is None or curve.complete:
                continue
            if curve.real_quote_reserves / SOL < min_rq * 1.5:
                continue
            if flow(tapes[mint], now, FADE_WINDOW) < 0:
                continue
            lamports = int(PROBE_SOL * SOL)
            if lamports > state.max_buy_lamports(mint):
                continue
            orders.append({"side": "buy", "mint": mint, "quote_lamports": lamports,
                           "max_slippage_bps": BUY_SLIP_BPS})
            probes.add(mint)
            break

    return orders


if __name__ == "__main__":
    makefun_bot.run(on_batch)

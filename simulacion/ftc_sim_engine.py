"""
Motor de referencia de la simulación de Funded Traders Club (/simulacion).
Reconstruido por observación (caja negra) el 2026-12-04. No es el código original.

Uso:  python3 -I ftc_sim_engine.py   -> corre los tests contra los casos observados.
"""
from dataclasses import dataclass, field
from typing import List, Optional
import random


# ----------------------------------------------------------------------------
# Modelo de datos
# ----------------------------------------------------------------------------
@dataclass
class Trade:
    date: str            # 'YYYY-MM-DD' (zona horaria del usuario)
    pnl: float           # USD, con signo
    time: str = "00:00"  # 'HH:MM' desempata el orden dentro del día
    result: str = "tp"   # tp | sl | manual | be (solo etiqueta)
    instrument: str = "MNQ"
    direction: str = "long"
    screenshot: bool = True   # obligatoria en fuente Manual
    note: str = ""


@dataclass
class Payout:
    date: str
    split: float = 0.90      # 0.80 o 0.90
    time: str = "99:99"      # un retiro del mismo día va DESPUÉS de los trades
    gross: Optional[float] = None  # monto bruto FIJADO al crear el retiro (la web no lo recalcula)


@dataclass
class Account:
    kind: str                      # 'challenge' | 'funded'
    balance0: float = 50_000
    target: float = 3_000
    dd: float = 2_000              # drawdown trailing
    cost: float = 100              # solo challenges
    consistency: float = 0.50      # 0.50 | 0.40
    risk: str = "low"              # etiqueta ("low"/"high"), solo para agrupar
    averaging: bool = False        # etiqueta "estrategia con promediadas"
    source: str = "manual"         # manual | auto | replay | backtest
    trades: List[Trade] = field(default_factory=list)
    payouts: List[Payout] = field(default_factory=list)

    MAX_PAYOUTS = 4
    WIN_DAYS_FOR_PAYOUT = 5
    PAYOUT_SHARE = 0.50            # % de la ganancia no retirada


@dataclass
class State:
    balance: float
    floor: float
    burned: bool
    passed: bool
    total_profit: float            # ganancia acumulada (sin descontar retiros)
    best_day: float
    consistency_pct: Optional[float]
    day_closes: dict
    winning_days_since_payout: int
    payouts_done: int
    gross_withdrawn: float
    net_received: float
    available_gross: float
    available_net: float
    burn_event: Optional[str] = None


# ----------------------------------------------------------------------------
# Motor: reproduce todos los eventos en orden cronológico
# ----------------------------------------------------------------------------
def replay(acc: Account) -> State:
    events = [(t.date, t.time, 0, t) for t in acc.trades] + \
             [(p.date, p.time, 1, p) for p in acc.payouts]
    events.sort(key=lambda e: (e[0], e[1], e[2]))

    balance = acc.balance0
    max_close = acc.balance0
    burned = passed = False
    burn_event = None
    day_pnl: dict = {}
    day_close: dict = {}
    total_profit = 0.0
    gross_wd = net_rx = 0.0
    payouts_done = 0
    win_days = 0
    counted_days = set()     # días ya evaluados para el contador de días ganadores
    floor = acc.balance0 - acc.dd

    def current_floor():
        # piso = mayor CIERRE DIARIO - dd, con tope en el balance inicial
        return min(acc.balance0, max_close - acc.dd)

    last_day = None

    def close_day(d):
        nonlocal max_close, win_days
        if d is None:
            return
        if day_pnl.get(d, 0) > 0 and d not in counted_days:
            win_days += 1
        counted_days.add(d)

    for date, _t, kind, ev in events:
        if burned or passed and acc.kind == "challenge":
            break  # cuenta cerrada: no entran más eventos
        if kind == 0:
            if last_day is not None and date != last_day:
                close_day(last_day)
            last_day = date
            balance += ev.pnl
            total_profit += ev.pnl
            day_pnl[date] = day_pnl.get(date, 0) + ev.pnl
            day_close[date] = balance
            # piso mostrado: mayor CIERRE DIARIO (incluye el cierre parcial del día en curso)
            prev = [v for d, v in day_close.items() if d != date]
            floor_check = min(acc.balance0, max([acc.balance0] + prev) - acc.dd)
            max_close = max([acc.balance0] + list(day_close.values()))
            floor = current_floor()
            if balance < floor_check:    # quiebre evaluado TRADE A TRADE (vs cierres de días previos)
                burned, burn_event = True, f"{date} {ev.pnl:+}"
                break
            if acc.kind == "challenge":
                best = max(day_pnl.values())
                if total_profit >= acc.target and best <= acc.consistency * total_profit:
                    passed = True
        else:
            if last_day is not None:
                close_day(last_day)
                last_day = date  # el contador se evalúa a cierre de día
            avail = acc.PAYOUT_SHARE * (total_profit - gross_wd)
            gross = ev.gross if ev.gross is not None else avail
            balance -= gross
            gross_wd += gross
            net_rx += gross * ev.split
            payouts_done += 1
            win_days = 0                      # el contador se resetea
            counted_days = set(day_pnl.keys())  # los días previos ya no cuentan
    close_day(last_day)

    best = max(day_pnl.values()) if day_pnl else 0.0
    cons = (best / total_profit) if total_profit > 0 else None
    avail_gross = acc.PAYOUT_SHARE * (total_profit - gross_wd)
    can_payout = (acc.kind == "funded" and not burned and
                  win_days >= acc.WIN_DAYS_FOR_PAYOUT and
                  payouts_done < acc.MAX_PAYOUTS and avail_gross > 0)
    return State(balance=balance, floor=current_floor(), burned=burned, passed=passed,
                 total_profit=total_profit, best_day=best, consistency_pct=cons,
                 day_closes=day_close, winning_days_since_payout=win_days,
                 payouts_done=payouts_done, gross_withdrawn=gross_wd, net_received=net_rx,
                 available_gross=avail_gross if can_payout else 0.0,
                 available_net=avail_gross * 0.90 if can_payout else 0.0,
                 burn_event=burn_event)


def consistency_needed_profit(best_day: float, pct: float) -> float:
    """Beneficio total mínimo para que la consistencia se cumpla."""
    return best_day / pct


# ----------------------------------------------------------------------------
# KPIs del tablero
# ----------------------------------------------------------------------------
def dashboard(challenges: List[Account], fundeds: List[Account]) -> dict:
    states_c = [replay(a) for a in challenges]
    states_f = [replay(a) for a in fundeds]
    gasto = sum(a.cost for a in challenges)            # la funded no cobra
    retiros = sum(s.net_received for s in states_f)    # neto cobrado
    return {
        "gasto": gasto,
        "cuentas_creadas": len(challenges) + len(fundeds),
        "retiros": retiros,
        "funded": len(fundeds),
        "roi": retiros - gasto,
        "quemadas": sum(s.burned for s in states_c + states_f),
        "challenges_pasados": sum(s.passed for s in states_c),
    }


# ----------------------------------------------------------------------------
# Calculadoras de las sub-páginas
# ----------------------------------------------------------------------------
def cuanto_cuesta(n_evals, pass_rate, price, activation):
    funded = round(n_evals * pass_rate)
    total = n_evals * price + funded * activation
    return {
        "gasto_total": total,
        "cuentas_fondeadas": funded,
        "costo_por_funded": total / funded if funded else None,
        "prob_ninguna": (1 - pass_rate) ** n_evals,
    }


def breakeven_activation(price_with_fee, activation, price_no_fee):
    """Efectividad por encima de la cual conviene la cuenta SIN fee."""
    return (price_no_fee - price_with_fee) / activation


def bankroll(pass_rate, cost, payout_rate, payouts_per_acct, payout_avg, bankroll_usd):
    ev = pass_rate * payout_rate * payouts_per_acct * payout_avg - cost
    n = int(bankroll_usd // cost)
    return {
        "beneficio_esperado_intento": ev,
        "intentos": n,
        "ganarias": ev * n,
        "roi_por_dolar": ev / cost,
        "coste_real_por_funded": cost / pass_rate,
        "prob_al_menos_1_funded": 1 - (1 - pass_rate) ** n,
        "prob_fundir_bankroll": (1 - pass_rate) ** n,
    }


def pass_rate_mc(win_rate, rr, risk_pct, target_pct, dd_pct, trailing=True,
                 n_accounts=20_000, max_trades=2_000, seed=1):
    """Monte Carlo propio. Calza la matriz de la web (58/24/85/99 exactos en las celdas probadas,
    +-2 pts en el resto) usando piso = pico - DD sin tope y sin límite de operaciones."""
    rnd = random.Random(seed)
    risk, win, tgt, dd = risk_pct, risk_pct * rr, target_pct, dd_pct
    passed = 0
    for _ in range(n_accounts):
        eq = peak = 0.0
        for _ in range(max_trades):
            eq += win if rnd.random() < win_rate else -risk
            peak = max(peak, eq)
            floor = (peak - dd) if trailing else -dd   # trailing SIN tope en este simulador
            if eq >= tgt:
                passed += 1
                break
            if eq <= floor:
                break
    return passed / n_accounts


# ----------------------------------------------------------------------------
# Tests = casos reales observados en la web
# ----------------------------------------------------------------------------
def _approx(a, b, tol=0.51):
    assert abs(a - b) <= tol, (a, b)


def run_tests():
    # 1) Challenge 50K/3000/2000, consistencia 50%: trailing sobre cierre diario
    c = Account("challenge", trades=[Trade("2026-12-04", 500, "09:00"),
                                      Trade("2026-12-04", -300, "10:00")])
    s = replay(c); assert (s.balance, s.floor) == (50_200, 48_200)
    c.trades.append(Trade("2026-12-05", 400))
    s = replay(c); assert (s.balance, s.floor) == (50_600, 48_600)
    _approx(s.consistency_pct, 400 / 600, 0.001)
    c.trades.append(Trade("2026-12-06", 1500))
    s = replay(c); assert (s.balance, s.floor) == (52_100, 50_000)      # tope = balance inicial
    c.trades.append(Trade("2026-12-07", 900))
    s = replay(c); assert s.passed and s.consistency_pct == 0.5         # borde inclusivo

    # 2) Challenge 40%: objetivo alcanzado pero no pasa hasta 2000/0.40 = 5000
    c = Account("challenge", consistency=0.40, trades=[
        Trade("2026-12-04", 2000), Trade("2026-12-05", 1000)])
    s = replay(c); assert s.total_profit == 3000 and not s.passed
    c.trades += [Trade("2026-12-06", 1000)]
    assert not replay(c).passed
    c.trades += [Trade("2026-12-07", 1000)]
    assert replay(c).passed and consistency_needed_profit(2000, 0.40) == 5000

    # 3) Funded: días ganadores y retiro
    f = Account("funded")
    f.trades = [Trade("2026-12-08", 100), Trade("2026-12-09", 1), Trade("2026-12-10", 0),
                Trade("2026-12-11", -50), Trade("2026-12-12", 300), Trade("2026-12-13", 300),
                Trade("2026-12-14", 300)]
    s = replay(f); assert s.winning_days_since_payout == 5 and s.balance == 50_951
    _approx(s.available_net, 428)
    f.trades += [Trade("2026-12-15", 100), Trade("2026-12-16", 1000), Trade("2026-12-17", 3000)]
    s = replay(f); assert s.winning_days_since_payout == 8; _approx(s.available_net, 2273)
    f.payouts = [Payout("2026-12-17", 0.90)]
    s = replay(f)
    assert s.balance == 52_525.5 and s.floor == 50_000 and s.winning_days_since_payout == 0
    _approx(s.net_received, 2272.95, 0.001)

    # 4) Retiro con fecha ANTERIOR a los trades => la cuenta se quema (replay cronológico)
    g = Account("funded", trades=list(f.trades), payouts=[Payout("2026-12-04", 0.80, gross=2525.5)])
    assert replay(g).burned

    # 5) Quiebre trade a trade (no al cierre del día)
    h = Account("funded", trades=[Trade("2026-12-01", 3000), Trade("2026-12-02", -3100, "09:00"),
                                   Trade("2026-12-02", 3200, "10:00")])
    assert replay(h).burned

    # 6) Retiros sucesivos: 225, 338, 394 (50% de lo no retirado, x0.90)
    k = Account("funded"); day = 0; got = []; prev_net = 0.0
    for _cycle in range(3):
        for _ in range(5):
            day += 1; k.trades.append(Trade(f"2027-01-{day:02d}", 100))
        k.payouts.append(Payout(k.trades[-1].date, 0.90))
        net = replay(k).net_received
        got.append(round(net - prev_net)); prev_net = net
    assert got == [225, 338, 394], got

    # 7) Tope de 4 retiros
    for _cycle in range(2):
        for _ in range(5):
            day += 1; k.trades.append(Trade(f"2027-02-{day:02d}", 100))
        if replay(k).payouts_done < 4:
            k.payouts.append(Payout(k.trades[-1].date, 0.90))
    day += 1
    for _ in range(5):
        day += 1; k.trades.append(Trade(f"2027-03-{day:02d}", 100))
    assert replay(k).payouts_done == 4 and replay(k).available_net == 0

    # 8) Calculadoras
    r = cuanto_cuesta(10, 0.20, 16.70, 89)
    _approx(r["gasto_total"], 345, 0.01); _approx(r["prob_ninguna"], 0.107, 0.001)
    _approx(breakeven_activation(16.70, 89, 50.40), 0.379, 0.001)
    b = bankroll(0.55, 60, 0.74, 2, 800, 600)
    _approx(b["beneficio_esperado_intento"], 591.2, 0.01); _approx(b["ganarias"], 5912, 0.1)

    # 9) KPIs
    ch = Account("challenge", trades=[Trade("2026-12-04", 3000)])
    fu = Account("funded", trades=[Trade(f"2026-12-{d:02d}", 100) for d in range(5, 10)],
                 payouts=[Payout("2026-12-09", 0.9)])
    d = dashboard([ch], [fu]); assert d["gasto"] == 100 and d["roi"] == d["retiros"] - 100
    print("OK: todos los tests contra casos observados pasan")


if __name__ == "__main__":
    run_tests()
    print("Pass-rate MC (WR55, RR1, riesgo 0.5%, obj 6%, DD 4%, trailing):",
          round(pass_rate_mc(0.55, 1.0, 0.5, 6, 4) * 100), "% (la web muestra 58%)")

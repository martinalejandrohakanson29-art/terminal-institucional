'use strict';
// Backtest de las dos estrategias de Pine para /acciones (NASDAQ 100 de BingX), portadas
// "tal cual" desde los scripts originales:
//   - nq_ema:   "NQ EMA + DI + Pivot Breakout + Press Winners" (pyramiding 2)
//   - nq_sweep: "NQ LIQUIDEZ Sweep Reversal + Micro Break"     (pyramiding 0)
//
// Emulación del motor de TradingView sobre un gráfico de 1m:
//   - El script corre al CIERRE de cada vela de 1m. strategy.entry (mercado) se llena en la
//     APERTURA de la vela siguiente. strategy.exit fijado al cierre rige desde la vela siguiente.
//   - request.security(..., lookahead_off): cada vela de 1m ve el valor de la última vela HTF
//     CERRADA (sin mirar el futuro). gaps_on (pivots): el valor aparece solo en la vela de 1m
//     en la que cierra la vela HTF que confirma el pivot.
//   - Intrabar (broker emulator de TV): si el high está más cerca de la apertura que el low, el
//     recorrido es O→H→L→C; si no, O→L→H→C. Si la vela abre más allá del stop/limit, se llena
//     en la apertura.
//   - Los indicadores cuentan velas, no tiempo: los huecos de mercado cerrado se ignoran igual
//     que en TradingView.
const MIN = 60000;
const TF_MS = { '1': MIN, '3': 3 * MIN, '5': 5 * MIN, '15': 15 * MIN, '30': 30 * MIN, '60': 60 * MIN, '240': 240 * MIN };
const ZONAS = ['America/Argentina/Buenos_Aires', 'America/New_York', 'Etc/UTC'];
// Tick del NQ/MNQ (0,25 puntos). stopLossTicks > 0 reemplaza a stopLossPct por una distancia
// fija en puntos (stopLossTicks × TICK), independiente del nivel de precio.
const TICK = 0.25;
const distStop = (p, precio) => p.stopLossTicks > 0 ? p.stopLossTicks * TICK : precio * p.stopLossPct / 100;

// ── Parámetros (defaults = inputs de los scripts de Pine) ──────────────────────────────
// Cierre de posiciones por horario (no están en los scripts de Pine; apagados = como el código):
//   useSessionClose: cierra todo a closeHour:closeMinute en la zona horaria de la estrategia.
//   cmeClose: flat a las 16:59 de Nueva York y sin posiciones el fin de semana (horario CME).
//   timeStopMin > 0: si pasados esos minutos desde la entrada el trade nunca llegó a
//   +timeStopMinR (R = distancia de la entrada al stop inicial), se cierra al cierre de la vela.
const CIERRE_DEFAULT = { useSessionClose: false, closeHour: 16, closeMinute: 0, cmeClose: false, timeStopMin: 0, timeStopMinR: 0.2 };
const DEFAULTS = {
    nq_ema: {
        enableLongs: true, enableShorts: true,
        baseQty: 1, addQty: 1,
        emaFastLength: 21, emaMidLength: 35, emaSlowLength: 50,
        use5mEmaFilter: true,
        useDIFilter: true, diTf: '1', diLength: 14, adxSmoothing: 14, diLongThreshold: 30, diShortThreshold: 30,
        useDIDominance: false,
        useMacroFilter: true, macroTf: '60', macroEmaLength: 50,
        pivotTf: '5', pivotLeft: 3, pivotRight: 3,
        useBreakDistanceFilter: false, minBreakDistancePct: 0.05,
        useTimeFilter: true, timezone: 'America/New_York', startHour: 9, startMinute: 30, endHour: 16, endMinute: 0,
        useDayFilter: true, useMonday: true, useTuesday: true, useWednesday: true, useThursday: true, useFriday: true,
        ...CIERRE_DEFAULT,
        stopLossPct: 0.74, stopLossTicks: 0, baseTargetR: 0.45,
        useAddPosition: true, addTriggerR: 0.30, extendedTargetR: 0.60, moveBaseToBE: true, baseProtectedR: 0.00,
        requireEmaConfirm: true, require5mConfirm: true, requireDIConfirm: true, requireDIDominanceAdd: true, requirePriceEMA21: true,
    },
    nq_sweep: {
        enableLongs: true, enableShorts: true,
        liquidityPivotTf: '3', pivotLeft: 3, pivotRight: 3,
        useSweepDistance: true, minSweepPct: 0.03,
        useExtensionFilter: true, extensionTf: '1', extensionEmaLength: 21, minExtensionPct: 0.20,
        useDIFilter: true, diTf: '1', diLength: 14, adxSmoothing: 14, diMin: 25.0, requireDILoss: true,
        useMacroFilter: false, macroTf: '60', macroEmaLength: 50,
        microPivotTf: '1', microLeft: 2, microRight: 2,
        useMicroConfirmation: true, maxBarsAfterSweep: 10,
        useTimeFilter: true, timezone: 'America/Argentina/Buenos_Aires', startHour: 7, startMinute: 0, endHour: 9, endMinute: 0,
        useDayFilter: true, useMonday: true, useTuesday: true, useWednesday: true, useThursday: true, useFriday: true,
        ...CIERRE_DEFAULT,
        exitMode: 'Structural + Ratio', riskReward: 1.0, stopLossPct: 0.50, stopLossTicks: 0, manualTPPct: 0.50, structuralBufferPct: 0.03,
    },
};
const EXIT_MODES = ['Structural + Ratio', 'Percent + Ratio', 'Manual'];

function normalizar(estrategia, entrada = {}) {
    const def = DEFAULTS[estrategia];
    if (!def) throw new Error(`Estrategia desconocida: ${estrategia}`);
    const p = {};
    for (const [k, v] of Object.entries(def)) {
        const x = entrada[k];
        if (typeof v === 'boolean') p[k] = typeof x === 'boolean' ? x : v;
        else if (typeof v === 'number') p[k] = Number.isFinite(Number(x)) && x !== '' && x !== null ? Number(x) : v;
        else p[k] = x == null || x === '' ? v : String(x);
    }
    for (const k of ['diTf', 'macroTf', 'pivotTf', 'liquidityPivotTf', 'extensionTf', 'microPivotTf']) {
        if (k in p && !TF_MS[p[k]]) throw new Error(`Temporalidad inválida en ${k}: ${p[k]}`);
    }
    if (!ZONAS.includes(p.timezone)) throw new Error(`Zona horaria inválida: ${p.timezone}`);
    if ('exitMode' in p && !EXIT_MODES.includes(p.exitMode)) throw new Error(`Modo de salida inválido: ${p.exitMode}`);
    for (const k of ['pivotLeft', 'pivotRight', 'microLeft', 'microRight', 'diLength', 'adxSmoothing', 'emaFastLength',
        'emaMidLength', 'emaSlowLength', 'macroEmaLength', 'extensionEmaLength', 'maxBarsAfterSweep']) {
        if (k in p) p[k] = Math.max(1, Math.round(p[k]));
    }
    p.closeHour = Math.min(23, Math.max(0, Math.round(p.closeHour)));
    p.closeMinute = Math.min(59, Math.max(0, Math.round(p.closeMinute)));
    p.timeStopMin = Math.max(0, Math.round(p.timeStopMin));
    return p;
}

// ── Indicadores con la semántica de Pine ───────────────────────────────────────────────
// ta.ema: semilla SMA de las primeras `len` velas.
function ema(src, len) {
    const out = new Array(src.length).fill(NaN);
    if (src.length < len) return out;
    let s = 0;
    for (let i = 0; i < len; i++) s += src[i];
    let e = s / len; out[len - 1] = e;
    const a = 2 / (len + 1);
    for (let i = len; i < src.length; i++) { e = a * src[i] + (1 - a) * e; out[i] = e; }
    return out;
}
// ta.rma sobre una serie cuyo primer valor válido está en `inicio`.
function rma(src, len, inicio) {
    const out = new Array(src.length).fill(NaN);
    if (src.length < inicio + len) return out;
    let s = 0;
    for (let i = inicio; i < inicio + len; i++) s += src[i];
    let r = s / len; out[inicio + len - 1] = r;
    for (let i = inicio + len; i < src.length; i++) { r = (src[i] + (len - 1) * r) / len; out[i] = r; }
    return out;
}
// ta.dmi(len, adxSmoothing) → [DI+, DI-] (el ADX no lo usa ninguna de las dos estrategias).
function dmi(h, l, c, len) {
    const n = h.length, up = new Array(n).fill(NaN), dn = new Array(n).fill(NaN), tr = new Array(n).fill(NaN);
    for (let i = 1; i < n; i++) {
        const u = h[i] - h[i - 1], d = l[i - 1] - l[i];
        up[i] = u > d && u > 0 ? u : 0;
        dn[i] = d > u && d > 0 ? d : 0;
        tr[i] = Math.max(h[i] - l[i], Math.abs(h[i] - c[i - 1]), Math.abs(l[i] - c[i - 1]));
    }
    const trur = rma(tr, len, 1), pr = rma(up, len, 1), mr = rma(dn, len, 1);
    const plus = new Array(n).fill(NaN), minus = new Array(n).fill(NaN);
    let lp = NaN, lm = NaN; // fixnan
    for (let i = 0; i < n; i++) {
        const p = 100 * pr[i] / trur[i], m = 100 * mr[i] / trur[i];
        if (Number.isFinite(p)) lp = p;
        if (Number.isFinite(m)) lm = m;
        plus[i] = lp; minus[i] = lm;
    }
    return [plus, minus];
}
// ta.pivothigh/pivotlow: el valor aparece en la vela j (= pivot en j-R). Empates: a la
// izquierda se aceptan iguales, a la derecha tiene que ser estrictamente menor (mayor para
// lows), así una meseta se resuelve en su extremo derecho como en Pine (mismo criterio que
// public/tw-pivots.js).
function pivots(src, L, R, esHigh) {
    const n = src.length, out = new Array(n).fill(NaN);
    for (let j = L + R; j < n; j++) {
        const k = j - R, v = src[k];
        let ok = true;
        for (let x = k - L; x < k && ok; x++) if (esHigh ? src[x] > v : src[x] < v) ok = false;
        for (let x = k + 1; x <= j && ok; x++) if (esHigh ? src[x] >= v : src[x] <= v) ok = false;
        if (ok) out[j] = v;
    }
    return out;
}

// Velas HTF armadas desde 1m. `fin[j]` = índice de la vela de 1m en la que la vela HTF j
// queda cerrada (la siguiente vela de 1m ya pertenece a otro bucket). La última vela HTF
// solo cuenta si su período terminó.
function htf(rows, tfMs) {
    const o = [], h = [], l = [], c = [], fin = [];
    if (tfMs === MIN) {
        for (let i = 0; i < rows.length; i++) { o.push(rows[i][1]); h.push(rows[i][2]); l.push(rows[i][3]); c.push(rows[i][4]); fin.push(i); }
        return { o, h, l, c, fin };
    }
    let b = null;
    for (let i = 0; i < rows.length; i++) {
        const r = rows[i], bk = Math.floor(r[0] / tfMs);
        if (bk !== b) { o.push(r[1]); h.push(r[2]); l.push(r[3]); c.push(r[4]); fin.push(-1); b = bk; }
        else { const j = h.length - 1; h[j] = Math.max(h[j], r[2]); l[j] = Math.min(l[j], r[3]); c[j] = r[4]; }
        const sig = rows[i + 1];
        if (sig ? Math.floor(sig[0] / tfMs) !== bk : r[0] + MIN >= (bk + 1) * tfMs) fin[fin.length - 1] = i;
    }
    return { o, h, l, c, fin };
}
// gaps_off: cada vela de 1m ve el valor de la última vela HTF cerrada.
function aChart(serie, fin, n) {
    const out = new Array(n).fill(NaN);
    let j = -1, v = NaN;
    const cierres = fin.map((f, idx) => [f, idx]).filter(x => x[0] >= 0).sort((a, b) => a[0] - b[0]);
    for (let i = 0; i < n; i++) {
        while (j + 1 < cierres.length && cierres[j + 1][0] <= i) { j++; v = serie[cierres[j][1]]; }
        out[i] = v;
    }
    return out;
}
// gaps_on: el valor aparece solo en la vela de 1m donde cierra la vela HTF.
function eventosAChart(serie, fin, n) {
    const out = new Array(n).fill(NaN);
    for (let j = 0; j < serie.length; j++) if (fin[j] >= 0 && Number.isFinite(serie[j])) out[fin[j]] = serie[j];
    return out;
}

// Hora local y día de la semana (0=domingo) por zona, con cache por hora UTC.
function relojZona(tz) {
    const fmt = new Intl.DateTimeFormat('en-US', { timeZone: tz, hourCycle: 'h23', weekday: 'short', hour: '2-digit', minute: '2-digit' });
    const DIAS = { Sun: 0, Mon: 1, Tue: 2, Wed: 3, Thu: 4, Fri: 5, Sat: 6 };
    const cache = new Map();
    return t => {
        const hora = Math.floor(t / 3600000);
        let base = cache.get(hora);
        if (!base) {
            const partes = Object.fromEntries(fmt.formatToParts(hora * 3600000).map(x => [x.type, x.value]));
            base = { dia: DIAS[partes.weekday], min: Number(partes.hour) * 60 + Number(partes.minute) };
            cache.set(hora, base);
        }
        const extra = Math.floor((t - hora * 3600000) / MIN);
        let min = base.min + extra, dia = base.dia;
        if (min >= 1440) { min -= 1440; dia = (dia + 1) % 7; }
        return { dia, min };
    };
}
function filtroHorario(p) {
    const reloj = relojZona(p.timezone);
    const ini = p.startHour * 60 + p.startMinute, fin = p.endHour * 60 + p.endMinute;
    const diasOK = [false, p.useMonday, p.useTuesday, p.useWednesday, p.useThursday, p.useFriday, false];
    return t => {
        const { dia, min } = reloj(t);
        const timeOK = !p.useTimeFilter || ini === fin
            || (ini < fin && min >= ini && min < fin) || (ini > fin && (min >= ini || min < fin));
        const dayOK = !p.useDayFilter || diasOK[dia];
        return timeOK && dayOK;
    };
}

// ── Broker emulator ────────────────────────────────────────────────────────────────────
// Maneja entradas pendientes (se llenan en la apertura), órdenes de salida stop/limit por
// "pierna" (entrada) y el cierre intrabar según el recorrido O-H-L-C de TradingView.
// Regla de las empresas de fondeo (Apex, Topstep…): estar flat antes del cierre de CME.
// Bloqueo = de 16:59 a 18:00 de Nueva York en días hábiles y desde el viernes 16:59 hasta el
// domingo 18:00. En el bloqueo se cierra todo al cierre de la vela y no se abren entradas.
function bloqueoCME() {
    const reloj = relojZona('America/New_York');
    return t => {
        const { dia, min } = reloj(t);
        if (dia === 6) return true;
        if (dia === 0) return min < 1080;
        if (dia === 5) return min >= 1019;
        return min >= 1019 && min < 1080;
    };
}

// corte(i): true si en la vela i (o en el hueco hasta la siguiente) se cruza la hora de cierre.
function corteHorario(rows, p) {
    if (!p.useSessionClose) return null;
    const reloj = relojZona(p.timezone), cierre = (p.closeHour * 60 + p.closeMinute) % 1440;
    return i => {
        const a = rows[i][0], b = rows[i + 1] ? rows[i + 1][0] : a + MIN;
        const el = Math.round((b - a) / MIN);
        if (el >= 1440) return true;
        const d = (cierre - reloj(a).min + 1440) % 1440;
        return d >= 1 && d <= el;
    };
}

function crearBroker(rows, costos, { bloqueado = null, corte = null, timeStop = null } = {}) {
    const st = {
        legs: [],          // { id, lado, qty, precio, ts, idx, salida? }
        pendientes: [],    // { id, lado, qty, senalIdx }
        exits: new Map(),  // id → { stop, limit } (rigen desde la vela siguiente a su creación)
        cerradas: [],      // piernas cerradas de la posición actual
    };
    const tamano = () => st.legs.reduce((s, x) => s + (x.lado === 'long' ? x.qty : -x.qty), 0);
    const slip = (precio, lado, entrada) => precio * (1 + ((lado === 'long') === entrada ? 1 : -1) * costos.slippage);

    // Motivo del cierre forzado al cierre de la vela i (o null). También en la última vela antes
    // de un hueco largo (feriado o cierre anticipado sin velas hasta pasado el bloqueo): si no, la
    // posición cruzaría el cierre sin tocarse.
    function forzado(i) {
        const sig = rows[i + 1];
        if (bloqueado && (bloqueado(rows[i][0]) || (sig && (bloqueado(sig[0]) || sig[0] - rows[i][0] > 2 * 3600000)))) return 'Cierre CME';
        return corte && corte(i) ? 'Cierre horario' : null;
    }
    function abrir(i) {
        const r = rows[i];
        // Una entrada que se cerraría al cierre de esta misma vela no se abre.
        if (forzado(i)) { st.pendientes = []; return; }
        for (const pe of st.pendientes) {
            st.legs.push({ id: pe.id, lado: pe.lado, qty: pe.qty, precio: slip(r[1], pe.lado, true), ts: r[0], idx: i, senalIdx: pe.senalIdx });
        }
        st.pendientes = [];
    }
    function cerrarPierna(leg, precio, i, motivo, esStop) {
        leg.salida = { precio: esStop ? slip(precio, leg.lado, false) : precio, ts: rows[i][0], idx: i, motivo };
        st.legs = st.legs.filter(x => x !== leg);
        st.exits.delete(leg.id);
        st.cerradas.push(leg);
    }
    // Recorre la vela i para cada pierna con orden de salida vigente.
    function salidas(i) {
        const [, o, h, l] = rows[i];
        const primeroHigh = Math.abs(h - o) < Math.abs(o - l);
        for (const leg of [...st.legs]) {
            const ord = st.exits.get(leg.id);
            if (!ord || !(ord.desde <= i)) continue;
            const { stop, limit } = ord, L = leg.lado === 'long';
            const stopOk = Number.isFinite(stop), limOk = Number.isFinite(limit);
            if (leg.riesgo == null && stopOk) leg.riesgo = Math.abs(leg.precio - stop);   // R del stop inicial
            // Apertura más allá de un nivel → se llena en la apertura.
            if (stopOk && (L ? o <= stop : o >= stop)) { cerrarPierna(leg, o, i, 'stop', true); continue; }
            if (limOk && (L ? o >= limit : o <= limit)) { cerrarPierna(leg, o, i, 'limit', false); continue; }
            const tocaArriba = L ? limOk && h >= limit : stopOk && h >= stop;
            const tocaAbajo = L ? stopOk && l <= stop : limOk && l <= limit;
            const arriba = () => L ? cerrarPierna(leg, limit, i, 'limit', false) : cerrarPierna(leg, stop, i, 'stop', true);
            const abajo = () => L ? cerrarPierna(leg, stop, i, 'stop', true) : cerrarPierna(leg, limit, i, 'limit', false);
            if (primeroHigh) { if (tocaArriba) arriba(); else if (tocaAbajo) abajo(); }
            else { if (tocaAbajo) abajo(); else if (tocaArriba) arriba(); }
        }
        if (!st.legs.length) return;
        for (const leg of st.legs) leg.mfe = Math.max(leg.mfe || 0, leg.lado === 'long' ? h - leg.precio : leg.precio - l);
        let motivo = forzado(i);
        if (!motivo && timeStop) {
            const base = st.legs[0];
            if (base.riesgo > 0 && rows[i][0] + MIN - base.ts >= timeStop.min * MIN && base.mfe < timeStop.r * base.riesgo) motivo = 'Time stop';
        }
        if (motivo) for (const leg of [...st.legs]) cerrarPierna(leg, rows[i][4], i, motivo, false);
    }
    return {
        st, tamano, abrir, salidas,
        entry(id, lado, qty, i) { st.pendientes.push({ id, lado, qty, senalIdx: i }); },
        // strategy.exit fijado al cierre de la vela i: rige desde i+1 (o desde que se llena su entrada).
        exit(id, stop, limit, i) {
            if (!st.legs.some(x => x.id === id) && !st.pendientes.some(x => x.id === id)) return;
            st.exits.set(id, { stop, limit, desde: i + 1 });
        },
        cerrarTodo(i, motivo) { for (const leg of [...st.legs]) cerrarPierna(leg, rows[i][4], i, motivo, false); },
        tomarCerradas() { const c = st.cerradas; st.cerradas = []; return c; },
    };
}

// ── Estrategia 1: EMA + DI + Pivot Breakout + Press Winners ───────────────────────────
function prepararEma(rows, p) {
    const n = rows.length;
    const H = rows.map(r => r[2]), L = rows.map(r => r[3]), C = rows.map(r => r[4]);
    const ema1 = [ema(C, p.emaFastLength), ema(C, p.emaMidLength), ema(C, p.emaSlowLength)];
    const b5 = htf(rows, TF_MS['5']);
    const ema5 = [p.emaFastLength, p.emaMidLength, p.emaSlowLength].map(len => aChart(ema(b5.c, len), b5.fin, n));
    const bDi = htf(rows, TF_MS[p.diTf]);
    const [dp, dm] = dmi(bDi.h, bDi.l, bDi.c, p.diLength);
    const bMac = htf(rows, TF_MS[p.macroTf]);
    const bPiv = htf(rows, TF_MS[p.pivotTf]);
    return {
        ema1, ema5,
        diPlus: aChart(dp, bDi.fin, n), diMinus: aChart(dm, bDi.fin, n),
        macroEma: aChart(ema(bMac.c, p.macroEmaLength), bMac.fin, n), macroClose: aChart(bMac.c, bMac.fin, n),
        newPH: eventosAChart(pivots(bPiv.h, p.pivotLeft, p.pivotRight, true), bPiv.fin, n),
        newPL: eventosAChart(pivots(bPiv.l, p.pivotLeft, p.pivotRight, false), bPiv.fin, n),
    };
}

function correrEma(rows, p, ind, br, desdeIdx, alCerrar) {
    const s = { aPH: NaN, aPL: NaN, phBroken: false, plBroken: false,
        baseEntry: NaN, risk: NaN, baseSL: NaN, normalTP: NaN, extTP: NaN, addTrig: NaN, addExecuted: false };
    let sizePrev = 0;
    const permitido = filtroHorario(p);
    for (let i = 0; i < rows.length; i++) {
        const [t, o, h, l, c] = rows[i];
        br.abrir(i);
        br.salidas(i);
        const size = br.tamano();

        if (Number.isFinite(ind.newPH[i])) { s.aPH = ind.newPH[i]; s.phBroken = false; }
        if (Number.isFinite(ind.newPL[i])) { s.aPL = ind.newPL[i]; s.plBroken = false; }
        const [e21, e35, e50] = ind.ema1.map(a => a[i]);
        const [f21, f35, f50] = ind.ema5.map(a => a[i]);
        const emaLong1m = e21 > e35 && e35 > e50, emaShort1m = e21 < e35 && e35 < e50;
        const emaLong5m = f21 > f35 && f35 > f50, emaShort5m = f21 < f35 && f35 < f50;
        const dp = ind.diPlus[i], dm = ind.diMinus[i];
        const diLongOK = !p.useDIFilter || dp >= p.diLongThreshold;
        const diShortOK = !p.useDIFilter || dm >= p.diShortThreshold;
        const domL = !p.useDIDominance || dp > dm, domS = !p.useDIDominance || dm > dp;
        const macroLongOK = !p.useMacroFilter || ind.macroClose[i] > ind.macroEma[i];
        const macroShortOK = !p.useMacroFilter || ind.macroClose[i] < ind.macroEma[i];
        const bullBreak = Number.isFinite(s.aPH) && o <= s.aPH && c > s.aPH;
        const bearBreak = Number.isFinite(s.aPL) && o >= s.aPL && c < s.aPL;
        const dL = Number.isFinite(s.aPH) ? (c - s.aPH) / s.aPH * 100 : 0;
        const dS = Number.isFinite(s.aPL) ? (s.aPL - c) / s.aPL * 100 : 0;
        const distL = !p.useBreakDistanceFilter || dL >= p.minBreakDistancePct;
        const distS = !p.useBreakDistanceFilter || dS >= p.minBreakDistancePct;
        const horario = permitido(t);
        const enPeriodo = i >= desdeIdx;

        const longCond = enPeriodo && p.enableLongs && emaLong1m && (!p.use5mEmaFilter || emaLong5m) && diLongOK && domL && macroLongOK
            && bullBreak && distL && !s.phBroken && horario && size === 0;
        const shortCond = enPeriodo && p.enableShorts && emaShort1m && (!p.use5mEmaFilter || emaShort5m) && diShortOK && domS && macroShortOK
            && bearBreak && distS && !s.plBroken && horario && size === 0;
        if (longCond) { br.entry('LONG_BASE', 'long', p.baseQty, i); s.phBroken = true; }
        if (shortCond) { br.entry('SHORT_BASE', 'short', p.baseQty, i); s.plBroken = true; }

        const newLong = size > 0 && sizePrev <= 0, newShort = size < 0 && sizePrev >= 0;
        if (newLong || newShort) {
            const leg = br.st.legs.find(x => x.id.endsWith('_BASE'));
            s.baseEntry = leg ? leg.precio : NaN;
            const sg = newLong ? 1 : -1;
            s.baseSL = s.baseEntry - sg * distStop(p, s.baseEntry);
            s.risk = sg * (s.baseEntry - s.baseSL);
            s.normalTP = s.baseEntry + sg * s.risk * p.baseTargetR;
            s.extTP = s.baseEntry + sg * s.risk * p.extendedTargetR;
            s.addTrig = s.baseEntry + sg * s.risk * p.addTriggerR;
            s.addExecuted = false;
        }

        // Agregado (press winners)
        const confL = (!p.requireEmaConfirm || emaLong1m) && (!p.require5mConfirm || emaLong5m) && (!p.requireDIConfirm || dp >= p.diLongThreshold)
            && (!p.requireDIDominanceAdd || dp > dm) && (!p.requirePriceEMA21 || c > e21);
        const confS = (!p.requireEmaConfirm || emaShort1m) && (!p.require5mConfirm || emaShort5m) && (!p.requireDIConfirm || dm >= p.diShortThreshold)
            && (!p.requireDIDominanceAdd || dm > dp) && (!p.requirePriceEMA21 || c < e21);
        if (p.useAddPosition && size > 0 && !s.addExecuted && Number.isFinite(s.addTrig) && h >= s.addTrig && confL) {
            br.entry('LONG_ADD', 'long', p.addQty, i); s.addExecuted = true;
        }
        if (p.useAddPosition && size < 0 && !s.addExecuted && Number.isFinite(s.addTrig) && l <= s.addTrig && confS) {
            br.entry('SHORT_ADD', 'short', p.addQty, i); s.addExecuted = true;
        }

        // Salidas
        if (size > 0 && Number.isFinite(s.baseSL)) {
            let stop = s.baseSL;
            if (s.addExecuted && p.moveBaseToBE) stop = Math.max(s.baseSL, s.baseEntry + s.risk * p.baseProtectedR);
            br.exit('LONG_BASE', stop, s.addExecuted ? s.extTP : s.normalTP, i);
        }
        if (size > 0 && s.addExecuted && Number.isFinite(s.extTP)) br.exit('LONG_ADD', s.baseEntry, s.extTP, i);
        if (size < 0 && Number.isFinite(s.baseSL)) {
            let stop = s.baseSL;
            if (s.addExecuted && p.moveBaseToBE) stop = Math.min(s.baseSL, s.baseEntry - s.risk * p.baseProtectedR);
            br.exit('SHORT_BASE', stop, s.addExecuted ? s.extTP : s.normalTP, i);
        }
        if (size < 0 && s.addExecuted && Number.isFinite(s.extTP)) br.exit('SHORT_ADD', s.baseEntry, s.extTP, i);

        if (size === 0 && sizePrev !== 0) {
            alCerrar(i, { sl: s.baseSL, tp: s.normalTP, extTP: s.extTP, addTrig: s.addTrig });
            s.baseEntry = s.risk = s.baseSL = s.normalTP = s.extTP = s.addTrig = NaN; s.addExecuted = false;
        }
        sizePrev = size;
    }
}

// ── Estrategia 2: Liquidity Sweep Reversal + Micro Break ──────────────────────────────
function prepararSweep(rows, p) {
    const n = rows.length;
    const bPiv = htf(rows, TF_MS[p.liquidityPivotTf]);
    const bExt = htf(rows, TF_MS[p.extensionTf]);
    const bDi = htf(rows, TF_MS[p.diTf]);
    const [dp, dm] = dmi(bDi.h, bDi.l, bDi.c, p.diLength);
    const bMac = htf(rows, TF_MS[p.macroTf]);
    const bMic = htf(rows, TF_MS[p.microPivotTf]);
    return {
        newPH: eventosAChart(pivots(bPiv.h, p.pivotLeft, p.pivotRight, true), bPiv.fin, n),
        newPL: eventosAChart(pivots(bPiv.l, p.pivotLeft, p.pivotRight, false), bPiv.fin, n),
        extEma: aChart(ema(bExt.c, p.extensionEmaLength), bExt.fin, n),
        diPlus: aChart(dp, bDi.fin, n), diMinus: aChart(dm, bDi.fin, n),
        macroEma: aChart(ema(bMac.c, p.macroEmaLength), bMac.fin, n), macroClose: aChart(bMac.c, bMac.fin, n),
        newMH: eventosAChart(pivots(bMic.h, p.microLeft, p.microRight, true), bMic.fin, n),
        newML: eventosAChart(pivots(bMic.l, p.microLeft, p.microRight, false), bMic.fin, n),
    };
}

function correrSweep(rows, p, ind, br, desdeIdx, alCerrar) {
    const s = { aPH: NaN, aPL: NaN, aMH: NaN, aML: NaN, waitL: false, waitS: false, barL: NaN, barS: NaN,
        sweepLow: NaN, sweepHigh: NaN, longSL: NaN, longTP: NaN, shortSL: NaN, shortTP: NaN };
    let sizePrev = 0;
    const permitido = filtroHorario(p);
    for (let i = 0; i < rows.length; i++) {
        const [t, o, h, l, c] = rows[i];
        br.abrir(i);
        br.salidas(i);
        const size = br.tamano();

        if (Number.isFinite(ind.newPH[i])) s.aPH = ind.newPH[i];
        if (Number.isFinite(ind.newPL[i])) s.aPL = ind.newPL[i];
        const lsd = Number.isFinite(s.aPL) ? (s.aPL - l) / s.aPL * 100 : 0;
        const ssd = Number.isFinite(s.aPH) ? (h - s.aPH) / s.aPH * 100 : 0;
        const longSweep = Number.isFinite(s.aPL) && l < s.aPL && c > s.aPL && (!p.useSweepDistance || lsd >= p.minSweepPct);
        const shortSweep = Number.isFinite(s.aPH) && h > s.aPH && c < s.aPH && (!p.useSweepDistance || ssd >= p.minSweepPct);
        const e = ind.extEma[i];
        const extL = !p.useExtensionFilter || (e - l) / e * 100 >= p.minExtensionPct;
        const extS = !p.useExtensionFilter || (h - e) / e * 100 >= p.minExtensionPct;
        const dp = ind.diPlus[i], dm = ind.diMinus[i], dpPrev = ind.diPlus[i - 1], dmPrev = ind.diMinus[i - 1];
        const diL = !p.useDIFilter || (dmPrev >= p.diMin && (!p.requireDILoss || dm < dmPrev));
        const diS = !p.useDIFilter || (dpPrev >= p.diMin && (!p.requireDILoss || dp < dpPrev));
        const macL = !p.useMacroFilter || ind.macroClose[i] < ind.macroEma[i];
        const macS = !p.useMacroFilter || ind.macroClose[i] > ind.macroEma[i];

        if (Number.isFinite(ind.newMH[i])) s.aMH = ind.newMH[i];
        if (Number.isFinite(ind.newML[i])) s.aML = ind.newML[i];

        if (longSweep && extL && diL && macL) { s.waitL = true; s.waitS = false; s.barL = i; s.sweepLow = l; }
        if (shortSweep && extS && diS && macS) { s.waitS = true; s.waitL = false; s.barS = i; s.sweepHigh = h; }
        if (s.waitL && Number.isFinite(s.barL) && i - s.barL > p.maxBarsAfterSweep) { s.waitL = false; s.barL = NaN; s.sweepLow = NaN; }
        if (s.waitS && Number.isFinite(s.barS) && i - s.barS > p.maxBarsAfterSweep) { s.waitS = false; s.barS = NaN; s.sweepHigh = NaN; }

        const microL = Number.isFinite(s.aMH) && o <= s.aMH && c > s.aMH;
        const microS = Number.isFinite(s.aML) && o >= s.aML && c < s.aML;
        const confL = s.waitL && (!p.useMicroConfirmation || microL);
        const confS = s.waitS && (!p.useMicroConfirmation || microS);
        const horario = permitido(t);
        const enPeriodo = i >= desdeIdx;
        const longCond = enPeriodo && p.enableLongs && confL && horario && size === 0;
        const shortCond = enPeriodo && p.enableShorts && confS && horario && size === 0;
        if (longCond) { br.entry('LONG', 'long', 1, i); s.waitL = false; }
        if (shortCond) { br.entry('SHORT', 'short', 1, i); s.waitS = false; }

        const newLong = size > 0 && sizePrev <= 0, newShort = size < 0 && sizePrev >= 0;
        const precioPos = () => { const leg = br.st.legs[0]; return leg ? leg.precio : NaN; };
        if (newLong) {
            const en = precioPos();
            if (p.exitMode === 'Structural + Ratio') { s.longSL = s.sweepLow * (1 - p.structuralBufferPct / 100); s.longTP = en + (en - s.longSL) * p.riskReward; }
            else if (p.exitMode === 'Percent + Ratio') { s.longSL = en - distStop(p, en); s.longTP = en + (en - s.longSL) * p.riskReward; }
            else { s.longSL = en - distStop(p, en); s.longTP = en * (1 + p.manualTPPct / 100); }
        }
        if (newShort) {
            const en = precioPos();
            if (p.exitMode === 'Structural + Ratio') { s.shortSL = s.sweepHigh * (1 + p.structuralBufferPct / 100); s.shortTP = en - (s.shortSL - en) * p.riskReward; }
            else if (p.exitMode === 'Percent + Ratio') { s.shortSL = en + distStop(p, en); s.shortTP = en - (s.shortSL - en) * p.riskReward; }
            else { s.shortSL = en + distStop(p, en); s.shortTP = en * (1 - p.manualTPPct / 100); }
        }
        if (size > 0 && Number.isFinite(s.longSL) && Number.isFinite(s.longTP)) br.exit('LONG', s.longSL, s.longTP, i);
        if (size < 0 && Number.isFinite(s.shortSL) && Number.isFinite(s.shortTP)) br.exit('SHORT', s.shortSL, s.shortTP, i);

        if (size === 0 && sizePrev !== 0) {
            alCerrar(i, sizePrev > 0 ? { sl: s.longSL, tp: s.longTP } : { sl: s.shortSL, tp: s.shortTP });
            s.longSL = s.shortSL = s.longTP = s.shortTP = NaN;
            s.sweepLow = s.sweepHigh = NaN;
        }
        sizePrev = size;
    }
}

// ── Rachas ─────────────────────────────────────────────────────────────────────────────
// Ganadora = PnL > 0, perdedora = PnL < 0; un trade en exactamente 0 corta ambas rachas.
function analizarRachas(trades) {
    const signo = t => t.pnlAbs > 0 ? 1 : t.pnlAbs < 0 ? -1 : 0;
    const rachas = [];
    let cur = null;
    trades.forEach((t, idx) => {
        const sg = signo(t);
        if (cur && cur.signo === sg && sg !== 0) { cur.n++; cur.hasta = t.exitTs; cur.hastaIdx = idx; cur.pnl += t.pnlAbs; }
        else {
            if (cur && cur.signo !== 0) rachas.push(cur);
            cur = { signo: sg, n: 1, desde: t.entryTs, hasta: t.exitTs, desdeIdx: idx, hastaIdx: idx, pnl: t.pnlAbs };
        }
    });
    if (cur && cur.signo !== 0) rachas.push(cur);
    const ganadoras = rachas.filter(r => r.signo > 0), perdedoras = rachas.filter(r => r.signo < 0);
    const hist = arr => { const m = {}; arr.forEach(r => { m[r.n] = (m[r.n] || 0) + 1; }); return m; };
    const prom = arr => arr.length ? arr.reduce((s, r) => s + r.n, 0) / arr.length : 0;
    const mediana = arr => { if (!arr.length) return 0; const v = arr.map(r => r.n).sort((a, b) => a - b); const k = v.length >> 1; return v.length % 2 ? v[k] : (v[k - 1] + v[k]) / 2; };
    // Probabilidad de ganar el próximo trade habiendo ganado los k anteriores (k = 0 es "después
    // de una pérdida o al inicio"), para ver si las rachas se sostienen o se cortan.
    // Simétrico para pérdidas: % de perder el próximo trade habiendo perdido los k anteriores.
    const tras = {}, trasP = {};
    let k = 0, kp = 0;
    trades.forEach(t => {
        const sg = signo(t);
        const e = tras[k] || (tras[k] = { n: 0, ganadas: 0 });
        e.n++; if (sg > 0) e.ganadas++;
        const ep = trasP[kp] || (trasP[kp] = { n: 0, perdidas: 0 });
        ep.n++; if (sg < 0) ep.perdidas++;
        k = sg > 0 ? k + 1 : 0;
        kp = sg < 0 ? kp + 1 : 0;
    });
    const ultima = rachas.length && trades.length && rachas[rachas.length - 1].hastaIdx === trades.length - 1 ? rachas[rachas.length - 1] : null;
    const resumir = r => ({ n: r.n, desde: r.desde, hasta: r.hasta, pnl: r.pnl, desdeIdx: r.desdeIdx, hastaIdx: r.hastaIdx });
    return {
        maxGanadora: ganadoras.length ? resumir(ganadoras.reduce((a, b) => b.n > a.n ? b : a)) : null,
        maxPerdedora: perdedoras.length ? resumir(perdedoras.reduce((a, b) => b.n > a.n ? b : a)) : null,
        histGanadoras: hist(ganadoras), histPerdedoras: hist(perdedoras),
        promGanadora: prom(ganadoras), medianaGanadora: mediana(ganadoras),
        promPerdedora: prom(perdedoras), medianaPerdedora: mediana(perdedoras),
        cantGanadoras: ganadoras.length, cantPerdedoras: perdedoras.length,
        topGanadoras: [...ganadoras].sort((a, b) => b.n - a.n || b.pnl - a.pnl).slice(0, 15).map(resumir),
        topPerdedoras: [...perdedoras].sort((a, b) => b.n - a.n || a.pnl - b.pnl).slice(0, 15).map(resumir),
        probTrasPerdidas: Object.entries(trasP).map(([kk, v]) => ({ k: Number(kk), n: v.n, perdidas: v.perdidas, pct: v.n ? v.perdidas / v.n * 100 : 0 })).sort((a, b) => a.k - b.k),
        probTrasGanadas: Object.entries(tras).map(([kk, v]) => ({ k: Number(kk), n: v.n, ganadas: v.ganadas, pct: v.n ? v.ganadas / v.n * 100 : 0 })).sort((a, b) => a.k - b.k),
        actual: ultima ? { signo: ultima.signo, n: ultima.n, desde: ultima.desde } : null,
    };
}

// ── Orquestación ───────────────────────────────────────────────────────────────────────
// rows: velas 1m ordenadas [t, o, h, l, c, v]. desdeTs: inicio del período evaluado (lo
// anterior es calentamiento de indicadores: no abre trades).
function correrBacktest(estrategia, rows, entrada = {}, indicadores = null) {
    const p = normalizar(estrategia, entrada.params || {});
    const capitalInicial = Math.max(1, Number(entrada.initialCapital) || 1000);
    const tipoTam = entrada.posicionTipo === 'porc_capital' ? 'porc_capital' : 'monto_fijo';
    const valorTam = Math.max(0.0001, Number(entrada.posicionValor) || (tipoTam === 'monto_fijo' ? capitalInicial : 100));
    const costos = {
        comision: Math.max(0, Number(entrada.commission ?? 0.05)) / 100,
        slippage: Math.max(0, Number(entrada.slippagePerc ?? 0)) / 100,
        funding: Number(entrada.fundingPerc ?? 0) / 100,
    };
    const desdeTs = Number(entrada.desdeTs) || 0;
    let desdeIdx = rows.findIndex(r => r[0] >= desdeTs);
    if (desdeIdx < 0) desdeIdx = rows.length;

    // Cierre CME (parámetro de la estrategia o forzado por la simulación de fondeo) y cierre horario.
    const br = crearBroker(rows, costos, { bloqueado: p.cmeClose || entrada.cierreForzado ? bloqueoCME() : null, corte: corteHorario(rows, p),
        timeStop: p.timeStopMin > 0 ? { min: p.timeStopMin, r: p.timeStopMinR } : null });
    const trades = [], equity = [], warnings = [];
    let capital = capitalInicial, pico = capitalInicial, maxDD = 0;
    if (rows.length) equity.push({ ts: rows[Math.min(desdeIdx, rows.length - 1)][0], v: capital });
    const baseQty = estrategia === 'nq_ema' ? p.baseQty : 1;

    function alCerrar(i, niveles) {
        const legs = br.tomarCerradas();
        if (!legs.length) return;
        const notionalBase = tipoTam === 'monto_fijo' ? valorTam : Math.max(0, capital) * valorTam / 100;
        const porUnidad = notionalBase / baseQty;
        let pnl = 0, fees = 0, fundingCost = 0;
        const detalle = legs.map(leg => {
            const sg = leg.lado === 'long' ? 1 : -1;
            const notional = porUnidad * leg.qty;
            const mov = sg * (leg.salida.precio / leg.precio - 1);
            const f = notional * costos.comision + notional * (1 + mov) * costos.comision;
            const horas = (leg.salida.ts - leg.ts) / 3600000;
            const fu = notional * costos.funding * horas / 8;
            const neto = notional * mov - f - fu;
            pnl += neto; fees += f; fundingCost += fu;
            return { id: leg.id, lado: leg.lado, qty: leg.qty, entrada: leg.precio, entradaTs: leg.ts, salida: leg.salida.precio, salidaTs: leg.salida.ts, motivo: leg.salida.motivo, pnl: neto, movPerc: mov * 100 };
        });
        const base = legs.find(x => !x.id.endsWith('_ADD')) || legs[0];
        const add = legs.find(x => x.id.endsWith('_ADD'));
        const ultimaSalida = legs.reduce((a, b) => b.salida.ts > a.salida.ts ? b : a);
        let motivo = base.salida.motivo === 'limit' ? 'TP' : base.salida.motivo === 'stop' ? 'SL' : base.salida.motivo;
        if (motivo === 'SL' && Number.isFinite(niveles.sl) && Math.abs(base.salida.precio - niveles.sl) / niveles.sl > 1e-6
            && (base.lado === 'long' ? base.salida.precio > niveles.sl : base.salida.precio < niveles.sl) && add) motivo = 'BE';
        capital += pnl;
        pico = Math.max(pico, capital);
        maxDD = Math.max(maxDD, pico > 0 ? (pico - capital) / pico * 100 : 0);
        trades.push({
            type: base.lado === 'long' ? 'Long' : 'Short',
            signalTs: rows[base.senalIdx][0],
            entryTs: base.ts, entryPrice: base.precio,
            exitTs: ultimaSalida.salida.ts, exitPrice: base.salida.precio,
            sl: niveles.sl, tp: add && Number.isFinite(niveles.extTP) ? niveles.extTP : niveles.tp, reason: motivo,
            agregado: !!add, addEntryPrice: add ? add.precio : null,
            pnlAbs: pnl, pnlPerc: notionalBase > 0 ? pnl / notionalBase * 100 : 0,
            fees, fundingCost, capital, notional: notionalBase, legs: detalle,
        });
        equity.push({ ts: ultimaSalida.salida.ts, v: capital });
    }

    let ind;
    // indicadores (opcional, nunca viene del request): ya calculados para estas velas y estos
    // parámetros de indicadores (lo usan los scripts de optimización para no recalcularlos).
    if (estrategia === 'nq_ema') { ind = indicadores || prepararEma(rows, p); correrEma(rows, p, ind, br, desdeIdx, alCerrar); }
    else { ind = indicadores || prepararSweep(rows, p); correrSweep(rows, p, ind, br, desdeIdx, alCerrar); }

    // Entradas señaladas al cierre de la última vela, que se llenarían en la apertura de la
    // siguiente: es la señal "en vivo" (la usan las notificaciones de /acciones).
    const pendientes = rows.length ? br.st.pendientes.map(pe => ({
        id: pe.id, lado: pe.lado, qty: pe.qty, agregado: pe.id.endsWith('_ADD'),
        senalTs: rows[pe.senalIdx][0], precio: rows[pe.senalIdx][4],
    })) : [];

    // Posición abierta al final del historial: se cierra al último cierre (motivo "Fin").
    if (br.st.legs.length && rows.length) {
        const trabada = br.st.legs.find(l => !br.st.exits.has(l.id));
        br.cerrarTodo(rows.length - 1, 'Fin');
        alCerrar(rows.length - 1, { sl: NaN, tp: NaN });
        if (trabada) {
            warnings.push(`La posición abierta el ${new Date(trabada.ts - 3 * 3600000).toISOString().slice(0, 16).replace('T', ' ')} (ARG) nunca tuvo SL/TP y bloqueó todas las entradas posteriores. `
                + 'Es un caso borde del script original: si un trade cierra y en esa misma vela aparece otra señal, el script borra el mínimo/máximo de la barrida y el stop estructural queda en "na". '
                + 'Se replicó tal cual; con "Percent + Ratio" o "Manual" no pasa.');
        } else {
            warnings.push('Quedó una posición abierta al final del período: se cerró al último precio con motivo "Fin".');
        }
    }

    const gan = trades.filter(t => t.pnlAbs > 0), per = trades.filter(t => t.pnlAbs < 0);
    const gW = gan.reduce((s, t) => s + t.pnlAbs, 0), gL = -per.reduce((s, t) => s + t.pnlAbs, 0);
    const motivos = {};
    trades.forEach(t => { motivos[t.reason] = (motivos[t.reason] || 0) + 1; });
    const stats = {
        totalTrades: trades.length, winners: gan.length, losers: per.length,
        winRate: trades.length ? gan.length / trades.length * 100 : 0,
        netProfit: capital - capitalInicial, netProfitPerc: (capital - capitalInicial) / capitalInicial * 100,
        finalCapital: capital, profitFactor: gL ? gW / gL : (gW ? null : 0), maxDrawdownPerc: maxDD,
        avgWinPerc: gan.length ? gan.reduce((s, t) => s + t.pnlPerc, 0) / gan.length : 0,
        avgLossPerc: per.length ? -per.reduce((s, t) => s + t.pnlPerc, 0) / per.length : 0,
        longsCount: trades.filter(t => t.type === 'Long').length, shortsCount: trades.filter(t => t.type === 'Short').length,
        agregados: trades.filter(t => t.agregado).length,
        exitReasons: motivos,
    };
    const rachas = analizarRachas(trades);
    stats.maxWinStreak = rachas.maxGanadora ? rachas.maxGanadora.n : 0;
    stats.maxLossStreak = rachas.maxPerdedora ? rachas.maxPerdedora.n : 0;
    return { params: p, stats, trades, equity, rachas, warnings, pendientes };
}

module.exports = { DEFAULTS, EXIT_MODES, ZONAS, normalizar, correrBacktest, analizarRachas,
    _internos: { ema, dmi, pivots, htf, aChart, eventosAChart, relojZona, prepararEma, prepararSweep } };

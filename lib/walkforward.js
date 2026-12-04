'use strict';
// Walk-forward sobre un conjunto de candidatos (variantes de una estrategia o estrategias
// distintas), cada uno con sus trades ya convertidos a P&L de futuros (fondeo-sim.aFuturos).
//
//   entrenamiento [s, s+E) → se elige el candidato con mejor objetivo
//   prueba        [s+E, s+E+P) → se opera SOLO el elegido; esos trades son fuera de muestra
//   s avanza P meses (deslizante) o el inicio queda fijo y la ventana crece (anclado).
//
// La concatenación de las pruebas es lo más parecido a operar en vivo eligiendo con la
// información disponible en cada momento. Se compara contra:
//   · lo que el elegido había hecho en su entrenamiento (eficiencia walk-forward), y
//   · el "mejor en retrospectiva" (el mejor candidato del período completo, mirando el futuro).

const F = require('./fondeo-sim');

const WF_DEFAULT = { entrenamientoMeses: 6, pruebaMeses: 3, modo: 'deslizante', objetivo: 'pnl', minTrades: 10 };
const OBJETIVOS = ['pnl', 'pf', 'expectativa', 'ev'];
function normalizarWF(w = {}) {
    const n = (v, def, mn, mx) => { const x = Math.round(Number(v)); return Number.isFinite(x) ? Math.min(mx, Math.max(mn, x)) : def; };
    return {
        entrenamientoMeses: n(w.entrenamientoMeses, WF_DEFAULT.entrenamientoMeses, 1, 36),
        pruebaMeses: n(w.pruebaMeses, WF_DEFAULT.pruebaMeses, 1, 24),
        modo: w.modo === 'anclado' ? 'anclado' : 'deslizante',
        objetivo: OBJETIVOS.includes(w.objetivo) ? w.objetivo : WF_DEFAULT.objetivo,
        minTrades: n(w.minTrades, WF_DEFAULT.minTrades, 0, 1000),
    };
}

const sumarMeses = (dia, m) => { const d = new Date(dia + 'T00:00:00Z'); d.setUTCMonth(d.getUTCMonth() + m); return d.toISOString().slice(0, 10); };
const diasEntre = (a, b) => Math.round((Date.parse(b) - Date.parse(a)) / 86400000);

function metricas(trades, R, conEv) {
    let pnl = 0, ganado = 0, perdido = 0, gan = 0, pico = 0, dd = 0, acc = 0;
    for (const t of trades) {
        pnl += t.pnl; acc += t.pnl;
        if (t.pnl > 0) { ganado += t.pnl; gan++; } else perdido -= t.pnl;
        pico = Math.max(pico, acc); dd = Math.max(dd, pico - acc);
    }
    const n = trades.length;
    const m = { n, pnl, pf: perdido ? ganado / perdido : ganado ? Infinity : null, winRate: n ? gan / n : null, expectativa: n ? pnl / n : null, maxDD: dd };
    if (conEv) m.ev = n ? F.analizarArranques(trades, R).resumen.evPorIntento : null;
    return m;
}
function valorObjetivo(m, obj) {
    const v = obj === 'pf' ? (m.pf === Infinity ? 10 : m.pf) : m[obj];
    return v == null || !Number.isFinite(v) ? -Infinity : v;
}
// Correlación de rangos (Spearman) entre dos listas de valores.
function spearman(a, b) {
    const n = a.length;
    if (n < 3) return null;
    const rangos = v => { const idx = v.map((x, i) => [x, i]).sort((p, q) => p[0] - q[0]); const r = new Array(n); idx.forEach(([, i], k) => { r[i] = k; }); return r; };
    const ra = rangos(a), rb = rangos(b), m = (n - 1) / 2;
    let num = 0, da = 0, db = 0;
    for (let i = 0; i < n; i++) { num += (ra[i] - m) * (rb[i] - m); da += (ra[i] - m) ** 2; db += (rb[i] - m) ** 2; }
    return da && db ? num / Math.sqrt(da * db) : null;
}

// candidatos: [{ nombre, trades }] (trades de futuros con .dia y .pnl, ordenados por salida).
function walkforward(candidatos, opciones, R, rango) {
    const W = normalizarWF(opciones);
    const conEv = W.objetivo === 'ev';
    const todos = candidatos.flatMap(c => c.trades.map(t => t.dia));
    if (!todos.length) throw new Error('Los candidatos no tienen trades.');
    const inicio = rango && rango.desde ? F.diaDe(rango.desde, R.corteDia) : todos.reduce((a, b) => a < b ? a : b);
    const fin = rango && rango.hasta ? F.diaDe(rango.hasta, R.corteDia) : todos.reduce((a, b) => a > b ? a : b);
    const entre = (c, d, h) => c.trades.filter(t => t.dia >= d && t.dia < h);

    const ventanas = [];
    for (let k = 0; ; k++) {
        const ini = W.modo === 'anclado' ? inicio : sumarMeses(inicio, k * W.pruebaMeses);
        const finE = sumarMeses(inicio, W.entrenamientoMeses + k * W.pruebaMeses);
        if (finE >= fin) break;
        const finP = sumarMeses(finE, W.pruebaMeses);
        ventanas.push({ entrenamiento: { desde: ini, hasta: finE }, prueba: { desde: finE, hasta: finP > fin ? sumarMeses(fin, 0) : finP, parcial: finP > fin } });
        if (ventanas.length >= 200) break;
    }
    if (!ventanas.length) throw new Error(`El período (${inicio} → ${fin}) no alcanza para ${W.entrenamientoMeses} meses de entrenamiento más una prueba.`);

    // Mejor en retrospectiva: el de mejor objetivo en todo el período.
    const total = candidatos.map(c => metricas(c.trades, R, conEv));
    const mejorRetro = total.reduce((b, m, i) => valorObjetivo(m, W.objetivo) > valorObjetivo(total[b], W.objetivo) ? i : b, 0);

    const oos = [], retro = [], elegidas = new Array(candidatos.length).fill(0);
    const pliegues = ventanas.map(v => {
        const finIncl = v.prueba.parcial ? '9999-12-31' : v.prueba.hasta;   // la última prueba llega hasta el fin de los datos
        const trn = candidatos.map(c => metricas(entre(c, v.entrenamiento.desde, v.entrenamiento.hasta), R, conEv));
        const tst = candidatos.map(c => metricas(entre(c, v.prueba.desde, finIncl), R, false));
        let el = -1;
        trn.forEach((m, i) => { if (m.n >= W.minTrades && (el < 0 || valorObjetivo(m, W.objetivo) > valorObjetivo(trn[el], W.objetivo))) el = i; });
        const p = {
            entrenamiento: v.entrenamiento, prueba: { desde: v.prueba.desde, hasta: v.prueba.parcial ? fin : v.prueba.hasta, parcial: v.prueba.parcial },
            elegido: el, nombre: el >= 0 ? candidatos[el].nombre : null,
            train: el >= 0 ? trn[el] : null, test: el >= 0 ? tst[el] : null,
            retro: tst[mejorRetro],
            ranking: trn.map((m, i) => [i, valorObjetivo(m, W.objetivo)]).filter(([, x]) => x > -Infinity).sort((a, b) => b[1] - a[1]).slice(0, 3).map(([i]) => candidatos[i].nombre),
            spearman: spearman(trn.map(m => valorObjetivo(m, W.objetivo)).map(x => x === -Infinity ? -1e12 : x), tst.map(m => m.pnl)),
        };
        if (el >= 0) { elegidas[el]++; oos.push(...entre(candidatos[el], v.prueba.desde, finIncl)); }
        retro.push(...entre(candidatos[mejorRetro], v.prueba.desde, finIncl));
        return p;
    });

    const conEleccion = pliegues.filter(p => p.test);
    const diasP = conEleccion.reduce((s, p) => s + Math.max(1, diasEntre(p.prueba.desde, p.prueba.hasta)), 0);
    const diasE = conEleccion.reduce((s, p) => s + Math.max(1, diasEntre(p.entrenamiento.desde, p.entrenamiento.hasta)), 0);
    const pnlP = conEleccion.reduce((s, p) => s + p.test.pnl, 0), pnlE = conEleccion.reduce((s, p) => s + p.train.pnl, 0);
    const sp = pliegues.map(p => p.spearman).filter(x => x != null);
    const oosOrd = oos.sort((a, b) => a.ts - b.ts);
    const curva = lista => { let a = 0; const m = new Map(); for (const t of lista) { a += t.pnl; m.set(t.dia, a); } return [...m].map(([dia, v]) => ({ dia, v })); };

    return {
        opciones: W, inicio, fin,
        candidatos: candidatos.map((c, i) => ({ nombre: c.nombre, total: total[i], elegido: elegidas[i] })),
        mejorRetro: { idx: mejorRetro, nombre: candidatos[mejorRetro].nombre },
        pliegues,
        resumen: {
            pliegues: pliegues.length, sinEleccion: pliegues.length - conEleccion.length,
            pnlOOS: pnlP, pnlIS: pnlE, pnlRetro: retro.reduce((s, t) => s + t.pnl, 0),
            pnlDiaOOS: diasP ? pnlP / diasP : null, pnlDiaIS: diasE ? pnlE / diasE : null,
            eficiencia: diasP && diasE && pnlE > 0 ? (pnlP / diasP) / (pnlE / diasE) : null,
            plieguesPositivos: conEleccion.filter(p => p.test.pnl > 0).length,
            spearmanMedio: sp.length ? sp.reduce((a, b) => a + b, 0) / sp.length : null,
            oos: metricas(oosOrd, R, false),
        },
        tradesOOS: oosOrd,
        curvas: { oos: curva(oosOrd), retro: curva(retro.sort((a, b) => a.ts - b.ts)) },
    };
}

module.exports = { WF_DEFAULT, OBJETIVOS, normalizarWF, walkforward, spearman };

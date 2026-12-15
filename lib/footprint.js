// ── Footprint / imbalances diagonales (estilo request.footprint de TradingView) ──────────
//
// Dos piezas independientes:
//
// 1) crearAcumulador(): recibe trades crudos ({ price, qty, isSell, ts }) y los agrupa por
//    vela de 1m y por fila de precio a resolución BASE (FILA_BASE dólares). Guardamos solo
//    a esa resolución fina; filas de $10, $20, etc. se derivan sumando filas base, así el
//    tamaño de fila es un parámetro de lectura y no hay que re-grabar nada para probar otro.
//
// 2) calcularFootprint(): función pura. Toma velas de 1m ya agregadas, las reagrupa al
//    timeframe y tamaño de fila pedidos y cuenta los imbalances con la regla de TradingView:
//      - Buy IMB en la fila P:  buy[P]  > ratio × sell[P-1]  (compra agresiva vs la venta
//        de la fila de abajo, en diagonal)
//      - Sell IMB en la fila P: sell[P] > ratio × buy[P+1]   (venta agresiva vs la compra
//        de la fila de arriba)
//    Más dos filtros anti-ruido que TradingView no expone:
//      - minOpuesto: la fila diagonal comparada tiene que tener al menos ese volumen del lado
//        opuesto (evita el "500 / 0 = imbalance infinito"). 0 = sin filtro (igual que TV).
//      - minFila: la fila que se marca tiene que tener buy + sell >= ese volumen.
//    Las filas sin trades dentro del rango de la vela cuentan como volumen 0; la fila
//    diagonal fuera del rango de la vela (por debajo del low o por encima del high) no
//    existe, así que la fila extrema no se compara.
//
// Volumen en unidades del activo (BTC para BTCUSDT), que es lo que trae aggTrade.

const FILA_BASE = Number(process.env.FOOTPRINT_FILA_BASE) > 0 ? Number(process.env.FOOTPRINT_FILA_BASE) : 5;

// Redondeo para que las claves de fila no arrastren basura de coma flotante (p. ej. 0.1+0.2).
const r8 = (x) => Math.round(x * 1e8) / 1e8;
const idxFila = (precio, tam) => Math.floor(precio / tam + 1e-9);

function crearAcumulador({ filaBase = FILA_BASE } = {}) {
    // minutoMs -> { o, h, l, c, buy, sell, n, filas: Map(precioFila -> { buy, sell }) }
    const minutos = new Map();

    function agregarTrade({ price, qty, isSell, ts }) {
        if (!(price > 0) || !(qty > 0)) return;
        ts = Number(ts) || Date.now();
        const t = Math.floor(ts / 60000) * 60000;
        let v = minutos.get(t);
        if (!v) {
            v = { o: price, h: price, l: price, c: price, buy: 0, sell: 0, n: 0, filas: new Map(), primerTs: ts, ultimoTs: ts };
            minutos.set(t, v);
        }
        // aggTrade puede llegar levemente desordenado: open/close por timestamp del trade.
        if (ts < v.primerTs) { v.primerTs = ts; v.o = price; }
        if (ts >= v.ultimoTs) { v.ultimoTs = ts; v.c = price; }
        if (price > v.h) v.h = price;
        if (price < v.l) v.l = price;
        v.n++;
        const p = r8(idxFila(price, filaBase) * filaBase);
        let f = v.filas.get(p);
        if (!f) { f = { buy: 0, sell: 0 }; v.filas.set(p, f); }
        if (isSell) { f.sell += qty; v.sell += qty; } else { f.buy += qty; v.buy += qty; }
    }

    // Saca (y borra) los minutos ya cerrados, para volcarlos a la BD.
    function extraerCerrados(ahoraMs = Date.now()) {
        const actual = Math.floor(ahoraMs / 60000) * 60000;
        const out = [];
        for (const [t, v] of minutos) {
            if (t < actual) { out.push({ t, ...v }); minutos.delete(t); }
        }
        return out.sort((a, b) => a.t - b.t);
    }

    // Devuelve a memoria minutos que no se pudieron grabar (se re-suman a lo que haya llegado).
    function reinsertar(velas) {
        for (const v of velas) {
            const cur = minutos.get(v.t);
            if (!cur) { minutos.set(v.t, v); continue; }
            fusionarVela(cur, v);
        }
    }

    // Copia de lo que todavía no se volcó (vela en curso + atrasados), para lectura en vivo.
    function pendientes(desdeMs = 0) {
        const out = [];
        for (const [t, v] of minutos) if (t >= desdeMs) out.push({ t, ...v, filas: new Map([...v.filas].map(([p, f]) => [p, { ...f }])) });
        return out.sort((a, b) => a.t - b.t);
    }

    return { agregarTrade, extraerCerrados, reinsertar, pendientes, filaBase };
}

// Caché de precios individuales. Nunca sustituir un minuto persistido por un fragmento
// de la caché (por ejemplo, al reiniciar el proceso a mitad del minuto).
function crearDetalle(maxFilas = 300000) {
    const minutos = new Map();
    let cantidad = 0;
    return {
        agregarTrade({ price, qty, isSell, ts }) {
            if (!(price > 0 && qty > 0)) return;
            const t = Math.floor((Number(ts) || Date.now()) / 60000) * 60000;
            let filas = minutos.get(t);
            if (!filas) minutos.set(t, filas = new Map());
            let f = filas.get(price);
            if (!f) {
                filas.set(price, f = { buy: 0, sell: 0 });
                cantidad++;
            }
            f[isSell ? 'sell' : 'buy'] += qty;
            while (cantidad > maxFilas || minutos.size > 7500) {
                const primero = minutos.keys().next().value;
                cantidad -= minutos.get(primero).size;
                minutos.delete(primero);
            }
        },
        aplicar(velas) {
            const total = filas => {
                let suma = 0;
                for (const f of filas.values()) suma += f.buy + f.sell;
                return r8(suma);
            };
            for (const v of velas) {
                const filas = minutos.get(v.t);
                if (filas && total(filas) === total(v.filas)) {
                    v.filas = filas;
                    v.exacta = true;
                }
            }
        },
    };
}

// Expandir desde el POC hacia el vecino con más volumen.
function areaValor(filas, poc, objetivo) {
    const centro = filas.findIndex(f => f.p === poc);
    let lo = centro, hi = lo;
    const vol = i => filas[i] ? filas[i].buy + filas[i].sell : -1;
    let suma = vol(lo);
    while (suma < objetivo && (lo > 0 || hi < filas.length - 1)) {
        const abajo = vol(lo - 1), arriba = vol(hi + 1);
        suma += arriba > abajo || (arriba === abajo && hi + lo <= 2 * centro)
            ? vol(++hi) : vol(--lo);
    }
    return { val: filas[lo].p, vah: filas[hi].p };
}

// Suma b dentro de a (mismo minuto). a.o se queda con el open que ya tenía salvo que b sea
// anterior; c con el de b salvo que a sea posterior (sin timestamps, b se asume posterior).
function fusionarVela(a, b) {
    if (b.primerTs !== undefined && a.primerTs !== undefined && b.primerTs < a.primerTs) { a.o = b.o; a.primerTs = b.primerTs; }
    if (b.ultimoTs === undefined || a.ultimoTs === undefined || b.ultimoTs >= a.ultimoTs) { a.c = b.c; if (b.ultimoTs !== undefined) a.ultimoTs = b.ultimoTs; }
    a.h = Math.max(a.h, b.h); a.l = Math.min(a.l, b.l);
    a.buy += b.buy; a.sell += b.sell; a.n = (a.n || 0) + (b.n || 0);
    for (const [p, f] of b.filas) {
        const g = a.filas.get(p);
        if (g) { g.buy += f.buy; g.sell += f.sell; } else a.filas.set(p, { buy: f.buy, sell: f.sell });
    }
    return a;
}

// Racha más larga de filas consecutivas marcadas; devuelve los tramos de >= minApilado filas.
function tramosApilados(filasOrdenadas, campo, minApilado) {
    const out = [];
    let ini = -1;
    for (let i = 0; i <= filasOrdenadas.length; i++) {
        const on = i < filasOrdenadas.length && filasOrdenadas[i][campo];
        if (on && ini < 0) ini = i;
        if (!on && ini >= 0) {
            const largo = i - ini;
            if (largo >= minApilado) out.push({ desde: filasOrdenadas[ini].p, hasta: filasOrdenadas[i - 1].p, filas: largo });
            ini = -1;
        }
    }
    return out;
}

// velas1m: [{ t, o, h, l, c, filas: Map|obj(precioBase -> { buy, sell }) }] ordenadas por t.
// opts: { tfMin, tamFila, ratio, minOpuesto, minFila, minApilado }
function calcularFootprint(velas1m, opts = {}) {
    const tfMin      = Math.max(1, Math.floor(opts.tfMin || 1));
    const tamFila    = Number(opts.tamFila) > 0 ? Number(opts.tamFila) : 10;
    const ratio      = Number(opts.ratio) > 0 ? Number(opts.ratio) : 3;
    const minOpuesto = Math.max(0, Number(opts.minOpuesto) || 0);
    const minFila    = Math.max(0, Number(opts.minFila) || 0);
    const minApilado = Math.max(2, Math.floor(opts.minApilado || 3));
    const tfMs = tfMin * 60000;

    const valueArea = Math.min(100, Math.max(1, opts.valueArea || 70));
    const aproximar = new Set();
    if (opts.indicador && Math.abs(tamFila / opts.base - Math.round(tamFila / opts.base)) > 1e-8) {
        for (const v of velas1m) if (!v.exacta) aproximar.add(Math.floor(v.t / tfMs) * tfMs);
    }

    // 1) Reagrupar minutos al timeframe y las filas base al tamaño de fila pedido.
    const grupos = new Map();
    for (const v of velas1m) {
        const t = Math.floor(v.t / tfMs) * tfMs;
        const ancho = aproximar.has(t) ? Math.max(1, Math.round(tamFila / opts.base)) * opts.base : tamFila;
        let g = grupos.get(t);
        if (!g) { g = { t, ancho, o: v.o, h: v.h, l: v.l, c: v.c, filas: new Map() }; grupos.set(t, g); }
        else { g.h = Math.max(g.h, v.h); g.l = Math.min(g.l, v.l); g.c = v.c; }
        const filas = v.filas instanceof Map ? v.filas : new Map(Object.entries(v.filas || {}).map(([p, f]) => [Number(p), f]));
        for (const [pBase, f] of filas) {
            const i = idxFila(Number(pBase), ancho);
            let fila = g.filas.get(i);
            if (!fila) { fila = { buy: 0, sell: 0 }; g.filas.set(i, fila); }
            fila.buy += Number(f.buy) || 0;
            fila.sell += Number(f.sell) || 0;
        }
    }

    // 2) Imbalances por vela.
    const velas = [];
    for (const g of [...grupos.values()].sort((a, b) => a.t - b.t)) {
        if (opts.indicador && !g.filas.size) continue;
        const tamFila = g.ancho;
        const iLo = idxFila(g.l, tamFila), iHi = idxFila(g.h, tamFila);
        const vol = (i) => g.filas.get(i) || { buy: 0, sell: 0 };
        const filas = [];
        let buyTot = 0, sellTot = 0, poc = null, pocVol = -1;
        // Para el indicador sólo hacen falta las filas negociadas. Las diagonales
        // siguen consultando el índice contiguo, incluso si su volumen es cero.
        const indices = opts.indicador ? [...g.filas.keys()].sort((a,b) => a-b) : null;
        for (let j = 0; j < (indices ? indices.length : iHi - iLo + 1); j++) {
            const i = indices ? indices[j] : iLo + j;
            const f = vol(i);
            const total = f.buy + f.sell;
            const abajo = i > iLo ? vol(i - 1) : null;
            const arriba = i < iHi ? vol(i + 1) : null;
            const filaOk = total >= minFila && total > 0;
            const buyImb = !!(filaOk && abajo && abajo.sell >= minOpuesto && f.buy > 0 && f.buy > ratio * abajo.sell);
            const sellImb = !!(filaOk && arriba && arriba.buy >= minOpuesto && f.sell > 0 && f.sell > ratio * arriba.buy);
            const p = r8(i * tamFila);
            filas.push({ p, buy: r8(f.buy), sell: r8(f.sell), buyImb, sellImb });
            buyTot += f.buy; sellTot += f.sell;
            if (total > pocVol) { pocVol = total; poc = p; }
        }
        const buyImb = filas.filter(f => f.buyImb).length;
        const sellImb = filas.filter(f => f.sellImb).length;
        velas.push({
            t: g.t, o: g.o, h: g.h, l: g.l, c: g.c,
            buy: r8(buyTot), sell: r8(sellTot), delta: r8(buyTot - sellTot), vol: r8(buyTot + sellTot),
            poc, buyImb, sellImb,
            ...(opts.indicador ? {
                ancho: tamFila, aproximada: aproximar.has(g.t),
                ...areaValor(filas, poc, (buyTot + sellTot) * valueArea / 100),
            } : {
                apiladosBuy: tramosApilados(filas, 'buyImb', minApilado),
                apiladosSell: tramosApilados(filas, 'sellImb', minApilado),
                filas: filas.reverse(), // de arriba hacia abajo, como se lee un footprint
            }),
        });
    }
    return { velas, params: { tfMin, tamFila, ratio, minOpuesto, minFila, minApilado } };
}

// Zonas: suma de imbalances por fila de precio en toda la ventana. Una fila con imbalances
// compradores en varias velas distintas es la "zona compradora" que se ve a ojo.
function zonasDeImbalance(velas, { minVelas = 2 } = {}) {
    const zonas = new Map(); // p -> { p, velasBuy, velasSell } (velas con imbalance en esa fila)
    for (const v of velas) for (const f of v.filas) {
        if (!f.buyImb && !f.sellImb) continue;
        let z = zonas.get(f.p);
        if (!z) { z = { p: f.p, velasBuy: 0, velasSell: 0 }; zonas.set(f.p, z); }
        if (f.buyImb) z.velasBuy++;
        if (f.sellImb) z.velasSell++;
    }
    return [...zonas.values()]
        .filter(z => z.velasBuy >= minVelas || z.velasSell >= minVelas)
        .sort((a, b) => b.p - a.p);
}

// Percentiles del volumen por fila (buy+sell) y del lado menor, para elegir minFila/minOpuesto
// mirando la distribución real en vez de inventar un número.
function distribucionFilas(velas) {
    const tot = [], lado = [];
    for (const v of velas) for (const f of v.filas) {
        const t = f.buy + f.sell;
        if (t > 0) { tot.push(t); lado.push(f.buy, f.sell); }
    }
    const pct = (arr) => {
        if (!arr.length) return null;
        const s = [...arr].sort((a, b) => a - b);
        const q = (k) => r8(s[Math.min(s.length - 1, Math.floor(k * s.length))]);
        return { n: s.length, p10: q(0.10), p25: q(0.25), p50: q(0.50), p75: q(0.75), p90: q(0.90) };
    };
    return { filaTotal: pct(tot), porLado: pct(lado) };
}

module.exports = { crearDetalle, FILA_BASE, crearAcumulador, calcularFootprint, zonasDeImbalance, distribucionFilas, fusionarVela };

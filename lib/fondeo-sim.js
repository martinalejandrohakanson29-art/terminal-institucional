'use strict';
// Simulación de cuenta fondeada sobre los trades de un backtest de /acciones.
//
// Reglas relevadas de Funded Traders Club (ver simulacion/Mapa simulacion FTC.md y el motor de
// referencia simulacion/ftc_sim_engine.py). Todas son parámetros: los defaults reproducen la
// cuenta de 50K de la web y se pueden cambiar desde /acciones/fondeo.
//
//  · Balance = balance0 + Σ P&L − Σ retiros brutos.
//  · Piso trailing (modo 'eod'): min(balance0, mayor CIERRE DIARIO − DD). El quiebre se evalúa
//    trade a trade contra el piso de los cierres de días ANTERIORES (balance < piso → quemada).
//  · Challenge: pasa al cumplir ganancia ≥ objetivo y mejor día ≤ consistencia × ganancia
//    (borde inclusivo). Al pasar se cierra: el resto de los trades de ese día no cuentan.
//  · Funded: día ganador = P&L del día > mínimo. Con N días ganadores desde el último retiro
//    (y retiros < máximo) se retira al cierre del día: bruto = % × (ganancia − brutos previos),
//    cobrado = bruto × reparto. El balance baja el bruto, el piso no baja, el contador vuelve a 0.
//  · Carrera: challenge → (pasa) funded → (se quema o completa los retiros) challenge nuevo…
//    Cada intento de challenge cobra su costo; la funded cobra la activación (0 en FTC).

const TICK = 0.25;

const REGLAS_DEFAULT = {
    balance0: 50000, objetivo: 3000, dd: 2000,
    trailing: 'eod',            // 'eod' (cierre diario) | 'intradia' (pico trade a trade) | 'estatico'
    topePiso: true,             // el piso deja de subir al alcanzar el balance inicial
    consistencia: 50,           // % máximo del mejor día sobre la ganancia total (0 = sin regla)
    minDias: 0,                 // días operados mínimos para aprobar el challenge
    maxDias: 0,                 // días operados máximos del challenge (0 = sin límite) → "vencida"
    perdidaDiaria: 0,           // $ de pérdida máxima en el día del challenge (0 = sin límite)
    perdidaDiariaFunded: 0,     // ídem en la funded (si no viene, se copia perdidaDiaria)
    stopDiario: 0,              // stop diario PROPIO (no de la prop): al perder $X en el día no opera más ese día
    stopDiarioFunded: 0,        // ídem en la funded (si no viene, se copia stopDiario)
    accionPerdidaDiaria: 'pausar', // 'pausar' (no opera más ese día) | 'quemar'
    costoChallenge: 100, activacion: 0,
    ddFunded: 0,                // 0 = el mismo DD del challenge
    diasGanadores: 5, minDiaGanador: 0,
    consistenciaFunded: 0,      // % (0 = no bloquea retiros, como en FTC)
    maxRetiros: 4, porcRetiro: 50, reparto: 90, minRetiro: 0,
    modoRetiro: 'porcentaje',   // 'porcentaje' (% de la ganancia no retirada) | 'fijo' (montoRetiro) | 'excedente' (todo lo que sobra sobre el colchón)
    montoRetiro: 1000,
    colchonRetiro: 0,           // después del retiro el balance debe quedar ≥ piso + colchón (0 = sin colchón)
    colchonTipo: 'usd',         // 'usd' ($) | 'dd' (% del drawdown)
    trasUltimoRetiro: 'nuevo',  // 'nuevo' (cierra la funded y arranca otro challenge) | 'seguir'
    diaSiguiente: true,         // la cuenta siguiente arranca el día operativo siguiente
    corteDia: 'arg',            // 'arg' (medianoche Argentina) | 'cme' (18:00 Nueva York)
    cierreForzado: false,       // el backtest cierra todo a las 16:59 NY y no pasa el fin de semana
    // Contratos por tramos de colchón (balance − piso antes del trade): "0:1, 800:2, 1500:3" =
    // 1 contrato con colchón < $800, 2 desde $800, 3 desde $1.500. Vacío = contratos fijos.
    tramos: '',
    tramosFase: 'funded',       // 'funded' | 'challenge' | 'ambas'
    paralelo: 1,                // cuentas copiando los mismos trades (multiplica gasto y retiros)
    maxCuentas: 300,
};
const TAMANO_DEFAULT = { valorPunto: 2, contratos: 1, contratosFunded: 0, comision: 1.24, slippageTicks: 0 };  // contratosFunded 0 = igual que el challenge

const ENUMS = {
    trailing: ['eod', 'intradia', 'estatico'], accionPerdidaDiaria: ['pausar', 'quemar'],
    trasUltimoRetiro: ['nuevo', 'seguir'], corteDia: ['arg', 'cme'],
    modoRetiro: ['porcentaje', 'fijo', 'excedente'], colchonTipo: ['usd', 'dd'], tramosFase: ['funded', 'challenge', 'ambas'],
};
function normalizarReglas(r = {}) {
    const out = {};
    for (const [k, def] of Object.entries(REGLAS_DEFAULT)) {
        const v = r[k];
        if (typeof def === 'boolean') out[k] = v === undefined ? def : !!v;
        else if (typeof def === 'number') { const n = Number(v); out[k] = Number.isFinite(n) && v !== '' && v !== null ? Math.max(0, n) : def; }
        else out[k] = ENUMS[k] && ENUMS[k].includes(v) ? v : def;
    }
    if (r.perdidaDiariaFunded === undefined) out.perdidaDiariaFunded = out.perdidaDiaria;
    if (r.stopDiarioFunded === undefined) out.stopDiarioFunded = out.stopDiario;
    out.tramosLista = parsearTramos(r.tramos);
    out.tramos = out.tramosLista.map(t => `${t.desde}:${t.n}`).join(', ');
    out.balance0 = Math.max(1, out.balance0);
    out.diasGanadores = Math.max(1, Math.round(out.diasGanadores));
    out.paralelo = Math.max(1, Math.round(out.paralelo));
    out.maxCuentas = Math.min(1000, Math.max(1, Math.round(out.maxCuentas)));
    return out;
}
function parsearTramos(txt) {
    const lista = [];
    for (const parte of String(txt || '').split(/[,;]+/)) {
        const m = /^\s*(-?\d+(?:\.\d+)?)\s*[:=]\s*(\d+)\s*$/.exec(parte);
        if (m && Number(m[2]) >= 1) lista.push({ desde: Number(m[1]), n: Math.min(50, Number(m[2])) });
    }
    return lista.sort((a, b) => a.desde - b.desde).slice(0, 10);
}
function contratosTramo(lista, colchon) {
    let n = lista[0].n;
    for (const t of lista) if (colchon >= t.desde) n = t.n;
    return n;
}
function normalizarTamano(t = {}) {
    const out = {};
    for (const [k, def] of Object.entries(TAMANO_DEFAULT)) { const n = Number(t[k]); out[k] = Number.isFinite(n) && n >= 0 ? n : def; }
    out.contratos = Math.max(1, Math.round(out.contratos));
    out.contratosFunded = Math.max(0, Math.round(out.contratosFunded));
    return out;
}

// ── Día operativo ─────────────────────────────────────────────────────────────────────
const fmtNY = new Intl.DateTimeFormat('en-US', { timeZone: 'America/New_York', year: 'numeric', month: '2-digit', day: '2-digit', hour: '2-digit', hour12: false });
const cacheNY = new Map();
function offsetNY(ts) {          // minutos entre UTC y Nueva York para ese instante (cache por hora)
    const h = Math.floor(ts / 3600000);
    if (cacheNY.has(h)) return cacheNY.get(h);
    const p = Object.fromEntries(fmtNY.formatToParts(new Date(h * 3600000)).map(x => [x.type, x.value]));
    const local = Date.UTC(+p.year, +p.month - 1, +p.day, +p.hour % 24);
    const off = (local - h * 3600000) / 60000;
    cacheNY.set(h, off);
    return off;
}
function diaDe(ts, corte) {
    if (corte === 'cme') return new Date(ts + offsetNY(ts) * 60000 + 6 * 3600000).toISOString().slice(0, 10);
    return new Date(ts - 3 * 3600000).toISOString().slice(0, 10);
}

// Trades del backtest → P&L en USD de futuros (puntos × valor del punto × contratos − costos).
// extraN: cantidades de contratos adicionales a precalcular (tramos de colchón).
function aFuturos(trades, tamano, corteDia, baseQty = 1, extraN = []) {
    const T = normalizarTamano(tamano);
    const contratosFu = T.contratosFunded || T.contratos;
    return trades.map(t => {
        const legs = t.legs && t.legs.length ? t.legs : [{ id: 'X', lado: t.type === 'Long' ? 'long' : 'short', qty: baseQty, entrada: t.entryPrice, salida: t.exitPrice }];
        let puntos = 0;
        const calc = base => {
            let pnl = 0, contratos = 0, costos = 0;
            for (const leg of legs) {
                const sg = leg.lado === 'long' ? 1 : -1;
                const bq = t.baseQty || baseQty;
                const n = Math.max(1, Math.round(base * (leg.qty || bq) / bq));
                const pts = sg * (leg.salida - leg.entrada);
                const c = T.comision * n + 2 * T.slippageTicks * TICK * T.valorPunto * n;
                pnl += pts * T.valorPunto * n - c;
                costos += c; contratos += n;
                if (!String(leg.id).endsWith('_ADD')) puntos = pts;
            }
            return { pnl: Math.round(pnl * 100) / 100, contratos, costos };
        };
        const ch = calc(T.contratos), fu = contratosFu === T.contratos ? ch : calc(contratosFu);
        const porN = extraN.length ? Object.fromEntries([...new Set(extraN)].map(n => [n, n === T.contratos ? ch : n === contratosFu ? fu : calc(n)])) : undefined;
        return {
            ts: t.exitTs, entryTs: t.entryTs, dia: diaDe(t.exitTs, corteDia), type: t.type, reason: t.reason,
            agregado: !!t.agregado, puntos, ...ch, fu, porN, fuente: t.fuente || 0,
        };
    }).sort((a, b) => a.ts - b.ts);
}

// ── Una cuenta (challenge o funded) desde el trade `desde` ────────────────────────────
function simularCuenta(tipo, trades, desde, R, liviano = false) {
    const esFu = tipo === 'funded';
    const dd = esFu && R.ddFunded > 0 ? R.ddFunded : R.dd;
    const limDia = esFu ? R.perdidaDiariaFunded : R.perdidaDiaria;
    const stopPropio = esFu ? R.stopDiarioFunded : R.stopDiario;
    const tramos = R.tramosLista && R.tramosLista.length && (R.tramosFase === 'ambas' || R.tramosFase === tipo) ? R.tramosLista : null;
    const pnlDe = (t, colchonAntes) => tramos && t.porN ? t.porN[contratosTramo(tramos, colchonAntes)] : esFu && t.fu ? t.fu : t;
    const colchon = R.colchonTipo === 'dd' ? R.colchonRetiro / 100 * dd : R.colchonRetiro;
    const b0 = R.balance0;
    let bal = b0, maxCierres = b0, pico = b0, ganancia = 0, brutoRet = 0, netoRet = 0;
    let estado = 'activa', motivo = null, fin = trades.length, diaActual = null, pausado = false;
    let diasOperados = 0, diasGanadores = 0, cicloDesde = 0, nTrades = 0;
    const dias = [], retiros = [], ops = [];
    const tope = p => R.topePiso ? Math.min(b0, p) : p;
    const piso = () => R.trailing === 'estatico' ? b0 - dd : tope((R.trailing === 'eod' ? maxCierres : pico) - dd);

    function cerrarDia() {
        const d = dias[dias.length - 1];
        d.cierre = bal;
        maxCierres = Math.max(maxCierres, bal);
        if (tipo !== 'funded' || estado !== 'activa') return;
        d.ganador = d.pnl > R.minDiaGanador;
        if (d.ganador) diasGanadores++;
        if (diasGanadores < R.diasGanadores || retiros.length >= R.maxRetiros) return;
        if (R.consistenciaFunded > 0) {
            const ciclo = dias.slice(cicloDesde), g = ciclo.reduce((s, x) => s + x.pnl, 0);
            if (!(g > 0 && Math.max(...ciclo.map(x => x.pnl)) <= R.consistenciaFunded / 100 * g + 1e-9)) return;
        }
        // Nunca más que la ganancia no retirada; con colchón, el balance queda ≥ piso + colchón.
        // Si hoy no se puede retirar, el contador de días ganadores no vuelve a 0: se reintenta al
        // cierre de cada día siguiente.
        const disponible = ganancia - brutoRet;
        let bruto = R.modoRetiro === 'fijo' ? R.montoRetiro : R.modoRetiro === 'excedente' ? disponible : R.porcRetiro / 100 * disponible;
        bruto = Math.min(bruto, disponible);
        if (colchon > 0) bruto = Math.min(bruto, bal - piso() - colchon);
        if (!(bruto > 0) || bruto < R.minRetiro || (R.modoRetiro === 'fijo' && bruto < R.montoRetiro - 1e-9)) return;
        const neto = bruto * R.reparto / 100;
        bal -= bruto; brutoRet += bruto; netoRet += neto;
        d.cierre = bal;
        retiros.push({ dia: d.dia, bruto, neto, balance: bal, n: retiros.length + 1, diaN: dias.length, trades: nTrades });
        diasGanadores = 0; cicloDesde = dias.length;
        if (bal < piso()) { estado = 'quemada'; motivo = 'El retiro dejó el balance bajo el piso'; return; }
        if (retiros.length >= R.maxRetiros && R.trasUltimoRetiro === 'nuevo') { estado = 'completada'; motivo = `${R.maxRetiros} retiros cobrados`; }
    }

    let k = desde;
    for (; k < trades.length; k++) {
        const t = trades[k];
        if (t.dia !== diaActual) {
            if (diaActual !== null) {
                cerrarDia();
                if (estado !== 'activa') { fin = k; break; }
            }
            if (tipo === 'challenge' && R.maxDias > 0 && diasOperados >= R.maxDias) { estado = 'vencida'; motivo = `Superó los ${R.maxDias} días operados sin aprobar`; fin = k; break; }
            diaActual = t.dia; diasOperados++; pausado = false;
            dias.push({ dia: t.dia, pnl: 0, trades: 0, cierre: bal, ganador: false });
        }
        const d = dias[dias.length - 1];
        if (pausado) { if (!liviano) { const x = pnlDe(t, bal - piso()); ops.push({ ...t, pnl: x.pnl, contratos: x.contratos, costos: x.costos, fu: undefined, omitido: true, balance: bal, piso: piso() }); } continue; }
        const pisoAntes = piso();
        const x = pnlDe(t, bal - pisoAntes);
        bal += x.pnl; ganancia += x.pnl; d.pnl += x.pnl; d.trades++; d.cierre = bal; nTrades++;
        if (!liviano) ops.push({ ...t, pnl: x.pnl, contratos: x.contratos, costos: x.costos, fu: undefined, balance: bal, piso: pisoAntes });
        if (bal < pisoAntes) {
            estado = 'quemada'; motivo = `Balance $${bal.toFixed(0)} bajo el piso $${pisoAntes.toFixed(0)}`;
            if (!liviano) ops[ops.length - 1].quemo = true;
            fin = k + 1; break;
        }
        if (limDia > 0 && d.pnl <= -limDia) {
            if (R.accionPerdidaDiaria === 'quemar') {
                estado = 'quemada'; motivo = `Pérdida diaria de $${(-d.pnl).toFixed(0)} (límite $${limDia})`;
                if (!liviano) ops[ops.length - 1].quemo = true;
                fin = k + 1; break;
            }
            pausado = true;
        }
        if (stopPropio > 0 && d.pnl <= -stopPropio) pausado = true;
        pico = Math.max(pico, bal);
        if (tipo === 'challenge' && ganancia >= R.objetivo && diasOperados >= R.minDias) {
            const mejor = Math.max(...dias.map(x => x.pnl));
            if (R.consistencia <= 0 || mejor <= R.consistencia / 100 * ganancia + 1e-9) {
                estado = 'pasada'; motivo = `Objetivo $${R.objetivo} alcanzado`;
                if (!liviano) ops[ops.length - 1].paso = true;
                fin = k + 1; break;
            }
        }
    }
    // Se acabaron los trades con la cuenta abierta: cierra el último día (puede disparar un retiro).
    // Si terminó en medio de un día (pasada/quemada), ese cierre parcial entra al piso mostrado.
    if (dias.length) {
        if (estado === 'activa') cerrarDia();
        else maxCierres = Math.max(maxCierres, bal);
    }

    const mejorDia = dias.length ? Math.max(...dias.map(x => x.pnl)) : 0;
    const primero = trades[desde], ultimo = trades[Math.max(desde, fin - 1)];
    const cuenta = {
        tipo, estado, motivo, dd,
        inicioIdx: desde, finIdx: fin, ultimoDia: fin > desde && ultimo ? ultimo.dia : null,
        desdeTs: primero && fin > desde ? primero.ts : null, hastaTs: ultimo && fin > desde ? ultimo.ts : null,
        balance: bal, piso: piso(), ganancia, mejorDia,
        consistenciaPct: ganancia > 0 ? mejorDia / ganancia * 100 : null,
        diasOperados, diasGanadores, trades: fin - desde,
        retiros, brutoRetirado: brutoRet, netoRetirado: netoRet,
    };
    if (tipo === 'challenge') {
        cuenta.faltaObjetivo = Math.max(0, R.objetivo - ganancia);
        cuenta.gananciaParaConsistencia = R.consistencia > 0 && mejorDia > 0 ? mejorDia / (R.consistencia / 100) : null;
    }
    if (!liviano) { cuenta.ops = ops; cuenta.dias = dias; }
    return cuenta;
}

function siguienteInicio(trades, c, R) {
    if (c.estado === 'activa') return trades.length;
    let i = c.finIdx;
    if (R.diaSiguiente && c.ultimoDia) while (i < trades.length && trades[i].dia === c.ultimoDia) i++;
    return i;
}

// ── Carrera secuencial: challenge → funded → challenge… sobre todo el período ─────────
function simularCarrera(trades, R, liviano = false) {
    const cuentas = [];
    let i = 0, intento = 0, truncada = false;
    while (i < trades.length) {
        if (cuentas.length >= R.maxCuentas) { truncada = true; break; }
        intento++;
        const ch = simularCuenta('challenge', trades, i, R, liviano);
        ch.intento = intento; cuentas.push(ch);
        i = siguienteInicio(trades, ch, R);
        if (ch.estado !== 'pasada') continue;
        const fu = simularCuenta('funded', trades, i, R, liviano);
        fu.intento = intento; cuentas.push(fu);
        i = siguienteInicio(trades, fu, R);
    }
    const ch = cuentas.filter(c => c.tipo === 'challenge'), fu = cuentas.filter(c => c.tipo === 'funded');
    const x = R.paralelo;
    const gasto = (ch.length * R.costoChallenge + fu.length * R.activacion) * x;
    const retiros = fu.reduce((s, c) => s + c.netoRetirado, 0) * x;
    const kpis = {
        gasto, retiros, roi: retiros - gasto, cuentasCreadas: cuentas.length * x,
        challenges: ch.length, funded: fu.length,
        challengesPasados: ch.filter(c => c.estado === 'pasada').length,
        challengesActivos: ch.filter(c => c.estado === 'activa').length,
        quemadas: cuentas.filter(c => c.estado === 'quemada').length,
        quemadasChallenge: ch.filter(c => c.estado === 'quemada').length,
        quemadasFunded: fu.filter(c => c.estado === 'quemada').length,
        vencidas: ch.filter(c => c.estado === 'vencida').length,
        completadas: fu.filter(c => c.estado === 'completada').length,
        cantRetiros: fu.reduce((s, c) => s + c.retiros.length, 0),
        fundedConRetiro: fu.filter(c => c.retiros.length > 0).length,
        paralelo: x, truncada,
    };
    Object.assign(kpis, metricasCarrera(trades, cuentas, R, kpis));
    return { cuentas, kpis };
}

const diasEntre = (a, b) => Math.round((Date.parse(b) - Date.parse(a)) / 86400000);

// Métricas de "negocio" de la carrera: tasas, costo por resultado, plata puesta de tu bolsillo
// y rachas. Las compras de un día se cuentan antes que los retiros de ese día (conservador).
function metricasCarrera(trades, cuentas, R, k) {
    const x = R.paralelo;
    const ch = cuentas.filter(c => c.tipo === 'challenge');
    const ev = [];
    for (const c of cuentas) {
        const dia = trades[c.inicioIdx] && trades[c.inicioIdx].dia;
        const costo = c.tipo === 'challenge' ? R.costoChallenge : R.activacion;
        if (dia && costo) ev.push({ dia, o: 0, v: -costo * x, tipo: c.tipo });
        c.retiros.forEach(r => ev.push({ dia: r.dia, o: 1, v: r.neto * x }));
    }
    ev.sort((a, b) => a.dia < b.dia ? -1 : a.dia > b.dia ? 1 : a.o - b.o);
    let caja = 0, minCaja = 0, recupero = null, estuvoNegativo = false;
    for (const e of ev) {
        caja += e.v;
        if (caja < minCaja) minCaja = caja;
        if (caja < 0) { estuvoNegativo = true; recupero = null; }
        else if (estuvoNegativo && recupero === null) recupero = e.dia;
    }
    // Rachas y gasto acumulado hasta cada pase / cada cobro (incluye la racha abierta al final).
    let racha = 0, rachaMax = 0, acPase = 0, maxAntesPase = 0, acCobro = 0, maxAntesCobro = 0;
    for (const c of cuentas) {
        if (c.tipo === 'challenge') {
            acPase += R.costoChallenge * x; acCobro += R.costoChallenge * x;
            if (c.estado === 'pasada') { racha = 0; maxAntesPase = Math.max(maxAntesPase, acPase); acPase = 0; }
            else if (c.estado !== 'activa') { racha++; rachaMax = Math.max(rachaMax, racha); }
        } else {
            acCobro += R.activacion * x;
            if (c.retiros.length) { maxAntesCobro = Math.max(maxAntesCobro, acCobro); acCobro = 0; }
        }
    }
    const pasadas = ch.filter(c => c.estado === 'pasada');
    // Para las tasas solo cuentan los intentos resueltos: no los que siguen abiertos al final
    // de los datos (challenge activo, o funded activa sin retiro todavía).
    let resueltos = 0, fuResueltas = 0;
    cuentas.forEach((c, i) => {
        if (c.tipo === 'funded') { if (c.retiros.length || c.estado !== 'activa') fuResueltas++; return; }
        if (c.estado === 'quemada' || c.estado === 'vencida') resueltos++;
        else if (c.estado === 'pasada') { const f = cuentas[i + 1]; if (f && f.tipo === 'funded' && (f.retiros.length || f.estado !== 'activa')) resueltos++; }
    });
    const fuCobro = cuentas.filter(c => c.tipo === 'funded' && c.retiros.length);
    return {
        challengeAPago: resueltos ? k.fundedConRetiro / resueltos : null, intentosResueltos: resueltos,
        fundedAPago: fuResueltas ? k.fundedConRetiro / fuResueltas : null,
        costoPorPase: k.challengesPasados ? k.gasto / k.challengesPasados : null,
        costoPorFundedCobrada: k.fundedConRetiro ? k.gasto / k.fundedConRetiro : null,
        maxBolsillo: -minCaja,
        recuperoDia: recupero, diasHastaRecupero: recupero && ev.length ? diasEntre(ev[0].dia, recupero) : null,
        rachaMaxFallidos: rachaMax,
        maxGastoAntesPase: Math.max(maxAntesPase, acPase), gastoSinPaseAbierto: acPase,
        maxGastoAntesCobro: Math.max(maxAntesCobro, acCobro), gastoSinCobroAbierto: acCobro,
        tradesAlPase: promedio(pasadas.map(c => c.trades)),
        tradesAlPrimerCobro: promedio(fuCobro.map(c => c.retiros[0].trades)),
    };
}

// ── Arranques: un challenge empezando en cada día del período ──────────────────────────
const mediana = a => { if (!a.length) return null; const s = [...a].sort((x, y) => x - y), m = s.length >> 1; return s.length % 2 ? s[m] : (s[m - 1] + s[m]) / 2; };
const promedio = a => a.length ? a.reduce((s, x) => s + x, 0) / a.length : null;

function percentil(a, p) {
    if (!a.length) return null;
    const s = [...a].sort((x, y) => x - y);
    return s[Math.min(s.length - 1, Math.ceil(p * s.length) - 1)];
}

// Desde el trade s: challenge tras challenge (con su funded si pasa) hasta el primer retiro.
function hastaPrimerCobro(trades, s, R) {
    let i = s, challenges = 0, gasto = 0, racha = 0, rachaMax = 0;
    const dia0 = trades[s].dia;
    while (i < trades.length) {
        const ch = simularCuenta('challenge', trades, i, R, true);
        challenges++; gasto += R.costoChallenge;
        i = siguienteInicio(trades, ch, R);
        if (ch.estado !== 'pasada') { if (ch.estado !== 'activa') rachaMax = Math.max(rachaMax, ++racha); continue; }
        racha = 0; gasto += R.activacion;
        const fu = simularCuenta('funded', trades, i, R, true);
        if (fu.retiros.length) return { cobro: true, challenges, gasto, rachaMax, dias: diasEntre(dia0, fu.retiros[0].dia) };
        i = siguienteInicio(trades, fu, R);
    }
    return { cobro: false, challenges, gasto, rachaMax };
}

function analizarArranques(trades, R) {
    const inicios = [];
    trades.forEach((t, i) => { if (i === 0 || t.dia !== trades[i - 1].dia) inicios.push(i); });
    const filas = inicios.map(s => {
        const ch = simularCuenta('challenge', trades, s, R, true);
        const f = { dia: trades[s].dia, estado: ch.estado, dias: ch.diasOperados, trades: ch.trades, ganancia: ch.ganancia };
        if (ch.estado === 'pasada') {
            const fu = simularCuenta('funded', trades, siguienteInicio(trades, ch, R), R, true);
            const r1 = fu.retiros[0];
            f.funded = { estado: fu.estado, retiros: fu.retiros.length, neto: fu.netoRetirado, dias: fu.diasOperados,
                diasPrimerRetiro: r1 ? r1.diaN : null, tradesPrimerRetiro: r1 ? r1.trades : null };
        }
        f.cobro = hastaPrimerCobro(trades, s, R);
        return f;
    });
    const term = filas.filter(f => f.estado !== 'activa');
    const pas = filas.filter(f => f.estado === 'pasada'), que = filas.filter(f => f.estado === 'quemada');
    const fus = pas.map(f => f.funded);
    // Resuelta = ya cobró, o terminó (quemada/completada). Una activa sin retiro todavía no dice nada.
    const fusTerm = fus.filter(f => f.estado !== 'activa' || f.retiros > 0);
    const passRate = term.length ? pas.length / term.length : null;
    const netoFunded = promedio(fus.map(f => f.neto));
    const ev = passRate != null && netoFunded != null ? passRate * (netoFunded - R.activacion) - R.costoChallenge
        : passRate === 0 ? -R.costoChallenge : null;
    const tasaPrimerRetiro = fusTerm.length ? fusTerm.filter(f => f.retiros > 0).length / fusTerm.length : null;
    const challengeAPago = passRate != null && tasaPrimerRetiro != null ? passRate * tasaPrimerRetiro : passRate === 0 ? 0 : null;
    const conRetiro = fus.filter(f => f.retiros > 0);
    // Comprando challenges desde cada día hasta el primer cobro.
    const cob = filas.map(f => f.cobro), cobraron = cob.filter(c => c.cobro);
    const gastos = cobraron.map(c => c.gasto);
    return {
        filas,
        resumen: {
            arranques: filas.length, terminados: term.length, pasados: pas.length, quemados: que.length,
            vencidos: filas.filter(f => f.estado === 'vencida').length, enCurso: filas.length - term.length,
            passRate,
            diasParaPasar: { mediana: mediana(pas.map(f => f.dias)), promedio: promedio(pas.map(f => f.dias)), max: pas.length ? Math.max(...pas.map(f => f.dias)) : null },
            diasParaQuemar: { mediana: mediana(que.map(f => f.dias)), promedio: promedio(que.map(f => f.dias)) },
            funded: fus.length,
            fundedConRetiro: fus.filter(f => f.retiros > 0).length,
            fundedQuemadasSinRetiro: fus.filter(f => f.estado === 'quemada' && f.retiros === 0).length,
            tasaPrimerRetiro, challengeAPago,
            costoPorPase: passRate ? R.costoChallenge / passRate : null,
            costoPorPago: challengeAPago ? (R.costoChallenge + (passRate || 0) * R.activacion) / challengeAPago : null,
            tradesAlPase: promedio(pas.map(f => f.trades)),
            diasPrimerRetiro: mediana(conRetiro.map(f => f.diasPrimerRetiro)),
            tradesPrimerRetiro: promedio(conRetiro.map(f => f.tradesPrimerRetiro)),
            hastaCobro: {
                cobraron: cobraron.length, sinResolver: cob.length - cobraron.length,
                pct: cob.length ? cobraron.length / cob.length : null,
                challenges: { mediana: mediana(cobraron.map(c => c.challenges)), max: cobraron.length ? Math.max(...cobraron.map(c => c.challenges)) : null },
                gasto: { mediana: mediana(gastos), p90: percentil(gastos, 0.9), max: gastos.length ? Math.max(...gastos) : null, min: gastos.length ? Math.min(...gastos) : null },
                diasCalendario: mediana(cobraron.map(c => c.dias)),
                rachaMaxFallidos: cob.length ? Math.max(...cob.map(c => c.rachaMax)) : 0,
                gastoMaxSinResolver: cob.length - cobraron.length ? Math.max(...cob.filter(c => !c.cobro).map(c => c.gasto)) : null,
            },
            retirosPromedio: promedio(fus.map(f => f.retiros)),
            netoPromedioFunded: netoFunded,
            evPorIntento: ev,
            costoPorFunded: passRate ? (R.costoChallenge / passRate) + R.activacion : null,
        },
    };
}

// ── Combinación de varias fuentes (backtests y CSV importados) ─────────────────────────
// fuentes: [{ nombre, trades }] en orden de PRIORIDAD (la primera gana cuando dos posiciones
// abren en el mismo minuto). Se recorren las posiciones por hora de entrada y se omiten las que
// violan algún límite: máximo de posiciones abiertas a la vez, de trades por día (total o por
// fuente). Un trade omitido no cambia a los demás (cada estrategia es independiente).
const COMB_DEFAULT = { maxAbiertas: 1, maxTradesDia: 0, maxTradesDiaFuente: 0, periodoComun: true, desde: '', hasta: '' };
function normalizarComb(c = {}) {
    const n = (v, def) => { const x = Number(v); return Number.isFinite(x) && x >= 0 && v !== '' && v !== null ? Math.round(x) : def; };
    const fecha = v => /^\d{4}-\d{2}-\d{2}$/.test(String(v || '')) ? v : '';
    return {
        maxAbiertas: n(c.maxAbiertas, COMB_DEFAULT.maxAbiertas), maxTradesDia: n(c.maxTradesDia, 0), maxTradesDiaFuente: n(c.maxTradesDiaFuente, 0),
        periodoComun: c.periodoComun === undefined ? COMB_DEFAULT.periodoComun : !!c.periodoComun, desde: fecha(c.desde), hasta: fecha(c.hasta),
    };
}
function combinarFuentes(fuentes, opciones = {}, corteDia = 'arg') {
    const O = normalizarComb(opciones);
    const rangos = fuentes.map(f => f.rango || { desde: Math.min(...f.trades.map(t => t.entryTs)), hasta: Math.max(...f.trades.map(t => t.exitTs)) });
    const conTrades = rangos.filter((r, i) => fuentes[i].trades.length);
    let desde = conTrades.length ? Math.min(...conTrades.map(r => r.desde)) : 0, hasta = conTrades.length ? Math.max(...conTrades.map(r => r.hasta)) : 0;
    if (O.periodoComun && fuentes.length > 1 && conTrades.length) { desde = Math.max(...conTrades.map(r => r.desde)); hasta = Math.min(...conTrades.map(r => r.hasta)); }
    if (O.desde) desde = Math.max(desde, Date.parse(O.desde + 'T03:00:00Z'));
    if (O.hasta) hasta = Math.min(hasta, Date.parse(O.hasta + 'T03:00:00Z') + 86400000 - 1);
    const todas = [];
    fuentes.forEach((f, i) => f.trades.forEach(t => todas.push({ ...t, fuente: i })));
    const enRango = todas.filter(t => t.entryTs >= desde && t.entryTs <= hasta)
        .sort((a, b) => a.entryTs - b.entryTs || a.fuente - b.fuente);
    const porFuente = fuentes.map((f, i) => ({ nombre: f.nombre, tipo: f.tipo, total: f.trades.length, enPeriodo: 0, aceptados: 0, omAbiertas: 0, omDia: 0, omDiaFuente: 0, desde: rangos[i].desde, hasta: rangos[i].hasta }));
    const abiertas = [], aceptados = [], porDia = new Map(), porDiaFuente = new Map();
    for (const t of enRango) {
        const pf = porFuente[t.fuente];
        pf.enPeriodo++;
        for (let j = abiertas.length - 1; j >= 0; j--) if (abiertas[j] <= t.entryTs) abiertas.splice(j, 1);
        const dia = diaDe(t.entryTs, corteDia), kf = dia + '|' + t.fuente;
        if (O.maxAbiertas > 0 && abiertas.length >= O.maxAbiertas) { pf.omAbiertas++; continue; }
        if (O.maxTradesDia > 0 && (porDia.get(dia) || 0) >= O.maxTradesDia) { pf.omDia++; continue; }
        if (O.maxTradesDiaFuente > 0 && (porDiaFuente.get(kf) || 0) >= O.maxTradesDiaFuente) { pf.omDiaFuente++; continue; }
        abiertas.push(t.exitTs);
        porDia.set(dia, (porDia.get(dia) || 0) + 1); porDiaFuente.set(kf, (porDiaFuente.get(kf) || 0) + 1);
        aceptados.push(t); pf.aceptados++;
    }
    return { trades: aceptados, porFuente, rango: { desde, hasta }, opciones: O };
}
// P&L por fuente y correlación diaria entre fuentes (sobre los trades aceptados).
function resumenFuentes(trades, porFuente) {
    const dias = [...new Set(trades.map(t => t.dia))].sort();
    const idx = new Map(dias.map((d, i) => [d, i]));
    const series = porFuente.map(() => new Array(dias.length).fill(0));
    porFuente.forEach(pf => { pf.pnl = 0; pf.ganadores = 0; pf.peorDia = 0; pf.mejorDia = 0; });
    for (const t of trades) { const pf = porFuente[t.fuente]; pf.pnl += t.pnl; if (t.pnl > 0) pf.ganadores++; series[t.fuente][idx.get(t.dia)] += t.pnl; }
    series.forEach((s, i) => { porFuente[i].peorDia = s.length ? Math.min(...s) : 0; porFuente[i].mejorDia = s.length ? Math.max(...s) : 0; });
    const corr = (a, b) => {
        const n = a.length; if (n < 3) return null;
        const ma = a.reduce((x, y) => x + y, 0) / n, mb = b.reduce((x, y) => x + y, 0) / n;
        let num = 0, da = 0, db = 0;
        for (let i = 0; i < n; i++) { num += (a[i] - ma) * (b[i] - mb); da += (a[i] - ma) ** 2; db += (b[i] - mb) ** 2; }
        return da && db ? num / Math.sqrt(da * db) : null;
    };
    const correlaciones = [];
    for (let i = 0; i < series.length; i++) for (let j = i + 1; j < series.length; j++) correlaciones.push({ a: i, b: j, r: corr(series[i], series[j]) });
    return { porFuente, correlaciones };
}

// ── Monte Carlo: carreras sobre años sintéticos armados con días reales ───────────────
// Se sortean (con reposición) bloques de días consecutivos del período: un día conserva todos
// sus trades y su orden (dos pérdidas el mismo día siguen juntas) y el bloque conserva algo de
// las rachas. Los días de mercado sin trades también entran al sorteo, así la frecuencia de
// operación es la real. Ojo: solo reordena los trades históricos, no corrige el sobreajuste.
const MC_DEFAULT = { simulaciones: 10000, bloque: 5, dias: 0, semilla: 1 };
function normalizarMC(m = {}) {
    const n = (v, def) => { const x = Number(v); return Number.isFinite(x) && x >= 0 ? Math.round(x) : def; };
    return {
        simulaciones: Math.min(20000, Math.max(100, n(m.simulaciones, MC_DEFAULT.simulaciones))),
        bloque: Math.min(60, Math.max(1, n(m.bloque, MC_DEFAULT.bloque))),
        dias: Math.min(2000, n(m.dias, MC_DEFAULT.dias)),        // 0 = la misma cantidad que el período real
        semilla: n(m.semilla, MC_DEFAULT.semilla),
    };
}
function rng(semilla) {         // mulberry32: reproducible con la misma semilla
    let a = (semilla >>> 0) || 1;
    return () => { a = (a + 0x6D2B79F5) >>> 0; let t = a; t = Math.imul(t ^ (t >>> 15), t | 1); t ^= t + Math.imul(t ^ (t >>> 7), t | 61); return ((t ^ (t >>> 14)) >>> 0) / 4294967296; };
}
// Días de mercado del período (lunes a viernes, más cualquier día que haya tenido trades).
function diasDeMercado(trades, rango, corte) {
    const porDia = new Map();
    trades.forEach(t => { if (!porDia.has(t.dia)) porDia.set(t.dia, []); porDia.get(t.dia).push(t); });
    const set = new Set(porDia.keys());
    if (rango && rango.desde && rango.hasta) {
        for (let ts = rango.desde; ts <= rango.hasta; ts += 86400000) {
            const d = diaDe(ts, corte), dow = new Date(d + 'T12:00:00Z').getUTCDay();
            if (dow >= 1 && dow <= 5) set.add(d);
        }
    }
    return [...set].sort().map(d => porDia.get(d) || []);
}
const DIA0 = Date.parse('2001-01-01T00:00:00Z');
function montecarlo(trades, R, opciones, rango) {
    const M = normalizarMC(opciones);
    const dias = diasDeMercado(trades, rango, R.corteDia);
    if (!dias.length || !trades.length) return { opciones: M, error: 'Sin trades para sortear.' };
    const H = M.dias || dias.length, B = Math.min(M.bloque, dias.length), aleatorio = rng(M.semilla);
    const x = R.paralelo, res = [];
    const etiquetas = Array.from({ length: H }, (_, k) => new Date(DIA0 + k * 86400000).toISOString().slice(0, 10));
    for (let s = 0; s < M.simulaciones; s++) {
        const seq = [];
        let k = 0;
        while (k < H) {
            const ini = Math.floor(aleatorio() * (dias.length - B + 1));
            for (let j = 0; j < B && k < H; j++, k++) {
                const dia = etiquetas[k];
                for (const t of dias[ini + j]) seq.push({ dia, pnl: t.pnl, fu: t.fu, porN: t.porN });   // lo único que usa la simulación liviana
            }
        }
        const { cuentas, kpis: kk } = simularCarrera(seq, R, true);
        // Gasto y días hasta el primer cobro.
        let gasto = 0, primer = null;
        for (const c of cuentas) {
            gasto += (c.tipo === 'challenge' ? R.costoChallenge : R.activacion) * x;
            if (c.tipo === 'funded' && c.retiros.length) { primer = c.retiros[0].dia; break; }
        }
        res.push({
            neto: kk.roi, gasto: kk.gasto, retiros: kk.retiros, bolsillo: kk.maxBolsillo, racha: kk.rachaMaxFallidos,
            challenges: kk.challenges - kk.challengesActivos, pasados: kk.challengesPasados, fundedConRetiro: kk.fundedConRetiro, resueltos: kk.intentosResueltos,
            cobro: primer !== null, gastoPrimer: gasto, diasPrimer: primer !== null ? diasEntre('2001-01-01', primer) + 1 : null,
            sinDatos: !kk.challenges,
        });
    }
    const q = (arr, ps) => { const v = arr.filter(Number.isFinite).sort((a, b) => a - b); return Object.fromEntries(ps.map(p => [`p${p}`, v.length ? v[Math.min(v.length - 1, Math.max(0, Math.ceil(p / 100 * v.length) - 1))] : null])); };
    const N = res.length, frac = f => res.filter(f).length / N;
    const P = [5, 10, 25, 50, 75, 90, 95];
    const cob = res.filter(r => r.cobro);
    const sumRes = res.reduce((a, r) => a + r.resueltos, 0), sumCob = res.reduce((a, r) => a + r.fundedConRetiro, 0);
    const sumCh = res.reduce((a, r) => a + r.challenges, 0), sumPas = res.reduce((a, r) => a + r.pasados, 0);
    // Probabilidad de gastar más de X antes del primer cobro (sin cobro en el horizonte = el gasto total).
    const costo = R.costoChallenge * x;
    const umbrales = [1, 2, 3, 4, 5, 6, 8, 10].map(n => n * costo);
    const curva = umbrales.map(u => ({ umbral: u, prob: frac(r => r.gastoPrimer > u + 1e-9) }));
    // Histograma del neto.
    const netos = res.map(r => r.neto), mn = Math.min(...netos), mx = Math.max(...netos);
    const nb = 30, ancho = (mx - mn) / nb || 1, hist = new Array(nb).fill(0);
    netos.forEach(v => hist[Math.min(nb - 1, Math.floor((v - mn) / ancho))]++);
    return {
        opciones: { ...M, dias: H }, diasReales: dias.length, diasConTrades: dias.filter(d => d.length).length,
        probCobro: frac(r => r.cobro), probNetoPositivo: frac(r => r.neto > 0), probSinPase: frac(r => r.pasados === 0),
        passRate: sumCh ? sumPas / sumCh : null, challengeAPago: sumRes ? sumCob / sumRes : null,
        neto: { ...q(netos, P), media: netos.reduce((a, b) => a + b, 0) / N },
        retiros: q(res.map(r => r.retiros), [10, 50, 90]),
        gasto: q(res.map(r => r.gasto), [50, 90, 95]),
        bolsillo: q(res.map(r => r.bolsillo), [50, 75, 90, 95, 99]),
        gastoPrimerCobro: q(cob.map(r => r.gastoPrimer), [50, 75, 90, 95]),
        diasPrimerCobro: q(cob.map(r => r.diasPrimer), [25, 50, 75, 90]),
        racha: { ...q(res.map(r => r.racha), [50, 90, 95]), max: Math.max(...res.map(r => r.racha)), prob3: frac(r => r.racha >= 3), prob5: frac(r => r.racha >= 5) },
        curvaGasto: curva,
        histograma: { desde: mn, ancho, cuentas: hist },
    };
}

function simular(tradesBacktest, entrada = {}, baseQty = 1) {
    const R = normalizarReglas(entrada.reglas);
    const T = normalizarTamano(entrada.tamano);
    const trades = aFuturos(tradesBacktest, T, R.corteDia, baseQty, R.tramosLista.map(t => t.n));
    const fuentes = entrada.porFuente ? resumenFuentes(trades, entrada.porFuente) : undefined;
    const carrera = simularCarrera(trades, R);
    const arranques = analizarArranques(trades, R);
    const dias = new Map();
    trades.forEach(t => dias.set(t.dia, (dias.get(t.dia) || 0) + t.pnl));
    const pnlDias = [...dias.values()];
    const resumenTrades = {
        trades: trades.length, dias: dias.size,
        pnlTotal: trades.reduce((s, t) => s + t.pnl, 0),
        costos: trades.reduce((s, t) => s + t.costos, 0),
        ganadores: trades.filter(t => t.pnl > 0).length,
        mejorDia: pnlDias.length ? Math.max(...pnlDias) : 0, peorDia: pnlDias.length ? Math.min(...pnlDias) : 0,
        diasPositivos: pnlDias.filter(v => v > 0).length,
        promedioDia: promedio(pnlDias) || 0,
    };
    const mc = entrada.montecarlo ? montecarlo(trades, R, entrada.montecarlo, entrada.rango) : undefined;
    return { reglas: R, tamano: T, resumenTrades, ...carrera, arranques, montecarlo: mc, fuentes };
}

module.exports = { COMB_DEFAULT, normalizarComb, combinarFuentes, resumenFuentes, MC_DEFAULT, normalizarMC, montecarlo, REGLAS_DEFAULT, TAMANO_DEFAULT, normalizarReglas, normalizarTamano, diaDe, aFuturos, simularCuenta, simularCarrera, analizarArranques, simular };

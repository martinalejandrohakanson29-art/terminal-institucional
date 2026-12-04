'use strict';
// Importa la "Lista de operaciones" exportada por TradingView (CSV, en español o inglés) y la
// convierte al formato de trades del backtest de /acciones, para simularla en /acciones/fondeo.
//
//  · Cada operación de TV son dos filas (entrada y salida) con el mismo número. En estrategias
//    con pyramiding (Press Winners) el agregado es otra operación (señal con "ADD"): se agrupa
//    con la entrada base que estaba abierta en la misma dirección, como una sola posición.
//  · Las fechas vienen en la zona horaria del gráfico al exportar: hay que indicarla.
//  · El P&L se recalcula después desde los precios (puntos × valor del punto × contratos), así
//    que la comisión y el tamaño con que se exportó no importan.

const ZONAS = ['America/Argentina/Buenos_Aires', 'America/New_York', 'Etc/UTC'];

function parsearLineaCsv(linea, sep) {
    const out = [];
    let cur = '', comillas = false;
    for (let i = 0; i < linea.length; i++) {
        const ch = linea[i];
        if (comillas) {
            if (ch === '"') { if (linea[i + 1] === '"') { cur += '"'; i++; } else comillas = false; }
            else cur += ch;
        } else if (ch === '"') comillas = true;
        else if (ch === sep) { out.push(cur); cur = ''; }
        else cur += ch;
    }
    out.push(cur);
    return out.map(x => x.trim());
}

// "2026-12-01 16:20" en la zona `tz` → timestamp UTC.
const fmts = new Map();
function offsetMin(tz, ts) {
    if (!fmts.has(tz)) fmts.set(tz, new Intl.DateTimeFormat('en-US', { timeZone: tz, hourCycle: 'h23', year: 'numeric', month: '2-digit', day: '2-digit', hour: '2-digit', minute: '2-digit' }));
    const p = Object.fromEntries(fmts.get(tz).formatToParts(new Date(ts)).map(x => [x.type, x.value]));
    return (Date.UTC(+p.year, +p.month - 1, +p.day, +p.hour, +p.minute) - Math.floor(ts / 60000) * 60000) / 60000;
}
function aTimestamp(texto, tz) {
    const m = /^(\d{4})-(\d{2})-(\d{2})[ T](\d{1,2}):(\d{2})/.exec(texto);
    if (!m) return NaN;
    const local = Date.UTC(+m[1], +m[2] - 1, +m[3], +m[4], +m[5]);
    let ts = local - offsetMin(tz, local) * 60000;
    ts = local - offsetMin(tz, ts) * 60000;          // segunda pasada: cambio de horario
    return ts;
}
const num = s => Number(String(s).replace(/\s/g, '').replace(/,(?=\d{1,2}$)/, '.'));

function parsearCsvTV(texto, { zona = 'America/Argentina/Buenos_Aires' } = {}) {
    if (!ZONAS.includes(zona)) throw new Error(`Zona horaria inválida: ${zona}`);
    const lineas = String(texto || '').replace(/^﻿/, '').split(/\r?\n/).filter(l => l.trim());
    if (lineas.length < 2) throw new Error('El archivo está vacío.');
    const sep = (lineas[0].match(/;/g) || []).length > (lineas[0].match(/,/g) || []).length ? ';' : ',';
    const cab = parsearLineaCsv(lineas[0], sep).map(h => h.toLowerCase());
    const col = (re, def) => { const i = cab.findIndex(h => re.test(h)); return i >= 0 ? i : def; };
    const C = {
        n: col(/^(número|numero|trade)/, 0), tipo: col(/^(tipo|type)$/, 1), fecha: col(/(fecha|date)/, 2), senal: col(/(señal|senal|signal)/, 3),
        precio: col(/^(precio|price)/, 4), cant: col(/(cant\.|qty|quantity|contracts|contratos)/, 5),
    };
    if (!/(número|numero|trade)/.test(cab[C.n]) || !/(fecha|date)/.test(cab[C.fecha]) || !/(precio|price)/.test(cab[C.precio])) {
        throw new Error('No parece una "Lista de operaciones" de TradingView (faltan las columnas de número, fecha o precio).');
    }
    const ops = new Map(), avisos = [];
    for (const l of lineas.slice(1)) {
        const f = parsearLineaCsv(l, sep);
        const n = f[C.n], tipo = (f[C.tipo] || '').toLowerCase();
        if (!n) continue;
        const esEntrada = /(entrada|entry)/.test(tipo), esSalida = /(salida|exit)/.test(tipo);
        if (!esEntrada && !esSalida) continue;
        const o = ops.get(n) || {};
        const dato = { ts: aTimestamp(f[C.fecha], zona), senal: f[C.senal] || '', precio: num(f[C.precio]), cant: num(f[C.cant]) || 1,
            lado: /(largo|long)/.test(tipo) ? 'long' : /(corto|short)/.test(tipo) ? 'short' : null };
        if (esEntrada) o.entrada = dato; else o.salida = dato;
        ops.set(n, o);
    }
    let abiertas = 0, invalidas = 0;
    const legs = [];
    for (const [n, o] of ops) {
        if (!o.entrada || !o.salida || /^(open|abierta)$/i.test(o.salida.senal)) { abiertas++; continue; }
        const e = o.entrada, s = o.salida;
        if (!Number.isFinite(e.ts) || !Number.isFinite(s.ts) || !Number.isFinite(e.precio) || !Number.isFinite(s.precio) || !e.lado) { invalidas++; continue; }
        legs.push({ n, add: /add/i.test(e.senal), lado: e.lado, qty: e.cant, entrada: e.precio, salida: s.precio, entradaTs: e.ts, salidaTs: s.ts, senal: e.senal, senalSalida: s.senal });
    }
    if (abiertas) avisos.push(`${abiertas} operación(es) abiertas o incompletas se ignoraron.`);
    if (invalidas) avisos.push(`${invalidas} operación(es) con datos inválidos se ignoraron.`);
    if (!legs.length) throw new Error('No se encontraron operaciones cerradas en el archivo.');
    legs.sort((a, b) => a.entradaTs - b.entradaTs || (a.add - b.add));

    // Agrupar agregados con su entrada base abierta en la misma dirección.
    const posiciones = [];
    let sueltos = 0;
    for (const l of legs) {
        if (l.add) {
            const p = [...posiciones].reverse().find(x => x.lado === l.lado && x.entradaTs <= l.entradaTs && x.salidaMax >= l.entradaTs);
            if (p) { p.legs.push(l); p.salidaMax = Math.max(p.salidaMax, l.salidaTs); continue; }
            sueltos++;
        }
        posiciones.push({ lado: l.lado, entradaTs: l.entradaTs, salidaMax: l.salidaTs, legs: [l] });
    }
    if (sueltos) avisos.push(`${sueltos} agregado(s) sin entrada base abierta se tomaron como posiciones propias.`);

    const trades = posiciones.map(p => {
        const base = p.legs[0], sg = base.lado === 'long' ? 1 : -1;
        const pts = sg * (base.salida - base.entrada);
        return {
            type: base.lado === 'long' ? 'Long' : 'Short',
            entryTs: base.entradaTs, exitTs: p.salidaMax, entryPrice: base.entrada, exitPrice: base.salida,
            reason: Math.abs(pts) < 1e-9 ? 'BE' : pts > 0 ? 'Ganadora' : 'Perdedora',
            agregado: p.legs.length > 1, baseQty: base.qty,
            legs: p.legs.map((l, i) => ({ id: i ? `${base.n}_ADD${i > 1 ? i : ''}` : String(base.n), lado: l.lado, qty: l.qty, entrada: l.entrada, salida: l.salida, entradaTs: l.entradaTs, salidaTs: l.salidaTs })),
        };
    }).sort((a, b) => a.exitTs - b.exitTs);
    const senales = [...new Set(legs.map(l => l.senal))];
    return {
        trades,
        resumen: {
            operaciones: legs.length, posiciones: trades.length, agregados: legs.filter(l => l.add).length,
            desde: trades.reduce((m, t) => Math.min(m, t.entryTs), Infinity), hasta: trades.reduce((m, t) => Math.max(m, t.exitTs), -Infinity),
            longs: trades.filter(t => t.type === 'Long').length, shorts: trades.filter(t => t.type === 'Short').length,
            senales: senales.slice(0, 12), zona, avisos,
        },
    };
}

module.exports = { ZONAS, parsearCsvTV, aTimestamp };

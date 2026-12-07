'use strict';
const TW = require('../public/tw-pivots');
const { normalizeTW, levels, passesTWTrend, buildTrendLookup } = require('./tw-backtest');

// Native closed candles keep long HTF configurations affordable (including daily pivots).
// Restart both streams after any hole, as the backtest does for missing 1m data.
function closed(rows, ms, now) {
    const map = new Map();
    for (const raw of rows || []) {
        const r = raw.slice(0, 5).map(Number);
        if (r[0] + ms > now) continue;
        if (!r.every(Number.isFinite) || r[0] % ms || r[3] <= 0 ||
            r[2] < Math.max(r[1], r[4]) || r[3] > Math.min(r[1], r[4])) continue;
        if (map.has(r[0]) && JSON.stringify(map.get(r[0])) !== JSON.stringify(r)) throw new Error('TW: velas duplicadas contradictorias');
        map.set(r[0], r);
    }
    return [...map.values()].sort((a, b) => a[0] - b[0]);
}
function evaluateTW(velas, input, now = Date.now()) {
    const p = { ...input, ...normalizeTW(input) }, c = p.twConfig;
    let entry = null, timestamp = null, baseInd = {};
    const none = reason => ({ signal: null, reason, entry, timestamp, indicadores: baseInd });
    if (p.twRiskMode === 'structural' && p.twMinStopPerc > p.twMaxStopPerc) return none('TW: stop mínimo mayor al máximo');
    const minute = Math.floor(now / 60000) * 60000;
    const streams = [...new Set(['1m', c.pivotTimeframe, c.patternTimeframe, ...(p.twUseTrendFilter ? [p.twTrendTf] : [])])];
    const data = {};
    let start = 0;
    for (const tf of streams) {
        const ms = TW.TF[tf], rows = closed(velas['bars' + tf], ms, now);
        if (!rows.length || rows.at(-1)[0] + ms !== Math.floor(now / ms) * ms) return none('TW: datos atrasados o insuficientes');
        for (let i = 1; i < rows.length; i++) if (rows[i][0] !== rows[i - 1][0] + ms) start = Math.max(start, rows[i][0]);
        data[tf] = rows;
    }
    entry = data['1m'].at(-1)[4]; timestamp = data['1m'].at(-1)[0];
    const h = data[c.pivotTimeframe].filter(r => r[0] >= start);
    const patterns = data[c.patternTimeframe].filter(r => r[0] >= start);
    if (h.length < c.pivotLeft + c.pivotRight + 2 || patterns.length < 2) return none('TW: calentamiento insuficiente');
    let trendState = null;
    if (p.twUseTrendFilter) {
        const trendRows = data[p.twTrendTf].filter(r => r[0] >= start);
        if (trendRows.length < p.twTrendLen) return none('TW: calentamiento de tendencia insuficiente');
        const trendCandles = trendRows.map(r => ({ timestamp: r[0], open: r[1], high: r[2], low: r[3], close: r[4] }));
        trendState = buildTrendLookup(trendCandles, TW.TF[p.twTrendTf], p.twTrendLen, 3).at(minute);
    }
    baseInd = {
        strategyType: 'tw_mtf',
        pivotTf: c.pivotTimeframe,
        patternTf: c.patternTimeframe,
        ...(p.twUseTrendFilter && trendState ? {
            twTrendTf: p.twTrendTf,
            twTrendLen: p.twTrendLen,
            twTrendMode: p.twTrendMode,
            twTrendEma: trendState.ema,
            twTrendSlope: trendState.slope,
            twTrendBullOk: passesTWTrend(true, entry, trendState, p),
            twTrendBearOk: passesTWTrend(false, entry, trendState, p),
        } : {}),
    };
    const result = TW.calculate(h, patterns, { ...c, confirmDoubleWithNeckline: true, showEarlyDouble: false }, now);
    const dirCandidates = result.signals.filter(s => !s.early && s.category && s.time === minute &&
        (p.twMode === 'both' || s.category === p.twMode) &&
        (s.side === 'bull' ? p.enableLongs !== false : p.enableShorts !== false));
    if (!dirCandidates.length) return none('TW: sin nueva señal confirmada');
    let candidates = dirCandidates;
    if (p.twUseTrendFilter) {
        candidates = dirCandidates.filter(s => passesTWTrend(s.side === 'bull', entry, trendState, p));
        if (!candidates.length) return none('TW: filtrada por tendencia HTF');
    }
    if (new Set(candidates.map(s => s.side)).size > 1) return none('TW: señales opuestas simultáneas');
    const event = candidates.find(s => s.category === 'double') || candidates[0];
    const prices = levels(event, data['1m'].at(-1)[4], p);
    if (!prices) return none('TW: riesgo fuera de límites');
    return { signal: event.side === 'bull' ? 'long' : 'short', ...prices, timestamp,
        signalTs: event.time, event, reason: event.text, indicadores: { ...baseInd, mode: event.category } };
}
module.exports = { evaluateTW, levels };

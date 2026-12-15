function evaluarFootprint(v, s, confirmada) {
    const pct = v.vol > 0 ? v.delta / v.vol * 100 : NaN;
    const buy = v.buyImb >= s.minBuy;
    const sell = v.sellImb >= s.minSell;
    const ok = !s.filtro || ({
        Cualquiera: buy || sell, 'Solo BUY': buy, 'Solo SELL': sell, Ambos: buy && sell
    })[s.modo];
    const dom = v.buyImb - v.sellImb;
    const long = pct >= s.delta;
    const short = pct <= -s.delta;
    const comprador = buy && dom > 0;
    const vendedor = sell && dom < 0;
    const bgLong = s.bg === 'Delta' ? long : s.bg === 'Imbalance' ? comprador : long && comprador;
    const bgShort = s.bg === 'Delta' ? short : s.bg === 'Imbalance' ? vendedor : short && vendedor;
    const fondo = s.pintar && ok && (bgLong || bgShort) ? (bgLong ? s.bgBuy : s.bgSell) : null;
    const porcentaje = (Number.isFinite(pct) ? Number(pct.toFixed(2)) : 'NaN') + '%';
    const vol = n => Intl.NumberFormat('en-US', { notation:'compact', maximumFractionDigits: 4 }).format(n);
    const lineas = s.tipo === 'Solo IMB' ? ['BUY IMB: '+v.buyImb, 'SELL IMB: '+v.sellImb]
        : s.tipo === 'IMB + Delta' ? ['Δ '+porcentaje, 'BUY '+v.buyImb+' | SELL '+v.sellImb]
        : s.tipo === 'Solo Delta' ? ['Δ '+porcentaje]
        : ['Buy: '+vol(v.buy), 'Sell: '+vol(v.sell), 'Delta: '+vol(v.delta),
           'Delta %: '+porcentaje, 'Buy IMB: '+v.buyImb, 'Sell IMB: '+v.sellImb];
    const arriba = s.pos === 'Siempre arriba' || (s.pos === 'Según delta' && v.delta < 0);
    const precio = arriba ? v.h + s.tick*s.offset : v.l - s.tick*s.offset;
    const color = dom > 0 || (!dom && v.delta >= 0) ? s.buy : s.sell;
    return { fondo, porcentaje, arriba, precio, color, lineas: s.labels && confirmada && ok ? lineas : [] };
}
if (typeof module !== 'undefined') module.exports = evaluarFootprint;

'use strict';
const $ = id => document.getElementById(id);
const key = 'footprint-chart-v1';
const groups = {
    '1. Footprint': {
        ticks: ['Ticks por fila',20,1,100000], va:['Value Area (%)',70,1,100,'any'],
        imb:['Imbalance (%)',300,100,undefined,50], delta:['Delta mínimo fuerte (%)',15,0],
    },
    '2. Filtro de imbalances': {
        filtro:['Filtrar por cantidad de IMB',true], minBuy:['Mínimo BUY IMB',3,0], minSell:['Mínimo SELL IMB',3,0],
        modo:['Mostrar vela cuando',['Cualquiera','Solo BUY','Solo SELL','Ambos']],
    },
    '3. Etiquetas': {
        labels:['Mostrar etiquetas',true], tipo:['Contenido',['Completa','Solo IMB','IMB + Delta','Solo Delta']],
        size:['Tamaño',['Pequeña','Tiny','Normal','Grande']], pos:['Posición',['Según delta','Siempre arriba','Siempre abajo']],
        offset:['Separación (ticks)',5,0], buy:['Color BUY','#4caf50'], sell:['Color SELL','#f23645'], texto:['Texto','#ffffff'],
    },
    '4. Fondo': {
        pintar:['Colorear fondo',true], bg:['Pintar según',['Delta','Imbalance','Delta + Imbalance']],
        bgBuy:['Comprador','#4caf50'], bgSell:['Vendedor','#f23645'], alpha:['Transparencia (%)',88,0,100],
    },
    '5. Datos de la terminal': {
        tick:['Tamaño del tick (USDT)',0.1,0.01,100,0.01], velas:['Velas',180,5,500],
    },
};
const defaults = { exchange:'binance', mercado:'PERP', tf:'1', live:true };
for (const [title, fields] of Object.entries(groups)) {
    const box = document.createElement('fieldset');
    box.innerHTML = '<legend>'+title+'</legend>';
    for (const [id,[name,value,min,max,step]] of Object.entries(fields)) {
        const label = document.createElement('label');
        label.textContent = name;
        const el = document.createElement(Array.isArray(value) ? 'select' : 'input');
        el.id = id;
        if (Array.isArray(value)) {
            value.forEach(v => el.add(new Option(v,v)));
            defaults[id] = value[0];
        } else {
            defaults[id] = value;
            el.type = typeof value === 'number' ? 'number' : typeof value === 'boolean' ? 'checkbox' : 'color';
            if (el.type === 'number') {
                el.min = min;
                if (max != null) el.max = max;
                el.step = step || 1;
                el.required = true;
            }
        }
        label.append(el);
        box.append(label);
    }
    $('fields').append(box);
}
const s = {...defaults};
try { Object.assign(s, JSON.parse(localStorage.getItem(key))); } catch {}
function save() { try { localStorage.setItem(key,JSON.stringify(s)); } catch {} }
function populate(values) {
    for (const el of $('fields').querySelectorAll('input,select')) {
        if (el.type === 'checkbox') el.checked = values[el.id];
        else el.value = values[el.id];
    }
}
const defaultTick = () => s.mercado === 'PERP' ? 0.1 : 0.01;
$('settings').onclick = () => { populate(s); $('config').showModal(); };
$('reset').onclick = () => populate({...defaults,tick:defaultTick()});
$('close').onclick = () => $('config').close();
$('options').onsubmit = e => {
    e.preventDefault();
    const before = query();
    for (const el of $('fields').querySelectorAll('input,select')) {
        s[el.id] = el.type === 'checkbox' ? el.checked : el.type === 'number' ? el.valueAsNumber : el.value;
    }
    save();
    $('config').close();
    if (before !== query()) {
        data = null;
        points.clear();
        series.setData([]);
        legend();
        $('empty').textContent = 'Actualizando indicador…';
        load();
    }
    else render();
};

const L = LightweightCharts;
const chart = L.createChart($('chart'), {
    autoSize:true, layout:{background:{color:'#10141e'},textColor:'#9caac1'},
    grid:{vertLines:{color:'#1c2331'},horzLines:{color:'#1c2331'}},
    crosshair:{mode:L.CrosshairMode.Normal},
    rightPriceScale:{borderColor:'#293142',scaleMargins:{top:0.23,bottom:0.23}},
    timeScale:{timeVisible:true,secondsVisible:false,barSpacing:110,rightOffset:1,borderColor:'#293142'},
    localization:{locale:'es-AR', timeFormatter:t=>date(t)},
});
const series = chart.addSeries(L.CandlestickSeries,{
    upColor:'#26a69a',downColor:'#ef5350',wickUpColor:'#26a69a',wickDownColor:'#ef5350',borderVisible:false,
});
const axis = chart.timeScale();
let data, cursor, request, timer, points = new Map();
const date = t => new Date(t*1000).toLocaleString('es-AR',{day:'2-digit',month:'2-digit',hour:'2-digit',minute:'2-digit',timeZone:'UTC'})+' UTC';
function legend() {
    const v = points.get(cursor) || data?.velas.at(-1);
    if (!v) { $('legend').textContent = 'Footprint Order Flow'; return; }
    const p = x => x.toFixed(2);
    const rows = [date(v.t/1000), v.confirmada ? 'Cerrada' : 'En curso',
        'O '+p(v.o)+'  H '+p(v.h)+'  L '+p(v.l)+'  C '+p(v.c),
        'Delta <b>'+v.signal.porcentaje+'</b>',
        '<span class="buy">Buy IMB '+v.buyImb+' · '+v.buy+' BTC</span>',
        '<span class="sell">Sell IMB '+v.sellImb+' · '+v.sell+' BTC</span>',
        'VA '+s.va+'% '+p(v.val)+' – '+p(v.vah+v.ancho), 'Fila '+v.ancho+' USDT'+(v.aproximada?' (agrupada)':'')];
    $('legend').innerHTML = rows.map(x=>'<span>'+x+'</span>').join('');
}
let redraw;
chart.subscribeCrosshairMove(e => {
    if (cursor === e.time) return;
    cursor = e.time;
    legend();
    redraw?.();
});

// Ambas capas usan las coordenadas del gráfico, incluso al arrastrar o cambiar la escala.
function layer(background) {
    const renderer = { draw(target) {
        target.useMediaCoordinateSpace(({context:c,mediaSize:{width,height}}) => {
            const step = axis.options().barSpacing;
            c.save();
            // Al alejar el gráfico, priorizar la etiqueta bajo el cursor y evitar superposiciones.
            const ocupadas = [];
            const visibles = [...points].reverse();
            if (!background && points.has(cursor)) visibles.unshift([cursor,points.get(cursor)]);
            for (const [time,v] of visibles) {
                const a = v.signal;
                if (background ? !a.fondo : !a.lineas.length) continue;
                const x = axis.timeToCoordinate(time);
                if (x == null || x < -step || x > width+step) continue;
                if (background) {
                    c.globalAlpha = 1-s.alpha/100;
                    c.fillStyle = a.fondo;
                    c.fillRect(Math.round(x-step/2),0,Math.round(x+step/2)-Math.round(x-step/2),height);
                    continue;
                }
                if (x < 0 || x > width) continue;
                const y = series.priceToCoordinate(a.precio);
                if (y == null) continue;
                const font = {Tiny:9,'Pequeña':11,Normal:14,Grande:17}[s.size];
                c.font = font+'px system-ui';
                c.textAlign = 'center';
                c.textBaseline = 'middle';
                const w = 14+Math.max(...a.lineas.map(t=>c.measureText(t).width));
                const h = (font+3)*a.lineas.length+8;
                const edge = y+(a.arriba?-8:8);
                const top = a.arriba ? edge-h : edge;
                const left = Math.max(0,Math.min(width-w,x-w/2));
                if (ocupadas.some(r => left < r.right && left+w > r.left && top < r.bottom && top+h > r.top)) continue;
                ocupadas.push({left,top,right:left+w,bottom:top+h});
                c.globalAlpha = 0.85;
                c.fillStyle = a.color;
                c.beginPath();
                c.roundRect(left,top,w,h,4);
                c.moveTo(x,y); c.lineTo(x-6,edge); c.lineTo(x+6,edge); c.closePath();
                c.fill();
                c.globalAlpha = 1;
                c.fillStyle = s.texto;
                a.lineas.forEach((t,i)=>c.fillText(t,left+w/2,top+4+(font+3)*(i+0.5)));
            }
            c.restore();
        });
    }};
    return {zOrder:()=>background?'bottom':'top',renderer:()=>renderer};
}
const layers = [layer(true),layer(false)];
series.attachPrimitive({attached:({requestUpdate}) => { redraw = requestUpdate; }, paneViews:()=>layers});
function render() {
    if (!data) return;
    points.clear();
    series.setData(data.velas.map(v=>{
        v.confirmada = v.t + s.tf*60000 <= data.ahora;
        v.signal = evaluarFootprint(v,s,v.confirmada);
        points.set(v.t/1000,v);
        return {time:v.t/1000,open:v.o,high:v.h,low:v.l,close:v.c};
    }));
    legend();
    $('empty').textContent = points.size ? '' : 'Sin operaciones registradas en este intervalo';
    $('warning').textContent = data.velas.some(v=>v.aproximada)
        ? 'Historial agrupado · consultá el ancho de fila al pasar el cursor' : '';
}
function query() {
    return new URLSearchParams({vista:'indicador',exchange:s.exchange,mercado:s.mercado,tf:s.tf,
        tick:s.tick,ticks:s.ticks,ratio:s.imb/100,va:s.va,velas:s.velas}).toString();
}
async function load() {
    clearTimeout(timer);
    request?.abort();
    const current = request = new AbortController();
    try {
        const r = await fetch('/api/footprint?'+query(),{signal:current.signal});
        if (r.status === 401) { location.href='/'; return; }
        const result = await r.json();
        if (!r.ok) throw Error(result.error || r.status);
        if (request !== current) return;
        data = result;
        render();
        $('status').textContent = (data.enIngesta?'Actualizado':'Sin captura activa')+' · '+new Date(data.ahora).toLocaleTimeString();
    } catch (err) {
        if (!current.signal.aborted) {
            $('status').textContent = 'Error al actualizar · '+err.message;
            if (!points.size) $('empty').textContent = 'Sin datos disponibles';
        }
    } finally {
        if (s.live && request === current) timer = setTimeout(load,3000);
    }
}
for (const id of ['exchange','mercado','tf']) {
    $(id).value = s[id];
    $(id).onchange = () => {
        s[id] = $(id).value;
        if (id !== 'tf') s.tick = defaultTick();
        save();
        data = null; points.clear(); series.setData([]); legend();
        $('empty').textContent = 'Cargando operaciones…';
        $('warning').textContent = '';
        load();
    };
}
function live() {
    $('live').classList.toggle('on',s.live);
    $('live').textContent = s.live ? '● En vivo' : '○ Pausado';
}
$('live').onclick = () => {
    s.live = !s.live; save(); live();
    if (s.live) load(); else clearTimeout(timer);
};
$('fit').onclick = () => { series.priceScale().applyOptions({autoScale:true}); axis.fitContent(); };
$('last').onclick = () => { axis.applyOptions({barSpacing:110,rightOffset:1}); axis.scrollToPosition(1,false); };
live();
load();

// Tests del motor de footprint: node scripts/test-footprint.js
const assert = require('assert');
const { crearAcumulador, calcularFootprint, zonasDeImbalance, distribucionFilas } = require('../lib/footprint');

let ok = 0;
const test = (nombre, fn) => { fn(); ok++; console.log(`✓ ${nombre}`); };

// Helper: vela de 1m a partir de filas { precio: [sell, buy] } (orden de la pantalla de TV).
function vela(t, filas, extra = {}) {
    const ps = Object.keys(filas).map(Number);
    const m = new Map(ps.map(p => [p, { sell: filas[p][0], buy: filas[p][1] }]));
    return { t, o: Math.min(...ps), h: Math.max(...ps), l: Math.min(...ps), c: Math.max(...ps), filas: m, ...extra };
}

test('ejemplo de TradingView: 800 > 200×3 es buy imbalance', () => {
    const { velas } = calcularFootprint([vela(0, { 26100: [100, 800], 26099: [200, 300] })], { tamFila: 1, ratio: 3 });
    const f = velas[0].filas.find(x => x.p === 26100);
    assert.strictEqual(f.buyImb, true);
    assert.strictEqual(velas[0].buyImb, 1);
    assert.strictEqual(velas[0].sellImb, 0);
});

test('justo en el umbral (600 vs 200×3) no cuenta: tiene que ser estrictamente mayor', () => {
    const { velas } = calcularFootprint([vela(0, { 26100: [100, 600], 26099: [200, 300] })], { tamFila: 1, ratio: 3 });
    assert.strictEqual(velas[0].buyImb, 0);
});

test('vela del ejemplo con 4 buy imbalances', () => {
    const { velas } = calcularFootprint([vela(0, {
        26120: [120, 700], 26119: [190, 800], 26118: [220, 300],
        26117: [150, 650], 26116: [180, 250], 26115: [100, 500],
    })], { tamFila: 1, ratio: 3 });
    // 26120: 700 > 190×3=570 ✓ · 26119: 800 > 660 ✓ · 26118: 300 > 450 ✗
    // 26117: 650 > 540 ✓ · 26116: 250 > 300 ✗ · 26115: es la fila más baja, no tiene diagonal
    assert.strictEqual(velas[0].buyImb, 3);
    // con la fila de abajo agregada (26114 con poca venta), 26115 también cuenta → 4
    const v2 = calcularFootprint([vela(0, {
        26120: [120, 700], 26119: [190, 800], 26118: [220, 300],
        26117: [150, 650], 26116: [180, 250], 26115: [100, 500], 26114: [100, 90],
    })], { tamFila: 1, ratio: 3 }).velas[0];
    assert.strictEqual(v2.buyImb, 4);
});

test('sell imbalance: sell[P] > ratio × buy[P+1]', () => {
    const { velas } = calcularFootprint([vela(0, { 100: [50, 20], 99: [400, 10] })], { tamFila: 1, ratio: 3 });
    assert.strictEqual(velas[0].filas.find(x => x.p === 99).sellImb, true); // 400 > 20×3
    assert.strictEqual(velas[0].sellImb, 1);
});

test('minOpuesto descarta el "500 / 0" y minFila descarta filas flacas', () => {
    const base = [vela(0, { 101: [0, 500], 100: [0, 5] })];
    assert.strictEqual(calcularFootprint(base, { tamFila: 1 }).velas[0].buyImb, 1);              // como TV
    assert.strictEqual(calcularFootprint(base, { tamFila: 1, minOpuesto: 1 }).velas[0].buyImb, 0); // filtrado
    const flaca = [vela(0, { 101: [1, 9], 100: [2, 5] })];
    assert.strictEqual(calcularFootprint(flaca, { tamFila: 1 }).velas[0].buyImb, 1);
    assert.strictEqual(calcularFootprint(flaca, { tamFila: 1, minFila: 20 }).velas[0].buyImb, 0);
});

test('reagrupa filas base de $5 en filas de $10 y minutos en velas de 5m', () => {
    const acc = crearAcumulador({ filaBase: 5 });
    const t0 = Date.UTC(2026, 0, 1, 10, 0);
    acc.agregarTrade({ price: 100001, qty: 1, isSell: false, ts: t0 + 1000 });      // fila base 100000
    acc.agregarTrade({ price: 100006, qty: 2, isSell: false, ts: t0 + 2000 });      // fila base 100005
    acc.agregarTrade({ price: 100012, qty: 0.5, isSell: true, ts: t0 + 61000 });    // minuto siguiente
    const cerr = acc.extraerCerrados(t0 + 3 * 60000);
    assert.strictEqual(cerr.length, 2);
    const { velas } = calcularFootprint(cerr, { tfMin: 5, tamFila: 10 });
    assert.strictEqual(velas.length, 1);
    const v = velas[0];
    assert.strictEqual(v.o, 100001); assert.strictEqual(v.c, 100012);
    assert.strictEqual(v.filas.find(f => f.p === 100000).buy, 3);
    assert.strictEqual(v.filas.find(f => f.p === 100010).sell, 0.5);
    assert.strictEqual(v.delta, 2.5);
});

test('apilados y zonas repetidas', () => {
    const v = (t) => vela(t, { 104: [1, 50], 103: [1, 50], 102: [1, 50], 101: [1, 2], 100: [1, 1] });
    const r = calcularFootprint([v(0), v(60000)], { tamFila: 1, ratio: 3, minApilado: 3 });
    assert.deepStrictEqual(r.velas[0].apiladosBuy, [{ desde: 102, hasta: 104, filas: 3 }]);
    const z = zonasDeImbalance(r.velas, { minVelas: 2 });
    assert.deepStrictEqual(z.map(x => x.p), [104, 103, 102]);
    assert.ok(distribucionFilas(r.velas).filaTotal.p50 > 0);
});

const evaluar = require('../public/footprint-indicator');
const opciones = {
    filtro:true, modo:'Cualquiera', minBuy:3, minSell:3, delta:15,
    pintar:true, bg:'Delta', bgBuy:'verde', bgSell:'rojo', labels:true,
    buy:'B', sell:'S', tick:0.1, offset:5, pos:'Según delta',
};
const dato = { buyImb:3, sellImb:4, delta:15, vol:100, l:100, h:110 };
test('vela en curso con fondo pero sin etiqueta y umbral inclusivo', () => {
    const a = evaluar(dato, opciones, false);
    assert.strictEqual(a.fondo, 'verde');
    assert.deepStrictEqual(a.lineas, []);
    const b = evaluar(dato, opciones, true);
    assert.strictEqual(b.color, 'S');
    assert.strictEqual(b.precio, 99.5);
    assert.strictEqual(b.lineas.length, 6);
});
test('modos de fondo, empate y posición según delta', () => {
    assert.strictEqual(evaluar(dato, {...opciones,bg:'Imbalance'},true).fondo,'rojo');
    assert.strictEqual(evaluar(dato, {...opciones,bg:'Delta + Imbalance'},true).fondo,null);
    const a = evaluar({...dato, delta:-15, buyImb:4}, opciones,true);
    assert.strictEqual(a.precio,110.5);
    assert.strictEqual(a.color,'S');
    assert.strictEqual(a.fondo,'rojo');
});
test('filtros de conteo y contenido de la etiqueta', () => {
    for (const modo of ['Solo SELL','Ambos','Solo BUY','Cualquiera']) {
        const a = evaluar({...dato,sellImb:0},{...opciones,modo,tipo:'Solo Delta'},true);
        assert.deepStrictEqual(a.lineas, ['Solo SELL','Ambos'].includes(modo) ? [] : ['Δ 15%']);
    }
    const a = evaluar(dato,{...opciones,minBuy:20,minSell:20,filtro:false,tipo:'Solo IMB'},true);
    assert.deepStrictEqual(a.lineas,['BUY IMB: 3','SELL IMB: 4']);
});
test('detalle por precio, área de valor y resolución histórica', () => {
    const cache = require('../lib/footprint').crearDetalle();
    const v = vela(60000,{100:[1,9]}, {h:104});
    const opts = {indicador:true,base:5,tamFila:2};
    cache.agregarTrade({price:104,qty:9,ts:60000,isSell:false});
    cache.aplicar([v]);
    assert.strictEqual(calcularFootprint([v],opts).velas[0].ancho,5);
    cache.agregarTrade({price:100,qty:1,ts:60000,isSell:true});
    cache.aplicar([v]);
    const a = calcularFootprint([v],opts).velas[0];
    assert.deepStrictEqual([a.ancho,a.val,a.vah,a.buyImb,a.vol],[2,104,104,1,10]);
    assert.strictEqual(calcularFootprint([v],{...opts,valueArea:100}).velas[0].val,100);
    assert.strictEqual(calcularFootprint([v,vela(120000,{105:[1,1]})],{...opts,tfMin:3}).velas[0].ancho,5);
});

console.log(`\n${ok} tests OK`);

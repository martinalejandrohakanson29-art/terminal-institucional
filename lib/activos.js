// Activos tradicionales (índices / acciones) que BingX lista como perpetuos USDT.
// Sección /acciones: solo gráfico en vivo + histórico reconstruido. No participan de
// señales, ballenas, OI ni auto-trading (todo eso sigue siendo exclusivo de BTC).
//
// Comportamiento de la API de BingX confirmado a mano (2026-12-02):
//   - /openApi/swap/v3/quote/klines con startTime+endTime devuelve las velas de ESA
//     ventana (no "las primeras 1000 desde startTime"): una ventana sin mercado viene vacía.
//   - Los primeros meses el contrato operaba solo en horario de mercado (cortes diarios y
//     fines de semana), después pasó a 24/7: los huecos en 1m son reales, no errores.
//   - El 15m/1h no siempre tiene historia completa hacia atrás; el 1m sí → guardamos 1m y
//     agregamos cualquier otra temporalidad en SQL.
//
// Para sumar un activo alcanza con agregarlo a ACTIVOS (el símbolo sale de
// /openApi/swap/v2/quote/contracts). El backfill arranca solo al reiniciar el server.
const ACTIVOS = [
    { id: 'NASDAQ100', nombre: 'NASDAQ 100', simbolo: 'NCSINASDAQ1002USD-USDT' },
];

const BASE = 'https://open-api.bingx.com';
const MIN = 60000;
const VENTANA_MIN = 1000;          // velas por request (máximo de BingX)
const PARALELO = 4;                // requests simultáneos en el backfill (BingX limita por IP)
const INTERVALOS = { '1m': 60000, '5m': 300000, '15m': 900000, '1h': 3600000, '4h': 14400000, '1d': 86400000 };

function getActivo(id) {
    return ACTIVOS.find(a => a.id === String(id || '').toUpperCase()) || null;
}

async function fetchJson(url, intento = 0) {
    try {
        const r = await fetch(url);
        const j = await r.json();
        if (!j || j.code !== 0) throw new Error(j && j.msg ? j.msg : `HTTP ${r.status}`);
        return j.data;
    } catch (e) {
        if (intento < 3) {
            await new Promise(res => setTimeout(res, 800 * (intento + 1)));
            return fetchJson(url, intento + 1);
        }
        throw e;
    }
}

async function fechaLanzamiento(simbolo) {
    const data = await fetchJson(`${BASE}/openApi/swap/v2/quote/contracts`);
    const c = Array.isArray(data) ? data.find(x => x.symbol === simbolo) : null;
    if (!c) throw new Error(`BingX no lista el contrato ${simbolo}`);
    return Number(c.launchTime) || null;
}

// Velas 1m CERRADAS de la ventana [desde, desde + 1000 min).
async function fetchVentana1m(simbolo, desde) {
    const params = new URLSearchParams({
        symbol: simbolo, interval: '1m', limit: String(VENTANA_MIN),
        startTime: String(desde), endTime: String(desde + VENTANA_MIN * MIN - 1),
    });
    const data = await fetchJson(`${BASE}/openApi/swap/v3/quote/klines?${params}`);
    const ahora = Date.now();
    return (Array.isArray(data) ? data : [])
        .map(k => ({ t: Number(k.time), o: +k.open, h: +k.high, l: +k.low, c: +k.close, v: +k.volume }))
        .filter(k => k.t >= desde && k.t + MIN <= ahora);
}

function crearServicioActivos(pool) {
    const sincronizando = new Map();
    let tablaLista = null;

    function asegurarTabla() {
        if (!tablaLista) {
            tablaLista = pool.query(`
                CREATE TABLE IF NOT EXISTS klines_activos_1m (
                    activo    VARCHAR(20) NOT NULL,
                    open_time BIGINT      NOT NULL,
                    open      NUMERIC     NOT NULL,
                    high      NUMERIC     NOT NULL,
                    low       NUMERIC     NOT NULL,
                    close     NUMERIC     NOT NULL,
                    volume    NUMERIC     NOT NULL,
                    PRIMARY KEY (activo, open_time)
                )`).catch(e => { tablaLista = null; throw e; });
        }
        return tablaLista;
    }

    async function upsert(activoId, velas) {
        let n = 0;
        for (let i = 0; i < velas.length; i += 1000) {
            const slice = velas.slice(i, i + 1000);
            const ph = [], params = [];
            slice.forEach((k, idx) => {
                const o = idx * 7;
                ph.push(`($${o+1},$${o+2},$${o+3},$${o+4},$${o+5},$${o+6},$${o+7})`);
                params.push(activoId, k.t, k.o, k.h, k.l, k.c, k.v);
            });
            const r = await pool.query(
                `INSERT INTO klines_activos_1m (activo, open_time, open, high, low, close, volume)
                 VALUES ${ph.join(',')} ON CONFLICT (activo, open_time) DO NOTHING`, params);
            n += r.rowCount;
        }
        return n;
    }

    // Backfill desde el lanzamiento del contrato si la tabla está vacía; si no, solo lo nuevo.
    async function sincronizar(activo) {
        if (sincronizando.get(activo.id)) return;
        sincronizando.set(activo.id, true);
        try {
            await asegurarTabla();
            const r = await pool.query('SELECT MAX(open_time) AS ult FROM klines_activos_1m WHERE activo = $1', [activo.id]);
            const ult = r.rows[0].ult ? Number(r.rows[0].ult) : null;
            let desde;
            if (ult) {
                desde = ult + MIN;
            } else {
                const lanz = await fechaLanzamiento(activo.simbolo);
                desde = Math.floor((lanz || Date.now() - 365 * 86400000) / MIN) * MIN;
                console.log(`[Activos] ${activo.id}: backfill 1m desde ${new Date(desde).toISOString().slice(0, 10)} (lanzamiento del contrato)…`);
            }
            const ahora = Date.now();
            if (ahora - desde < 2 * MIN) return;

            const ventanas = [];
            for (let t = desde; t < ahora; t += VENTANA_MIN * MIN) ventanas.push(t);
            let total = 0;
            for (let i = 0; i < ventanas.length; i += PARALELO) {
                const lote = await Promise.all(ventanas.slice(i, i + PARALELO).map(t => fetchVentana1m(activo.simbolo, t)));
                const velas = lote.flat();
                if (velas.length) total += await upsert(activo.id, velas);
                if (ventanas.length > PARALELO) await new Promise(res => setTimeout(res, 250));
            }
            if (!ult || total > 50) console.log(`[Activos] ${activo.id}: +${total} velas 1m.`);
        } catch (e) {
            console.error(`[Activos] Error al sincronizar ${activo.id}:`, e.message);
        } finally {
            sincronizando.set(activo.id, false);
        }
    }

    function iniciar() {
        for (const a of ACTIVOS) {
            setTimeout(() => sincronizar(a), 10000);
            setInterval(() => sincronizar(a), 60000);
        }
    }

    // Mismo formato array que /api/klines de BTC: [t, o, h, l, c, v, closeTime, 0, 0, null].
    // No hay taker_buy_base (BingX no lo da en klines) → delta "sin dato".
    // `hasta` (ms, opcional): solo velas que abren ANTES de ese instante — para cargar
    // histórico más viejo a medida que el gráfico se desplaza hacia la izquierda.
    async function klines(activo, interval, limit, hasta) {
        await asegurarTabla();
        const bucket = INTERVALOS[interval] || MIN;
        const tope = Number.isFinite(hasta) && hasta > 0 ? Math.floor(hasta / bucket) * bucket : Date.now() + bucket;
        const desde = tope - limit * bucket * 1.6 - 3 * 86400000; // margen por huecos de mercado cerrado
        const q = bucket === MIN
            ? `SELECT open_time AS t, open AS o, high AS h, low AS l, close AS c, volume AS v
               FROM klines_activos_1m WHERE activo = $1 AND open_time >= $2::bigint AND open_time < $4::bigint
               ORDER BY open_time DESC LIMIT $3`
            : `SELECT b * $4::bigint AS t,
                      (array_agg(open  ORDER BY open_time ASC ))[1] AS o,
                      MAX(high) AS h, MIN(low) AS l,
                      (array_agg(close ORDER BY open_time DESC))[1] AS c,
                      SUM(volume) AS v
               FROM (SELECT open_time, open_time / $4::bigint AS b, open, high, low, close, volume
                     FROM klines_activos_1m WHERE activo = $1 AND open_time >= $2::bigint AND open_time < $5::bigint) x
               GROUP BY b ORDER BY b DESC LIMIT $3`;
        const params = bucket === MIN ? [activo.id, desde, limit, tope] : [activo.id, desde, limit, bucket, tope];
        const r = await pool.query(q, params);
        return r.rows.reverse().map(f => {
            const t = Number(f.t);
            return [t, Number(f.o), Number(f.h), Number(f.l), Number(f.c), Number(f.v), t + bucket - 1, 0, 0, null];
        });
    }

    // Velas 1m crudas [t, o, h, l, c, v] desde `desde` (para el backtest de /acciones).
    async function filas1m(activo, desde) {
        await asegurarTabla();
        const r = await pool.query(
            `SELECT open_time, open, high, low, close, volume FROM klines_activos_1m
             WHERE activo = $1 AND open_time >= $2::bigint ORDER BY open_time ASC`, [activo.id, desde]);
        return r.rows.map(f => [Number(f.open_time), Number(f.open), Number(f.high), Number(f.low), Number(f.close), Number(f.volume)]);
    }

    async function estado() {
        await asegurarTabla();
        const r = await pool.query(
            `SELECT activo, COUNT(*)::int AS filas, MIN(open_time) AS primera, MAX(open_time) AS ultima
             FROM klines_activos_1m GROUP BY activo`);
        const porId = new Map(r.rows.map(f => [f.activo, f]));
        return ACTIVOS.map(a => {
            const f = porId.get(a.id);
            return {
                ...a,
                filas: f ? f.filas : 0,
                primera: f ? Number(f.primera) : null,
                ultima: f ? Number(f.ultima) : null,
                sincronizando: !!sincronizando.get(a.id),
            };
        });
    }

    return { iniciar, sincronizar, klines, filas1m, estado };
}

module.exports = { ACTIVOS, INTERVALOS, getActivo, crearServicioActivos, fetchVentana1m, fechaLanzamiento };

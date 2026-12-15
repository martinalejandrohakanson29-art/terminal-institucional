require('dotenv').config();
const express = require('express');
const path = require('path');
const { Pool } = require('pg');
const WebSocket = require('ws');
const crypto = require('crypto');
const bcrypt = require('bcryptjs');
const jwt = require('jsonwebtoken');
const cookieParser = require('cookie-parser');
const { getExchange } = require('./lib/exchanges');
const { getActivo, crearServicioActivos } = require('./lib/activos');

// ── Selector de exchange activo (lecturas + ejecución) ──────────────────
// Controla qué exchange alimenta el auto-trading real (ejecución de órdenes, nunca mezclado
// con otro exchange, ver guard en ejecutarAutoTrading) y es el default cuando una vista no
// elige explícitamente un exchange.
const EXCHANGE_ACTIVO = (process.env.EXCHANGE_ACTIVO || 'binance').toLowerCase();
const exch = getExchange(EXCHANGE_ACTIVO);
console.log(`🔀 Exchange activo (lecturas/ejecución): ${exch.name}`);

// Resuelve qué exchange mostrar/backtestear en endpoints de solo-lectura (ballenas, OI en
// vivo, histograma, klines, backtest, señal en vivo) a partir de ?exchange=... (query) o
// exchange (body, para POST /api/backtest). Es un selector de VISTA, independiente del
// exchange activo para ejecución — nunca toca auto-trading. Si el valor no es válido o no
// viene, cae al exchange activo (comportamiento previo, sin romper nada).
function exchangeConsultado(req) {
    const nombre = String((req.body && req.body.exchange) || req.query.exchange || '').toLowerCase();
    if (!nombre) return exch;
    try { return getExchange(nombre); } catch (_) { return exch; }
}

// ── Exchanges de INGESTA (recolección) ──────────────────────────────────
// Lista separada del exchange activo: permite recolectar klines/OI/ballenas/delta de
// varios exchanges EN PARALELO para ir armando histórico de todos, aunque solo uno
// esté "activo" para señales y ejecución. Por defecto, solo el activo (no cambia el
// comportamiento ni el costo de nadie que no lo configure explícitamente).
// Ej.: EXCHANGES_INGESTA=binance,bingx
// El exchange ACTIVO siempre se ingesta aunque el env lo omita: sin sus klines/ballenas/OI
// en BD las señales no tendrían datos (nunca entrarían) y /api/klines quedaría vacío, todo
// en silencio. Se avisa para que quien configuró el env sepa que se corrigió solo.
const ingestaEnv = (process.env.EXCHANGES_INGESTA || EXCHANGE_ACTIVO)
    .split(',').map(s => s.trim().toLowerCase()).filter(Boolean);
if (process.env.EXCHANGES_INGESTA && !ingestaEnv.includes(EXCHANGE_ACTIVO)) {
    console.warn(`⚠️ EXCHANGES_INGESTA (${process.env.EXCHANGES_INGESTA}) no incluía el exchange activo "${EXCHANGE_ACTIVO}" — se agrega automáticamente.`);
}
const EXCHANGES_INGESTA = [...new Set([EXCHANGE_ACTIVO, ...ingestaEnv])];
const exchangesIngesta = EXCHANGES_INGESTA.map(getExchange);
console.log(`📥 Exchanges en ingesta: ${exchangesIngesta.map(e => e.name).join(', ')}`);

const app = express();
// La importación de CSV de TradingView manda el archivo entero: límite más alto solo ahí.
const jsonNormal = express.json(), jsonGrande = express.json({ limit: '10mb' });
app.use((req, res, next) => (req.method === 'POST' && req.path === '/api/acciones/fondeo/importados' ? jsonGrande : jsonNormal)(req, res, next));
app.use(cookieParser());

const JWT_SECRET = process.env.JWT_SECRET || 'cambiar_este_secreto_en_produccion';
if (JWT_SECRET === 'cambiar_este_secreto_en_produccion') {
    if (process.env.NODE_ENV === 'production') {
        console.error('FATAL: JWT_SECRET no configurado. Abortando para no exponer tokens predecibles en producción.');
        process.exit(1);
    }
    console.warn('⚠️ [Seguridad] JWT_SECRET con valor por defecto — solo aceptable en desarrollo local.');
}

// ── Cifrado de secretos (claves API Binance de cada usuario) ──────────
// Las claves secretas de Binance NO se guardan en texto plano: se cifran con
// AES-256-GCM usando ENCRYPTION_KEY del entorno y se descifran solo en memoria
// al momento de firmar una request. Sin ENCRYPTION_KEY, no se permite guardarlas.
const ENCRYPTION_KEY = process.env.ENCRYPTION_KEY
    ? crypto.createHash('sha256').update(process.env.ENCRYPTION_KEY).digest() // 32 bytes
    : null;

function cifrarSecreto(textoPlano) {
    if (!ENCRYPTION_KEY) throw new Error('ENCRYPTION_KEY no configurada en el entorno — no se pueden guardar claves');
    const iv     = crypto.randomBytes(12);
    const cipher = crypto.createCipheriv('aes-256-gcm', ENCRYPTION_KEY, iv);
    const ct     = Buffer.concat([cipher.update(textoPlano, 'utf8'), cipher.final()]);
    const tag    = cipher.getAuthTag();
    // formato: iv:tag:ciphertext (todo base64)
    return `${iv.toString('base64')}:${tag.toString('base64')}:${ct.toString('base64')}`;
}

function descifrarSecreto(blob) {
    if (!ENCRYPTION_KEY) throw new Error('ENCRYPTION_KEY no configurada en el entorno');
    const [ivB64, tagB64, ctB64] = String(blob).split(':');
    const iv       = Buffer.from(ivB64,  'base64');
    const tag      = Buffer.from(tagB64, 'base64');
    const ct       = Buffer.from(ctB64,  'base64');
    const decipher = crypto.createDecipheriv('aes-256-gcm', ENCRYPTION_KEY, iv);
    decipher.setAuthTag(tag);
    return Buffer.concat([decipher.update(ct), decipher.final()]).toString('utf8');
}

// Enmascara una api_key para mostrarla sin revelarla entera (ej. "XSLE…R5Hkm").
function enmascararClave(clave) {
    if (!clave) return '';
    if (clave.length <= 10) return '••••';
    return `${clave.slice(0, 4)}…${clave.slice(-4)}`;
}

// ── Helpers de cuenta por-broker (multi-cuenta, multi-exchange) ────────
// Cada cuenta trae su propio { apiKey, secret, base, exchange }; se despacha al adapter
// correspondiente (lib/exchanges/{binance,bingx}.js) en vez de asumir un solo broker.
async function balanceDeCuenta(ctx) {
    return getExchange(ctx.exchange || 'binance').trade.getBalance(ctx);
}

const pool = new Pool({
    connectionString: process.env.DATABASE_URL,
    ssl: process.env.DATABASE_URL?.includes('sslmode=disable') ? false : { rejectUnauthorized: false }
});

let limiteGuardadoBD = 1.0;

async function inicializarBaseDeDatos() {
    const queryTablaBallenas = `
        CREATE TABLE IF NOT EXISTS ballenas (
            id SERIAL PRIMARY KEY,
            fecha TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            precio NUMERIC NOT NULL,
            cantidad NUMERIC NOT NULL,
            es_venta BOOLEAN NOT NULL
        );
    `;
    const queryTablaConfig = `
        CREATE TABLE IF NOT EXISTS configuracion (
            clave VARCHAR(50) PRIMARY KEY,
            valor NUMERIC NOT NULL
        );
    `;
    const queryTablaOI = `
        CREATE TABLE IF NOT EXISTS open_interest (
            tiempo BIGINT PRIMARY KEY,
            valor NUMERIC NOT NULL
        );
    `;
    // Ratios de posicionamiento (Binance futures/data): top_pos = top traders por tamaño de
    // posición (smart money), global_acc = cuentas long/short global (retail). Ambos a 5m,
    // últimos ~30 días disponibles. Una fila por timestamp con las dos métricas.
    const queryTablaLSR = `
        CREATE TABLE IF NOT EXISTS long_short_ratio (
            tiempo BIGINT PRIMARY KEY,
            top_pos NUMERIC,
            global_acc NUMERIC
        );
    `;
    // Cache de velas 1m de BTCUSDT para los backtests de /estrategias. Guardamos solo el
    // timeframe de 1m; 5m y 15m se derivan agregando en SQL (ver fetchKlinesDesdeBD).
    const queryTablaKlines = `
        CREATE TABLE IF NOT EXISTS klines_1m (
            open_time      BIGINT PRIMARY KEY,
            open           NUMERIC NOT NULL,
            high           NUMERIC NOT NULL,
            low            NUMERIC NOT NULL,
            close          NUMERIC NOT NULL,
            volume         NUMERIC NOT NULL,
            close_time     BIGINT  NOT NULL,
            taker_buy_base NUMERIC NOT NULL
        );
    `;
    const queryTablaUsuarios = `
        CREATE TABLE IF NOT EXISTS usuarios (
            id SERIAL PRIMARY KEY,
            username VARCHAR(50) UNIQUE NOT NULL,
            email VARCHAR(100) UNIQUE NOT NULL,
            password_hash VARCHAR(255) NOT NULL,
            rol VARCHAR(20) DEFAULT 'user' CHECK (rol IN ('user', 'admin')),
            activo BOOLEAN DEFAULT true,
            creado_en TIMESTAMP DEFAULT NOW()
        );
    `;
    const queryTablaConfigUsuario = `
        CREATE TABLE IF NOT EXISTS configs_usuario (
            id SERIAL PRIMARY KEY,
            usuario_id INTEGER REFERENCES usuarios(id) ON DELETE CASCADE,
            clave VARCHAR(100) NOT NULL,
            valor JSONB,
            actualizado_en TIMESTAMP DEFAULT NOW(),
            UNIQUE(usuario_id, clave)
        );
    `;
    const queryTablaEstrategias = `
        CREATE TABLE IF NOT EXISTS estrategias_guardadas (
            id SERIAL PRIMARY KEY,
            usuario_id INTEGER REFERENCES usuarios(id) ON DELETE CASCADE,
            nombre VARCHAR(100) NOT NULL,
            params JSONB NOT NULL,
            actualizado_en TIMESTAMP DEFAULT NOW(),
            UNIQUE(usuario_id, nombre)
        );
    `;
    const queryTablaAutoTrading = `
        CREATE TABLE IF NOT EXISTS auto_trading_config (
            id INTEGER PRIMARY KEY DEFAULT 1,
            habilitado BOOLEAN DEFAULT false,
            estrategia_nombre VARCHAR(100),
            position_usdt NUMERIC DEFAULT 100,
            ultima_senal VARCHAR(10),
            ultima_senal_ts BIGINT,
            posicion_lado VARCHAR(10),
            posicion_qty NUMERIC,
            posicion_entry NUMERIC,
            posicion_tp NUMERIC,
            posicion_sl NUMERIC,
            CONSTRAINT solo_una_fila CHECK (id = 1)
        );
        INSERT INTO auto_trading_config (id) VALUES (1) ON CONFLICT DO NOTHING;
    `;
    const queryTablaWspp = `
        CREATE TABLE IF NOT EXISTS wspp_notificaciones (
            id           SERIAL PRIMARY KEY,
            usuario_id   INTEGER REFERENCES usuarios(id) ON DELETE CASCADE,
            estrategia   VARCHAR(100) NOT NULL,
            tipo_senal   VARCHAR(20)  NOT NULL DEFAULT 'compra',
            webhook_url  TEXT,
            activo       BOOLEAN      NOT NULL DEFAULT false,
            actualizado_en TIMESTAMP  DEFAULT NOW(),
            UNIQUE(usuario_id)
        );
    `;

    try {
        await pool.query(queryTablaBallenas);
        await pool.query(queryTablaConfig);
        await pool.query(queryTablaOI);
        await pool.query(queryTablaLSR);
        await pool.query(queryTablaKlines);
        await pool.query(queryTablaUsuarios);
        await pool.query(queryTablaConfigUsuario);
        await pool.query(queryTablaEstrategias);
        await pool.query(queryTablaAutoTrading);
        await pool.query(queryTablaWspp);

        await pool.query(`
            DO $$ BEGIN
                IF EXISTS (
                    SELECT 1 FROM information_schema.columns
                    WHERE table_name = 'open_interest'
                      AND column_name = 'tiempo'
                      AND data_type = 'integer'
                ) THEN
                    ALTER TABLE open_interest ALTER COLUMN tiempo TYPE BIGINT;
                END IF;
            END $$;
        `);

        await pool.query(`CREATE INDEX IF NOT EXISTS idx_ballenas_fecha ON ballenas(fecha DESC)`);
        // Migración: columna mercado para distinguir flujo SPOT (stream.binance.com) del
        // flujo PERP (fstream.binance.com). Permite filtrar por mercado en análisis futuros.
        await pool.query(`ALTER TABLE ballenas ADD COLUMN IF NOT EXISTS mercado VARCHAR(5) DEFAULT 'SPOT'`);

        // Migración: columnas de posición activa en auto_trading_config
        await pool.query(`
            ALTER TABLE auto_trading_config
                ADD COLUMN IF NOT EXISTS posicion_lado   VARCHAR(10),
                ADD COLUMN IF NOT EXISTS posicion_qty    NUMERIC,
                ADD COLUMN IF NOT EXISTS posicion_entry  NUMERIC,
                ADD COLUMN IF NOT EXISTS posicion_tp     NUMERIC,
                ADD COLUMN IF NOT EXISTS posicion_sl     NUMERIC,
                ADD COLUMN IF NOT EXISTS ultima_cierre_ts BIGINT,
                ADD COLUMN IF NOT EXISTS usuario_id      INTEGER REFERENCES usuarios(id)
        `);
        // La tabla de entradas debe existir ANTES de los ALTER que la modifican (en una BD
        // nueva, alterar una tabla inexistente abortaría toda la inicialización).
        await pool.query(`
            CREATE TABLE IF NOT EXISTS auto_trading_entradas (
                id           SERIAL PRIMARY KEY,
                ts           BIGINT  NOT NULL,
                lado         VARCHAR(10) NOT NULL,
                precio_entrada NUMERIC NOT NULL,
                precio_tp    NUMERIC,
                precio_sl    NUMERIC,
                estado       VARCHAR(10) DEFAULT 'abierta',
                precio_cierre NUMERIC,
                razon_cierre VARCHAR(10),
                ts_cierre    BIGINT
            )
        `);
        // Migración: usuario_id en auto_trading_entradas
        await pool.query(`ALTER TABLE auto_trading_entradas ADD COLUMN IF NOT EXISTS usuario_id INTEGER REFERENCES usuarios(id)`);
        // Migración: qty y stop_type por entrada (para gestionar sub-posiciones / pyramiding en vivo)
        await pool.query(`
            ALTER TABLE auto_trading_entradas
                ADD COLUMN IF NOT EXISTS qty       NUMERIC,
                ADD COLUMN IF NOT EXISTS stop_type VARCHAR(20)
        `);
        // Migración: IDs de las órdenes de protección (TP/SL) colocadas en el exchange,
        // para poder cancelarlas al cerrar la sub-posición y evitar órdenes huérfanas.
        await pool.query(`
            ALTER TABLE auto_trading_entradas
                ADD COLUMN IF NOT EXISTS tp_order_id VARCHAR(32),
                ADD COLUMN IF NOT EXISTS sl_order_id VARCHAR(32)
        `);
        // Migración: breakeven en vivo. trigger/offset se congelan al abrir la entrada (desde
        // los params de la estrategia) y be_aplicado persiste si el stop ya fue movido, para
        // que un reinicio del server no "des-aplique" un breakeven ya disparado.
        await pool.query(`
            ALTER TABLE auto_trading_entradas
                ADD COLUMN IF NOT EXISTS be_trigger  NUMERIC,
                ADD COLUMN IF NOT EXISTS be_offset   NUMERIC,
                ADD COLUMN IF NOT EXISTS be_aplicado BOOLEAN DEFAULT false
        `);
        // Migración: referencia de capital inicial para sizing "% capital inicial" en vivo
        await pool.query(`ALTER TABLE auto_trading_config ADD COLUMN IF NOT EXISTS capital_inicial_ref NUMERIC`);

        // Auto-trading multi-cuenta: una cuenta Binance por usuario (1:1). Reemplaza la
        // config global única (auto_trading_config id=1). El secret va cifrado (AES-256-GCM).
        await pool.query(`
            CREATE TABLE IF NOT EXISTS cuentas_trading (
                usuario_id          INTEGER PRIMARY KEY REFERENCES usuarios(id) ON DELETE CASCADE,
                api_key             TEXT,
                api_secret_cifrado  TEXT,
                base_url            TEXT DEFAULT 'https://testnet.binancefuture.com',
                margin_type         VARCHAR(10) DEFAULT 'ISOLATED',
                estrategia_nombre   VARCHAR(100),
                position_usdt       NUMERIC DEFAULT 100,
                habilitado          BOOLEAN DEFAULT false,
                posicion_lado       VARCHAR(10),
                posicion_qty        NUMERIC,
                posicion_entry      NUMERIC,
                posicion_tp         NUMERIC,
                posicion_sl         NUMERIC,
                ultima_senal        VARCHAR(10),
                ultima_senal_ts     BIGINT,
                ultima_cierre_ts    BIGINT,
                capital_inicial_ref NUMERIC,
                creado_en           TIMESTAMP DEFAULT NOW()
            )
        `);
        // account_id en auto_trading_entradas para separar entradas por cuenta (= usuario_id).
        await pool.query(`ALTER TABLE auto_trading_entradas ADD COLUMN IF NOT EXISTS account_id INTEGER`);
        // Fase 2 multi-exchange: cada cuenta de trading indica contra qué exchange ejecuta
        // (default 'binance' para no romper cuentas ya configuradas). Debe coincidir con el
        // EXCHANGE_ACTIVO global para que se procese — si no coincide, se omite (ver guard en
        // ejecutarAutoTrading) para nunca mezclar señales de un exchange con órdenes de otro.
        await pool.query(`ALTER TABLE cuentas_trading ADD COLUMN IF NOT EXISTS exchange VARCHAR(10) NOT NULL DEFAULT 'binance'`);
        // Exchange de DATOS: de dónde salen klines/ballenas/delta para las señales y con qué
        // feed de precio se evalúan TP/SL/BE. NULL = el mismo donde se ejecuta (comportamiento
        // previo). Se separa del de ejecución porque el histórico no está parejo: BingX recién
        // tiene ballenas y taker_buy_base desde 2026-07-25, así que una estrategia validada con
        // 152 días de Binance no se puede backtestear contra datos de BingX. Sin esta separación
        // el bot operaba señales BingX mientras el backtest medía Binance — sistemas distintos.
        await pool.query(`ALTER TABLE cuentas_trading ADD COLUMN IF NOT EXISTS exchange_datos VARCHAR(10)`);
        // Precio de entrada en el espacio del exchange de DATOS (NULL = igual al de ejecución).
        // Con ejecución cruzada, precio_entrada es el fill real del exchange donde se opera,
        // pero los niveles de decisión (TP, SL y sobre todo el disparo del breakeven) se
        // comparan contra los ticks del exchange de datos: mezclar ambos espacios corre el
        // trigger por el basis entre venues, que es del mismo orden que el margen con el que
        // el BE se gatilla o no (ver 2026-07-31: 0.676% en Binance vs 0.702% en BingX contra
        // un trigger de 0.7%). Se guarda el precio de la señal para que el BE mida lo mismo
        // que midió el backtest.
        await pool.query(`ALTER TABLE auto_trading_entradas ADD COLUMN IF NOT EXISTS precio_entrada_datos NUMERIC`);
        // Cada entrada real queda tageada con el exchange donde se ejecutó (todas las existentes
        // son de Binance, único exchange con ejecución hasta ahora). Sin esto, el panel del
        // gráfico dibujaba las entradas de Binance encima de las velas de BingX al cambiar el
        // selector de vista — visualmente engañoso, niveles de precio de un exchange sobre otro.
        await pool.query(`ALTER TABLE auto_trading_entradas ADD COLUMN IF NOT EXISTS exchange VARCHAR(10) NOT NULL DEFAULT 'binance'`);
        await pool.query(`ALTER TABLE auto_trading_entradas ADD COLUMN IF NOT EXISTS tw_max_hold_minutes INTEGER`);
        // La protección escalonada se congela por entrada, igual que el breakeven y el límite
        // temporal, para que editar/borrar la estrategia o reiniciar no cambie una posición viva.
        await pool.query(`
            ALTER TABLE auto_trading_entradas
                ADD COLUMN IF NOT EXISTS staged_levels JSONB,
                ADD COLUMN IF NOT EXISTS staged_level INTEGER DEFAULT 0
        `);
        await pool.query(`ALTER TABLE cuentas_trading ADD COLUMN IF NOT EXISTS ultima_tw_signal_ts BIGINT`);
        await pool.query(`ALTER TABLE wspp_notificaciones ADD COLUMN IF NOT EXISTS telefono VARCHAR(30)`);
        await pool.query(`ALTER TABLE wspp_notificaciones ADD COLUMN IF NOT EXISTS ultima_senal_enviada VARCHAR(10)`);
        await pool.query(`ALTER TABLE wspp_notificaciones ADD COLUMN IF NOT EXISTS ultima_senal_ts BIGINT`);
        // Migración: canal de notificación (whatsapp | discord) y webhook directo de Discord.
        await pool.query(`ALTER TABLE wspp_notificaciones ADD COLUMN IF NOT EXISTS canal VARCHAR(20) NOT NULL DEFAULT 'whatsapp'`);
        await pool.query(`ALTER TABLE wspp_notificaciones ADD COLUMN IF NOT EXISTS discord_webhook_url TEXT`);
        // Exchange de DATOS de las notificaciones (klines/ballenas/OI para evaluar la señal).
        // NULL = el exchange activo global del server (comportamiento previo, sin romper configs existentes).
        await pool.query(`ALTER TABLE wspp_notificaciones ADD COLUMN IF NOT EXISTS exchange_datos VARCHAR(10)`);

        // Migración multi-exchange: klines_1m y open_interest quedan taggeadas por exchange
        // (default 'binance' para no romper los datos ya guardados) y sus PK pasan a ser
        // compuestas (tiempo, exchange) para que Binance y BingX puedan convivir en la misma
        // tabla sin pisarse aunque un mismo timestamp exista en ambos.
        await pool.query(`ALTER TABLE klines_1m ADD COLUMN IF NOT EXISTS exchange VARCHAR(10) NOT NULL DEFAULT 'binance'`);
        await pool.query(`ALTER TABLE klines_1m ALTER COLUMN taker_buy_base DROP NOT NULL`); // BingX no lo provee en klines
        await pool.query(`
            DO $$ BEGIN
                IF NOT EXISTS (
                    SELECT 1 FROM pg_constraint WHERE conname = 'klines_1m_pkey'
                    AND conkey = (SELECT array_agg(attnum ORDER BY attnum) FROM pg_attribute
                                  WHERE attrelid = 'klines_1m'::regclass AND attname IN ('open_time','exchange'))
                ) THEN
                    ALTER TABLE klines_1m DROP CONSTRAINT IF EXISTS klines_1m_pkey;
                    ALTER TABLE klines_1m ADD CONSTRAINT klines_1m_pkey PRIMARY KEY (open_time, exchange);
                END IF;
            END $$;
        `);
        await pool.query(`ALTER TABLE open_interest ADD COLUMN IF NOT EXISTS exchange VARCHAR(10) NOT NULL DEFAULT 'binance'`);
        await pool.query(`
            DO $$ BEGIN
                IF NOT EXISTS (
                    SELECT 1 FROM pg_constraint WHERE conname = 'open_interest_pkey'
                    AND conkey = (SELECT array_agg(attnum ORDER BY attnum) FROM pg_attribute
                                  WHERE attrelid = 'open_interest'::regclass AND attname IN ('tiempo','exchange'))
                ) THEN
                    ALTER TABLE open_interest DROP CONSTRAINT IF EXISTS open_interest_pkey;
                    ALTER TABLE open_interest ADD CONSTRAINT open_interest_pkey PRIMARY KEY (tiempo, exchange);
                END IF;
            END $$;
        `);
        // ballenas no tiene PK basada en tiempo (es SERIAL), solo necesita la columna para filtrar.
        await pool.query(`ALTER TABLE ballenas ADD COLUMN IF NOT EXISTS exchange VARCHAR(10) NOT NULL DEFAULT 'binance'`);

        await pool.query(`INSERT INTO configuracion (clave, valor) VALUES ('limite_bd', 1.0) ON CONFLICT (clave) DO NOTHING`);

        const configRes = await pool.query(`SELECT valor FROM configuracion WHERE clave = 'limite_bd'`);
        if (configRes.rows.length > 0) {
            limiteGuardadoBD = parseFloat(configRes.rows[0].valor);
            console.log(`🔧 Límite de guardado cargado: > ${limiteGuardadoBD} BTC`);
        }

        // Crear admin por defecto si no hay usuarios
        const countRes = await pool.query(`SELECT COUNT(*) FROM usuarios`);
        if (parseInt(countRes.rows[0].count) === 0) {
            const hash = await bcrypt.hash('admin123', 12);
            await pool.query(
                `INSERT INTO usuarios (username, email, password_hash, rol) VALUES ($1, $2, $3, $4)`,
                ['admin', 'admin@terminal.local', hash, 'admin']
            );
            console.log('👤 Usuario admin creado: admin / admin123  ← ¡Cambiar la contraseña!');
        }

        console.log('✅ Base de datos lista y conectada.');
    } catch (error) {
        console.error('❌ Error al inicializar la BD:', error);
    }
}
inicializarBaseDeDatos();

// ── Activos tradicionales (sección /acciones): velas 1m de BingX, ingesta propia ──
const servicioActivos = crearServicioActivos(pool);
servicioActivos.iniciar();

// --- RECOLECTOR DE OPEN INTEREST (uno por cada exchange en ingesta) ---
async function guardarOpenInterest(ex) {
    try {
        const valor = await ex.fetchOpenInterest();
        const tiempoVelaActual = Math.floor(Date.now() / 60000) * 60;
        await pool.query(
            `INSERT INTO open_interest (tiempo, valor, exchange) VALUES ($1, $2, $3)
             ON CONFLICT (tiempo, exchange) DO UPDATE SET valor = EXCLUDED.valor`,
            [tiempoVelaActual, valor, ex.name]
        );
    } catch (error) {
        console.error(`Error al guardar Open Interest (${ex.name}):`, error.message);
    }
}

// Backfill de OI histórico. El recolector live solo acumula OI desde que el server arranca,
// pero los backtests corren sobre la cache de velas (hasta 365 días). Sin esto el filtro de OI
// no tendría dato en el tramo histórico y rechazaría todas las entradas.
// LÍMITE DURO Binance: solo expone OI histórico de los ÚLTIMOS ~30 DÍAS (máx 500 puntos/request).
// BingX: no documenta ningún endpoint de histórico de OI — fetchOpenInterestHist() del adapter
// devuelve [] y el backfill no hace nada; el filtro de OI en BingX solo cubre desde que este
// collector arrancó (se avisa con warning igual que la cobertura acotada de Binance).
async function backfillOpenInterestHistorico(ex) {
    try {
        const PERIOD = '5m', LIMIT = 500, STEP_MS = 5 * 60000;
        const limiteInferior = Date.now() - 30 * 86400000;
        // Solo backfillear si falta cobertura histórica (evita re-trabajo en cada reinicio).
        const cob = await pool.query('SELECT MIN(tiempo) AS min FROM open_interest WHERE exchange = $1', [ex.name]);
        const minSeg = cob.rows[0] && cob.rows[0].min ? Number(cob.rows[0].min) : null;
        if (minSeg && minSeg * 1000 <= limiteInferior + 2 * 86400000) {
            return; // ya hay datos que llegan a ~28+ días atrás
        }
        let endTime = Date.now(), pedidos = 0, insertados = 0;
        while (endTime > limiteInferior && pedidos < 25) {
            const datos = await ex.fetchOpenInterestHist({ period: PERIOD, limit: LIMIT, endTime });
            if (!Array.isArray(datos) || datos.length === 0) break;
            // datos: [{ valor, timestamp(ms) }] en orden ascendente (normalizado por el adapter).
            const placeholders = [], params = [];
            for (const d of datos) {
                const tiempo = Math.floor(d.timestamp / 60000) * 60; // epoch seg alineado a minuto
                if (isNaN(d.valor) || isNaN(tiempo)) continue;
                const o = params.length;
                placeholders.push(`($${o + 1},$${o + 2},$${o + 3})`);
                params.push(tiempo, d.valor, ex.name);
            }
            if (params.length) {
                const r = await pool.query(
                    `INSERT INTO open_interest (tiempo, valor, exchange) VALUES ${placeholders.join(',')}
                     ON CONFLICT (tiempo, exchange) DO NOTHING`,
                    params
                );
                insertados += r.rowCount;
            }
            endTime = datos[0].timestamp - STEP_MS; // siguiente página, hacia atrás
            pedidos++;
        }
        console.log(`[OI] Backfill histórico (${ex.name}): ${insertados} puntos nuevos en ${pedidos} requests.`);
    } catch (e) {
        console.error(`[OI] Error en backfill histórico (${ex.name}):`, e.message);
    }
}

for (const ex of exchangesIngesta) {
    setInterval(() => guardarOpenInterest(ex), 60000);
    guardarOpenInterest(ex);
    setTimeout(() => backfillOpenInterestHistorico(ex), 5000);
}

// --- RECOLECTOR DE RATIOS DE POSICIONAMIENTO (top traders + retail) ---
// Los endpoints futures/data se actualizan cada 5m, así que polleamos a ese ritmo.
async function guardarLongShortRatio() {
    try {
        const [topR, globR] = await Promise.all([
            fetch('https://fapi.binance.com/futures/data/topLongShortPositionRatio?symbol=BTCUSDT&period=5m&limit=1').then(r => r.json()),
            fetch('https://fapi.binance.com/futures/data/globalLongShortAccountRatio?symbol=BTCUSDT&period=5m&limit=1').then(r => r.json()),
        ]);
        const t = Array.isArray(topR) && topR[0], g = Array.isArray(globR) && globR[0];
        if (t && g) {
            const tiempo = Math.floor(Number(t.timestamp) / 60000) * 60;
            await pool.query(
                `INSERT INTO long_short_ratio (tiempo, top_pos, global_acc) VALUES ($1,$2,$3)
                 ON CONFLICT (tiempo) DO UPDATE SET top_pos = EXCLUDED.top_pos, global_acc = EXCLUDED.global_acc`,
                [tiempo, parseFloat(t.longShortRatio), parseFloat(g.longShortRatio)]
            );
        }
    } catch (e) {
        console.error('Error al guardar Long/Short ratio:', e.message);
    }
}
// BingX no expone un endpoint público de long/short ratio (investigado y confirmado
// contra la doc y la API real) — este collector corre si Binance está entre los exchanges
// de ingesta, sea o no el exchange activo para señales/ejecución.
const binanceEnIngesta = exchangesIngesta.some(e => e.name === 'binance');
if (binanceEnIngesta) {
    setInterval(guardarLongShortRatio, 5 * 60000);
    guardarLongShortRatio();
}

// Backfill histórico de ratios (~30 días, 5m). Mismo límite duro que el OI: Binance solo
// expone los últimos ~30 días de futures/data. Top y global se alinean por timestamp.
async function backfillLongShortRatio() {
    try {
        const PERIOD = '5m', LIMIT = 500, STEP_MS = 5 * 60000;
        const limiteInferior = Date.now() - 30 * 86400000;
        const cob = await pool.query('SELECT MIN(tiempo) AS min FROM long_short_ratio');
        const minSeg = cob.rows[0] && cob.rows[0].min ? Number(cob.rows[0].min) : null;
        if (minSeg && minSeg * 1000 <= limiteInferior + 2 * 86400000) return;
        let endTime = Date.now(), pedidos = 0, insertados = 0;
        while (endTime > limiteInferior && pedidos < 25) {
            const [topR, globR] = await Promise.all([
                fetch(`https://fapi.binance.com/futures/data/topLongShortPositionRatio?symbol=BTCUSDT&period=${PERIOD}&limit=${LIMIT}&endTime=${endTime}`).then(r => r.json()),
                fetch(`https://fapi.binance.com/futures/data/globalLongShortAccountRatio?symbol=BTCUSDT&period=${PERIOD}&limit=${LIMIT}&endTime=${endTime}`).then(r => r.json()),
            ]);
            if (!Array.isArray(topR) || topR.length === 0) break;
            const globMap = new Map((Array.isArray(globR) ? globR : [])
                .map(g => [Math.floor(Number(g.timestamp) / 60000) * 60, parseFloat(g.longShortRatio)]));
            const placeholders = [], params = [];
            for (const d of topR) {
                const tiempo  = Math.floor(Number(d.timestamp) / 60000) * 60;
                const topVal  = parseFloat(d.longShortRatio);
                const globVal = globMap.has(tiempo) ? globMap.get(tiempo) : null;
                if (isNaN(tiempo) || isNaN(topVal)) continue;
                const o = params.length;
                placeholders.push(`($${o + 1},$${o + 2},$${o + 3})`);
                params.push(tiempo, topVal, globVal);
            }
            if (params.length) {
                const r = await pool.query(
                    `INSERT INTO long_short_ratio (tiempo, top_pos, global_acc) VALUES ${placeholders.join(',')}
                     ON CONFLICT (tiempo) DO NOTHING`,
                    params
                );
                insertados += r.rowCount;
            }
            endTime = Number(topR[0].timestamp) - STEP_MS;
            pedidos++;
        }
        console.log(`[LSR] Backfill histórico: ${insertados} puntos nuevos en ${pedidos} requests (~30 días).`);
    } catch (e) {
        console.error('[LSR] Error en backfill histórico:', e.message);
    }
}
if (binanceEnIngesta) {
    setTimeout(backfillLongShortRatio, 7000);
}

// ── Watchdog de WebSockets ────────────────────────────────────────────
// Un WS puede quedar mudo sin disparar 'close' (conexión zombi): el feed deja de grabar
// y nadie se entera — para una terminal cuya ventaja es el histórico, un hueco silencioso
// es el peor escenario. El aggTrade de BTCUSDT emite varias veces por segundo, así que
// minutos de silencio = conexión muerta: se fuerza terminate() y el handler de 'close'
// existente reconecta. Cubre también sockets colgados en CONNECTING (terminate los cierra).
const WS_SILENCIO_MAX_MS = 3 * 60 * 1000;
const wsSalud = new Map(); // nombre del feed → { ws, ultimoMsg }

function registrarSaludWS(nombre, ws) { wsSalud.set(nombre, { ws, ultimoMsg: Date.now() }); }
function latidoWS(nombre) { const s = wsSalud.get(nombre); if (s) s.ultimoMsg = Date.now(); }

setInterval(() => {
    for (const [nombre, s] of wsSalud) {
        if (Date.now() - s.ultimoMsg > WS_SILENCIO_MAX_MS) {
            console.warn(`⚠️ [Watchdog] Feed "${nombre}" sin mensajes hace >${WS_SILENCIO_MAX_MS / 60000} min — forzando reconexión.`);
            s.ultimoMsg = Date.now(); // no re-disparar mientras la reconexión está en curso
            try { s.ws.terminate(); } catch (_) {}
        }
    }
}, 60 * 1000);

// ── FOOTPRINT / IMBALANCES (BTC) ─────────────────────────────────────
// Cada trade del stream (aggTrade en Binance, @trade en BingX) se agrega por vela de 1m y
// fila de precio base (FOOTPRINT_FILA_BASE, default $5) con su lado agresor. Se vuelca a BD
// ya agregado (nunca trade por trade) y los imbalances se calculan al leer, así ratio, tamaño
// de fila, timeframe y filtros de volumen son parámetros de consulta (ver lib/footprint.js).
const footprint = require('./lib/footprint');
const acumuladoresFootprint = new Map(); // `${exchange}|${mercado}` -> acumulador
function acumuladorFootprint(exchange, mercado) {
    const k = `${exchange}|${mercado}`;
    let a = acumuladoresFootprint.get(k);
    if (!a) {
        a = footprint.crearAcumulador();
        a.detalle = footprint.crearDetalle();
        acumuladoresFootprint.set(k, a);
    }
    return a;
}

let tablasFootprintListas = null;
function asegurarTablasFootprint() {
    if (!tablasFootprintListas) {
        tablasFootprintListas = pool.query(`
            CREATE TABLE IF NOT EXISTS footprint_velas (
                exchange  VARCHAR(20) NOT NULL,
                mercado   VARCHAR(5)  NOT NULL,
                open_time BIGINT      NOT NULL,
                open NUMERIC NOT NULL, high NUMERIC NOT NULL, low NUMERIC NOT NULL, close NUMERIC NOT NULL,
                buy NUMERIC NOT NULL, sell NUMERIC NOT NULL, trades INTEGER NOT NULL,
                PRIMARY KEY (exchange, mercado, open_time)
            );
            CREATE TABLE IF NOT EXISTS footprint_filas (
                exchange  VARCHAR(20) NOT NULL,
                mercado   VARCHAR(5)  NOT NULL,
                open_time BIGINT      NOT NULL,
                precio    NUMERIC     NOT NULL,
                buy NUMERIC NOT NULL, sell NUMERIC NOT NULL,
                PRIMARY KEY (exchange, mercado, open_time, precio)
            );`).catch(e => { tablasFootprintListas = null; throw e; });
    }
    return tablasFootprintListas;
}

// Upserts aditivos: si un trade atrasado de un minuto ya volcado llega después, se suma.
async function grabarVelasFootprint(exchange, mercado, velas) {
    await asegurarTablasFootprint();
    const ex = [], me = [], t = [], o = [], h = [], l = [], c = [], b = [], se = [], n = [];
    const fEx = [], fMe = [], fT = [], fP = [], fB = [], fS = [];
    for (const v of velas) {
        ex.push(exchange); me.push(mercado); t.push(v.t); o.push(v.o); h.push(v.h); l.push(v.l); c.push(v.c);
        b.push(v.buy); se.push(v.sell); n.push(v.n);
        for (const [p, f] of v.filas) { fEx.push(exchange); fMe.push(mercado); fT.push(v.t); fP.push(p); fB.push(f.buy); fS.push(f.sell); }
    }
    const cli = await pool.connect();
    try {
        await cli.query('BEGIN');
        await cli.query(`
            INSERT INTO footprint_velas (exchange, mercado, open_time, open, high, low, close, buy, sell, trades)
            SELECT * FROM unnest($1::text[], $2::text[], $3::bigint[], $4::numeric[], $5::numeric[], $6::numeric[], $7::numeric[], $8::numeric[], $9::numeric[], $10::int[])
            ON CONFLICT (exchange, mercado, open_time) DO UPDATE SET
                high = GREATEST(footprint_velas.high, EXCLUDED.high),
                low  = LEAST(footprint_velas.low, EXCLUDED.low),
                close = EXCLUDED.close,
                buy  = footprint_velas.buy + EXCLUDED.buy,
                sell = footprint_velas.sell + EXCLUDED.sell,
                trades = footprint_velas.trades + EXCLUDED.trades`,
            [ex, me, t, o, h, l, c, b, se, n]);
        await cli.query(`
            INSERT INTO footprint_filas (exchange, mercado, open_time, precio, buy, sell)
            SELECT * FROM unnest($1::text[], $2::text[], $3::bigint[], $4::numeric[], $5::numeric[], $6::numeric[])
            ON CONFLICT (exchange, mercado, open_time, precio) DO UPDATE SET
                buy  = footprint_filas.buy + EXCLUDED.buy,
                sell = footprint_filas.sell + EXCLUDED.sell`,
            [fEx, fMe, fT, fP, fB, fS]);
        await cli.query('COMMIT');
    } catch (e) {
        await cli.query('ROLLBACK').catch(() => {});
        throw e;
    } finally {
        cli.release();
    }
}

async function flushFootprint() {
    for (const [k, acc] of acumuladoresFootprint) {
        const velas = acc.extraerCerrados();
        if (!velas.length) continue;
        const [exchange, mercado] = k.split('|');
        try {
            await grabarVelasFootprint(exchange, mercado, velas);
        } catch (e) {
            console.error(`[Footprint ${k}] Error al volcar ${velas.length} velas (se reintenta):`, e.message);
            acc.reinsertar(velas); // nada se pierde por un corte de BD; se re-suma en el próximo ciclo
        }
    }
}
setInterval(flushFootprint, 20 * 1000);

// Retención: el footprint pesa bastante más que las velas (decenas de filas por minuto).
const DIAS_RETENCION_FOOTPRINT = process.env.FOOTPRINT_RETENCION_DIAS !== undefined
    ? parseInt(process.env.FOOTPRINT_RETENCION_DIAS)
    : 90;
async function podarFootprint() {
    if (!(DIAS_RETENCION_FOOTPRINT > 0)) return;
    try {
        await asegurarTablasFootprint();
        const corte = Date.now() - DIAS_RETENCION_FOOTPRINT * 86400000;
        const r = await pool.query(`DELETE FROM footprint_filas WHERE open_time < $1`, [corte]);
        await pool.query(`DELETE FROM footprint_velas WHERE open_time < $1`, [corte]);
        if (r.rowCount > 0) console.log(`[Footprint] Retención: ${r.rowCount} filas de más de ${DIAS_RETENCION_FOOTPRINT} días eliminadas.`);
    } catch (e) {
        console.error('[Footprint] Error en retención:', e.message);
    }
}
setInterval(podarFootprint, 24 * 3600 * 1000);
setTimeout(podarFootprint, 90 * 1000);

// --- CAZADOR DE BALLENAS (uno por cada exchange en ingesta) ---
// Binance expone dos feeds planos (spot + perp, JSON sin comprimir); BingX expone uno solo
// (perp) con framing propio (gzip + ping/pong), resuelto adentro de ex.whaleFeeds[i].connect.
// Cada trade se guarda con su columna `mercado` y `exchange` para poder filtrar después.
// Todo el estado mutable (reconexión, acumulador de delta) vive DENTRO de esta factory,
// una instancia independiente por exchange — así dos exchanges corriendo a la vez nunca
// comparten ni pisan el estado del otro (dos "PERP" de exchanges distintos no colisionan).
// Acumuladores de delta en memoria, por exchange (minutoSeg -> { buy, sell, intentos }).
// Expuestos a nivel módulo para que la evaluación de señales pueda leer el delta del minuto
// recién cerrado ANTES de que el flush de 60s lo vuelque a klines_1m (ver completarDeltaFaltante).
const acumuladoresDelta = new Map(); // exchangeName -> Map(minutoSeg -> { buy, sell, intentos })

function crearIngestaBallenas(ex) {
    const wsConectando = new Set();

    // Acumulador de delta (buy/sell volume) por minuto — solo se usa cuando el exchange no
    // trae taker_buy_base en sus klines (BingX). Se vuelca a klines_1m cada 60s, una vez que
    // el minuto ya cerró. Si la fila de esa vela aún no llegó por el sync de klines, se
    // reintenta en el próximo ciclo (hasta 5 veces) antes de descartar el incremento.
    const deltaAcumMinuto = new Map(); // minutoSeg -> { buy, sell, intentos }
    if (ex.necesitaAcumularDelta) acumuladoresDelta.set(ex.name, deltaAcumMinuto);

    function acumularDelta(tsMs, qty, isSell) {
        const minuto = Math.floor(tsMs / 60000) * 60;
        let acc = deltaAcumMinuto.get(minuto);
        if (!acc) { acc = { buy: 0, sell: 0, intentos: 0 }; deltaAcumMinuto.set(minuto, acc); }
        if (isSell) acc.sell += qty; else acc.buy += qty;
    }

    async function flushDeltaAcumulado() {
        const minutoActual = Math.floor(Date.now() / 60000) * 60;
        for (const [minuto, acc] of deltaAcumMinuto) {
            if (minuto >= minutoActual) continue; // vela en curso, todavía no cerró
            try {
                const r = await pool.query(
                    `UPDATE klines_1m SET taker_buy_base = COALESCE(taker_buy_base, 0) + $1
                     WHERE open_time = $2 AND exchange = $3`,
                    [acc.buy, minuto * 1000, ex.name]
                );
                if (r.rowCount > 0) {
                    deltaAcumMinuto.delete(minuto);
                } else if (++acc.intentos > 5) {
                    console.warn(`[Delta ${ex.name}] Vela ${new Date(minuto * 1000).toISOString()} nunca apareció en klines_1m tras 5 intentos — se descarta el delta acumulado.`);
                    deltaAcumMinuto.delete(minuto);
                }
            } catch (e) {
                console.error(`[Delta ${ex.name}] Error al volcar delta acumulado:`, e.message);
            }
        }
    }
    if (ex.necesitaAcumularDelta) setInterval(flushDeltaAcumulado, 60000);

    function manejarTradeBallena(mercado, { price, qty, isSell, ts }) {
        if (qty >= limiteGuardadoBD) {
            pool.query(
                `INSERT INTO ballenas (precio, cantidad, es_venta, mercado, exchange) VALUES ($1, $2, $3, $4, $5)`,
                [price, qty, isSell, mercado, ex.name]
            ).catch(error => console.error(`Error al guardar trade (${ex.name} ${mercado}):`, error.message));
        }
        if (ex.necesitaAcumularDelta) acumularDelta(ts || Date.now(), qty, isSell);
    }

    function iniciarRastreadorBallenas(feed) {
        const { mercado } = feed;
        if (wsConectando.has(mercado)) return;
        wsConectando.add(mercado);

        const nombreFeed = `ballenas-${ex.name}-${mercado}`;
        let ws;

        const onOpen = () => {
            wsConectando.delete(mercado);
            console.log(`✅ Cazador de ballenas (${mercado}, ${ex.name}) conectado.`);
        };
        const fpAcc = acumuladorFootprint(ex.name, mercado);
        const onTrade = (trade) => {
            latidoWS(nombreFeed);
            manejarTradeBallena(mercado, trade);
            fpAcc.agregarTrade(trade);
            fpAcc.detalle.agregarTrade(trade);
        };
        const onClose = () => {
            wsConectando.delete(mercado);
            console.log(`⚠️ Ballenas (${ex.name} ${mercado}) reconectando en 5 segundos...`);
            setTimeout(() => iniciarRastreadorBallenas(feed), 5000);
        };
        const onError = (err) => {
            console.error(`Error en WebSocket ballenas (${ex.name} ${mercado}):`, err.message);
            try { ws.terminate(); } catch (_) {}
        };

        if (feed.connect) {
            // Adapter-driven (BingX: gzip + suscripción + ping/pong resueltos adentro).
            ws = feed.connect({ onOpen, onTrade, onClose, onError });
        } else {
            // Binance: WS plano, un trade JSON por mensaje (aggTrade).
            ws = new WebSocket(feed.url);
            ws.on('open', onOpen);
            ws.on('message', (data) => {
                try {
                    const evento = JSON.parse(data);
                    onTrade({
                        price: parseFloat(evento.p),
                        qty: parseFloat(evento.q),
                        isSell: evento.m === true,
                        ts: Number(evento.T) || Date.now(),
                    });
                } catch (error) {
                    console.error(`Error al parsear trade (${ex.name} ${mercado}):`, error.message);
                }
            });
            ws.on('error', onError);
            ws.on('close', onClose);
        }
        registrarSaludWS(nombreFeed, ws);
    }

    for (const feed of ex.whaleFeeds) iniciarRastreadorBallenas(feed);
}

for (const ex of exchangesIngesta) crearIngestaBallenas(ex);

// Retención del tape de ballenas: alineada a la ventana de la cache de velas (365 días),
// que es lo máximo que un backtest puede consultar — más atrás la tabla solo crece sin uso.
// Configurable con BALLENAS_RETENCION_DIAS en el entorno; 0 o negativo = no podar nunca.
const DIAS_RETENCION_BALLENAS = process.env.BALLENAS_RETENCION_DIAS !== undefined
    ? parseInt(process.env.BALLENAS_RETENCION_DIAS)
    : 365;

async function podarBallenas() {
    if (!(DIAS_RETENCION_BALLENAS > 0)) return;
    try {
        const r = await pool.query(
            `DELETE FROM ballenas WHERE fecha < NOW() - make_interval(days => $1)`,
            [DIAS_RETENCION_BALLENAS]
        );
        if (r.rowCount > 0) console.log(`[Ballenas] Retención: ${r.rowCount} trades de más de ${DIAS_RETENCION_BALLENAS} días eliminados.`);
    } catch (e) {
        console.error('[Ballenas] Error en retención:', e.message);
    }
}
setInterval(podarBallenas, 24 * 3600 * 1000);
setTimeout(podarBallenas, 60000); // al arrancar, diferido para no competir con la inicialización


// ============================================================
// MIDDLEWARE DE AUTENTICACIÓN
// ============================================================

function autenticar(req, res, next) {
    const token = req.cookies.token;
    if (!token) return res.status(401).json({ error: 'No autenticado' });
    try {
        req.usuario = jwt.verify(token, JWT_SECRET);
        next();
    } catch {
        res.clearCookie('token');
        res.status(401).json({ error: 'Token inválido o expirado' });
    }
}

function soloAdmin(req, res, next) {
    if (req.usuario.rol !== 'admin') return res.status(403).json({ error: 'Sin permisos' });
    next();
}


// ============================================================
// RUTAS DE AUTENTICACIÓN
// ============================================================

app.post('/api/auth/login', async (req, res) => {
    const { username, password, recordar } = req.body;
    if (!username || !password) return res.status(400).json({ error: 'Datos incompletos' });

    try {
        const result = await pool.query(
            `SELECT id, username, email, password_hash, rol, activo FROM usuarios WHERE username = $1`,
            [username.trim().toLowerCase()]
        );
        const user = result.rows[0];
        if (!user || !user.activo) return res.status(401).json({ error: 'Credenciales incorrectas' });

        const ok = await bcrypt.compare(password, user.password_hash);
        if (!ok) return res.status(401).json({ error: 'Credenciales incorrectas' });

        const payload = { id: user.id, username: user.username, email: user.email, rol: user.rol };
        const expiresIn = recordar ? '30d' : '24h';
        const token = jwt.sign(payload, JWT_SECRET, { expiresIn });

        const cookieOpts = {
            httpOnly: true,
            sameSite: 'strict',
            path: '/',
            ...(process.env.NODE_ENV === 'production' ? { secure: true } : {}),
        };
        if (recordar) {
            cookieOpts.maxAge = 30 * 24 * 60 * 60 * 1000; // 30 días
        }

        res.cookie('token', token, cookieOpts);
        res.json({ ok: true, usuario: payload });
    } catch (error) {
        console.error('Error en login:', error);
        res.status(500).json({ error: 'Error interno' });
    }
});

app.post('/api/auth/logout', (req, res) => {
    res.clearCookie('token', { path: '/' });
    res.json({ ok: true });
});

app.get('/api/auth/me', autenticar, (req, res) => {
    res.json({ usuario: req.usuario });
});

app.post('/api/auth/cambiar-password', autenticar, async (req, res) => {
    const { passwordActual, passwordNueva } = req.body;
    if (!passwordActual || !passwordNueva || passwordNueva.length < 6)
        return res.status(400).json({ error: 'Contraseña nueva debe tener al menos 6 caracteres' });

    try {
        const result = await pool.query(`SELECT password_hash FROM usuarios WHERE id = $1`, [req.usuario.id]);
        const ok = await bcrypt.compare(passwordActual, result.rows[0].password_hash);
        if (!ok) return res.status(401).json({ error: 'Contraseña actual incorrecta' });

        const hash = await bcrypt.hash(passwordNueva, 12);
        await pool.query(`UPDATE usuarios SET password_hash = $1 WHERE id = $2`, [hash, req.usuario.id]);
        res.json({ ok: true });
    } catch (error) {
        res.status(500).json({ error: 'Error interno' });
    }
});


// ============================================================
// RUTAS DE CONFIGURACIÓN POR USUARIO
// ============================================================

app.get('/api/config', autenticar, async (req, res) => {
    try {
        const result = await pool.query(
            `SELECT clave, valor FROM configs_usuario WHERE usuario_id = $1`,
            [req.usuario.id]
        );
        const config = {};
        result.rows.forEach(r => { config[r.clave] = r.valor; });
        res.json(config);
    } catch (error) {
        res.status(500).json({ error: 'Error al obtener configuración' });
    }
});

app.put('/api/config', autenticar, async (req, res) => {
    const { clave, valor } = req.body;
    if (!clave) return res.status(400).json({ error: 'Falta clave' });

    try {
        await pool.query(
            `INSERT INTO configs_usuario (usuario_id, clave, valor, actualizado_en)
             VALUES ($1, $2, $3, NOW())
             ON CONFLICT (usuario_id, clave) DO UPDATE SET valor = EXCLUDED.valor, actualizado_en = NOW()`,
            [req.usuario.id, clave, JSON.stringify(valor)]
        );
        res.json({ ok: true });
    } catch (error) {
        res.status(500).json({ error: 'Error al guardar configuración' });
    }
});


// ============================================================
// RUTAS DE ADMINISTRACIÓN (solo admin)
// ============================================================

app.get('/api/admin/usuarios', autenticar, soloAdmin, async (req, res) => {
    try {
        const result = await pool.query(
            `SELECT id, username, email, rol, activo, creado_en FROM usuarios ORDER BY creado_en ASC`
        );
        res.json(result.rows);
    } catch (error) {
        res.status(500).json({ error: 'Error interno' });
    }
});

app.post('/api/admin/usuarios', autenticar, soloAdmin, async (req, res) => {
    const { username, email, password, rol } = req.body;
    if (!username || !email || !password || password.length < 6)
        return res.status(400).json({ error: 'Datos incompletos o contraseña muy corta (mín. 6 caracteres)' });

    try {
        const hash = await bcrypt.hash(password, 12);
        const rolFinal = rol === 'admin' ? 'admin' : 'user';
        const result = await pool.query(
            `INSERT INTO usuarios (username, email, password_hash, rol) VALUES ($1, $2, $3, $4) RETURNING id, username, email, rol, activo, creado_en`,
            [username.trim().toLowerCase(), email.trim().toLowerCase(), hash, rolFinal]
        );
        res.status(201).json(result.rows[0]);
    } catch (error) {
        if (error.code === '23505') return res.status(409).json({ error: 'El usuario o email ya existe' });
        res.status(500).json({ error: 'Error interno' });
    }
});

app.put('/api/admin/usuarios/:id', autenticar, soloAdmin, async (req, res) => {
    const { id } = req.params;
    const { email, rol, activo, password } = req.body;

    try {
        if (password) {
            if (password.length < 6) return res.status(400).json({ error: 'Contraseña muy corta (mín. 6 caracteres)' });
            const hash = await bcrypt.hash(password, 12);
            await pool.query(`UPDATE usuarios SET password_hash = $1 WHERE id = $2`, [hash, id]);
        }

        const campos = [], vals = [];
        if (email !== undefined) { campos.push(`email = $${campos.length + 1}`); vals.push(email.trim().toLowerCase()); }
        if (rol !== undefined) { campos.push(`rol = $${campos.length + 1}`); vals.push(rol === 'admin' ? 'admin' : 'user'); }
        if (activo !== undefined) { campos.push(`activo = $${campos.length + 1}`); vals.push(!!activo); }

        if (campos.length > 0) {
            vals.push(id);
            await pool.query(`UPDATE usuarios SET ${campos.join(', ')} WHERE id = $${vals.length}`, vals);
        }

        const result = await pool.query(
            `SELECT id, username, email, rol, activo, creado_en FROM usuarios WHERE id = $1`, [id]
        );
        res.json(result.rows[0]);
    } catch (error) {
        res.status(500).json({ error: 'Error interno' });
    }
});

app.delete('/api/admin/usuarios/:id', autenticar, soloAdmin, async (req, res) => {
    const { id } = req.params;
    if (parseInt(id) === req.usuario.id) return res.status(400).json({ error: 'No puedes eliminarte a ti mismo' });

    try {
        await pool.query(`DELETE FROM usuarios WHERE id = $1`, [id]);
        res.json({ ok: true });
    } catch (error) {
        res.status(500).json({ error: 'Error interno' });
    }
});


// ============================================================
// RUTAS DE LA API (datos de mercado — protegidas)
// ============================================================

app.get('/api/ballenas', autenticar, async (req, res) => {
    // Ventana acotada: el gráfico marca ballenas solo sobre velas cargadas y el delta usa 24h;
    // devolver la tabla entera (100k filas) era puro payload. Default 7 días, máx 30.
    const horas   = Math.min(Math.max(parseInt(req.query.horas) || 168, 1), 720);
    const mercado = ['SPOT', 'PERP'].includes(req.query.mercado) ? req.query.mercado : null;
    const exVista = exchangeConsultado(req);
    try {
        const params = [horas, exVista.name];
        if (mercado) params.push(mercado);
        const query = `
            SELECT precio, cantidad, es_venta, mercado, EXTRACT(EPOCH FROM fecha) as tiempo_segundos
            FROM ballenas
            WHERE fecha >= NOW() - make_interval(hours => $1)
              AND exchange = $2
              ${mercado ? 'AND mercado = $3' : ''}
            ORDER BY fecha DESC
            LIMIT 100000
        `;
        const resultado = await pool.query(query, params);
        res.json(resultado.rows);
    } catch (error) {
        res.status(500).json({ error: 'Error interno del servidor' });
    }
});

// Footprint con imbalances diagonales. Todo parametrizable por query:
//   mercado=PERP|SPOT · tf=1|3|5|15 (min) · fila=$ por fila (múltiplo de la fila base)
//   ratio=3 (300%) · minOpuesto · minFila (BTC) · apilado=3 · velas=60
app.get('/api/footprint', autenticar, async (req, res) => {
    const exVista = exchangeConsultado(req);
    const mercado = ['SPOT', 'PERP'].includes(String(req.query.mercado).toUpperCase()) ? String(req.query.mercado).toUpperCase() : 'PERP';
    const tfMin = [1, 3, 5, 15].includes(parseInt(req.query.tf)) ? parseInt(req.query.tf) : 1;
    const base = footprint.FILA_BASE;
    const indicador = req.query.vista === 'indicador';
    const tick = Math.max(0.01, Math.min(100, Number(req.query.tick) || (mercado === 'SPOT' ? 0.01 : 0.1)));
    const ticks = Math.max(1, Math.min(100000, parseInt(req.query.ticks) || 20));
    const filaPedida = Number(req.query.fila) > 0 ? Number(req.query.fila) : 10;
    const tamFila = indicador ? Number((tick * ticks).toFixed(8)) : Math.max(base, Math.round(filaPedida / base) * base); // múltiplo exacto de la fila base
    const nVelas = Math.min(Math.max(parseInt(req.query.velas) || 60, 5), indicador ? 500 : 300);
    const opts = {
        tfMin, tamFila, indicador, base, valueArea: Number(req.query.va),
        ratio: Number(req.query.ratio) >= 1 ? Number(req.query.ratio) : 3,
        minOpuesto: Math.max(0, Number(req.query.minOpuesto) || 0),
        minFila: Math.max(0, Number(req.query.minFila) || 0),
        minApilado: Math.max(2, parseInt(req.query.apilado) || 3),
    };
    const tfMs = tfMin * 60000;
    const hasta = Number(req.query.hasta) > 0 ? Number(req.query.hasta) : Date.now();
    const desde = Math.floor(hasta / tfMs) * tfMs - (nVelas - 1) * tfMs;
    try {
        await asegurarTablasFootprint();
        const [rv, rf] = await Promise.all([
            pool.query(`SELECT open_time, open, high, low, close FROM footprint_velas
                        WHERE exchange = $1 AND mercado = $2 AND open_time >= $3 AND open_time <= $4 ORDER BY open_time`,
                [exVista.name, mercado, desde, hasta]),
            pool.query(`SELECT open_time, precio, buy, sell FROM footprint_filas
                        WHERE exchange = $1 AND mercado = $2 AND open_time >= $3 AND open_time <= $4`,
                [exVista.name, mercado, desde, hasta]),
        ]);
        const porMinuto = new Map();
        for (const r of rv.rows) porMinuto.set(Number(r.open_time), {
            t: Number(r.open_time), o: Number(r.open), h: Number(r.high), l: Number(r.low), c: Number(r.close), buy: 0, sell: 0, n: 0, filas: new Map(),
        });
        for (const r of rf.rows) {
            const v = porMinuto.get(Number(r.open_time));
            if (v) v.filas.set(Number(r.precio), { buy: Number(r.buy), sell: Number(r.sell) });
        }
        // Lo que todavía está en memoria (vela en curso + minutos sin volcar) se suma encima.
        const acc = acumuladoresFootprint.get(`${exVista.name}|${mercado}`);
        if (acc) for (const v of acc.pendientes(desde)) {
            if (v.t > hasta) continue;
            const cur = porMinuto.get(v.t);
            if (cur) footprint.fusionarVela(cur, v); else porMinuto.set(v.t, v);
        }
        const velas1m = [...porMinuto.values()].sort((a, b) => a.t - b.t);
        if (indicador && acc) acc.detalle.aplicar(velas1m);
        const { velas, params } = footprint.calcularFootprint(velas1m, opts);
        if (indicador) return res.json({
            exchange: exVista.name, mercado, filaBase: base, params, tick, ahora: hasta, enIngesta: !!acc, velas,
        });
        const recientes = velas.slice(-10);
        res.json({
            exchange: exVista.name, mercado, filaBase: base, params,
            velas,
            zonas: footprint.zonasDeImbalance(velas, { minVelas: 2 }),
            distribucion: footprint.distribucionFilas(velas),
            marcador: {
                ventana: { buy: velas.reduce((s, v) => s + v.buyImb, 0), sell: velas.reduce((s, v) => s + v.sellImb, 0) },
                ultimas10: { buy: recientes.reduce((s, v) => s + v.buyImb, 0), sell: recientes.reduce((s, v) => s + v.sellImb, 0) },
            },
            enIngesta: !!acc,
        });
    } catch (e) {
        console.error('Error /api/footprint:', e.message);
        res.status(500).json({ error: 'Error al calcular el footprint' });
    }
});

app.get('/api/open-interest', autenticar, async (req, res) => {
    const exVista = exchangeConsultado(req);
    try {
        const query = `
            SELECT tiempo, valor FROM (
                SELECT tiempo, valor FROM open_interest WHERE exchange = $1 ORDER BY tiempo DESC LIMIT 10000
            ) t ORDER BY tiempo ASC
        `;
        const resultado = await pool.query(query, [exVista.name]);
        res.json(resultado.rows);
    } catch (error) {
        res.status(500).json({ error: 'Error interno obteniendo OI' });
    }
});

app.get('/api/oi-live', autenticar, async (req, res) => {
    const exVista = exchangeConsultado(req);
    try {
        const openInterest = await exVista.fetchOpenInterest();
        res.json({ symbol: exVista.symbol, exchange: exVista.name, openInterest: String(openInterest) });
    } catch (error) {
        res.status(500).json({ error: `Error obteniendo OI en vivo (${exVista.name})` });
    }
});

// Histórico de ratios de posicionamiento para el panel del gráfico.
app.get('/api/long-short', autenticar, async (req, res) => {
    // La tabla no tiene columna exchange: es dato Binance-only (BingX no expone este endpoint).
    // Para no mostrar ratios de Binance mezclados bajo una vista de BingX, se devuelve vacío.
    if (exchangeConsultado(req).name !== 'binance') return res.json([]);
    try {
        const r = await pool.query(`
            SELECT tiempo, top_pos, global_acc FROM (
                SELECT tiempo, top_pos, global_acc FROM long_short_ratio ORDER BY tiempo DESC LIMIT 10000
            ) t ORDER BY tiempo ASC
        `);
        res.json(r.rows);
    } catch (error) {
        res.status(500).json({ error: 'Error obteniendo ratios de posicionamiento' });
    }
});

// Valor actual de los ratios (proxy a Binance, sin CORS) para el tail en vivo del panel.
app.get('/api/ls-live', autenticar, async (req, res) => {
    // BingX no expone un endpoint público de long/short ratio (confirmado contra la API real).
    if (exch.name !== 'binance') return res.json({});
    try {
        const [topR, globR] = await Promise.all([
            fetch('https://fapi.binance.com/futures/data/topLongShortPositionRatio?symbol=BTCUSDT&period=5m&limit=1').then(r => r.json()),
            fetch('https://fapi.binance.com/futures/data/globalLongShortAccountRatio?symbol=BTCUSDT&period=5m&limit=1').then(r => r.json()),
        ]);
        const t = Array.isArray(topR) && topR[0], g = Array.isArray(globR) && globR[0];
        if (!t) return res.json({});
        res.json({
            tiempo:      Math.floor(Number(t.timestamp) / 60000) * 60,
            topRatio:    parseFloat(t.longShortRatio),
            globalRatio: g ? parseFloat(g.longShortRatio) : null,
        });
    } catch (error) {
        res.status(500).json({ error: 'Error obteniendo ratios en vivo' });
    }
});

app.get('/api/filtro-bd', autenticar, (req, res) => {
    res.json({ umbral: limiteGuardadoBD });
});

app.post('/api/filtro-bd', autenticar, soloAdmin, async (req, res) => {
    const nuevoUmbral = parseFloat(req.body.umbral);
    if (!isNaN(nuevoUmbral) && nuevoUmbral > 0) {
        limiteGuardadoBD = nuevoUmbral;
        try {
            await pool.query(`UPDATE configuracion SET valor = $1 WHERE clave = 'limite_bd'`, [limiteGuardadoBD]);
            console.log(`🔧 Filtro BD actualizado: > ${limiteGuardadoBD} BTC`);
            res.json({ status: 'ok', umbral: limiteGuardadoBD });
        } catch (error) {
            console.error('Error guardando configuración:', error);
            res.status(500).json({ error: 'No se pudo guardar la configuración en BD' });
        }
    } else {
        res.status(400).json({ error: 'Número inválido' });
    }
});


app.get('/api/whale-histogram', autenticar, async (req, res) => {
    const horas   = Math.min(Math.max(parseInt(req.query.horas)  || 8,  1), 168);
    const bucket  = [50, 100, 200].includes(parseInt(req.query.bucket)) ? parseInt(req.query.bucket) : 100;
    const mercado = ['SPOT', 'PERP'].includes(req.query.mercado) ? req.query.mercado : null;
    const exVista = exchangeConsultado(req);
    try {
        const params = [horas, bucket, exVista.name];
        if (mercado) params.push(mercado);
        const result = await pool.query(`
            SELECT
                (FLOOR(precio::numeric / $2) * $2)::bigint AS nivel,
                ROUND(SUM(CASE WHEN es_venta = false THEN cantidad ELSE 0 END)::numeric, 2) AS compras,
                ROUND(SUM(CASE WHEN es_venta = true  THEN cantidad ELSE 0 END)::numeric, 2) AS ventas
            FROM ballenas
            WHERE fecha >= NOW() - make_interval(hours => $1)
              AND exchange = $3
              ${mercado ? 'AND mercado = $4' : ''}
            GROUP BY nivel
            HAVING SUM(cantidad) > 0
            ORDER BY nivel DESC
        `, params);
        res.json(result.rows);
    } catch (error) {
        console.error('Error whale-histogram:', error);
        res.status(500).json({ error: 'Error interno' });
    }
});


// ============================================================
// NIVELES DE PRECIO POR VOLUMEN (HVN)
// ============================================================
// Perfil de volumen-por-precio sobre klines_1m con decaimiento exponencial por
// antigüedad (el volumen de hace meses pesa menos que el reciente), detección de
// zonas de alto volumen (buckets contiguos por encima de umbral × mediana del
// perfil suavizado) y enriquecimiento con volumen ballena + historial de toques.
// El perfil es el mismo para todos los usuarios y solo cambia con velas nuevas,
// así que se cachea en memoria por combinación de parámetros.
const cacheNiveles = new Map(); // clave de params → { ts, data }
const TTL_NIVELES_MS = 5 * 60 * 1000;

// Cuenta visitas del precio a la zona [desde, hasta) sobre velas 15m: un "toque"
// arranca cuando el rango de la vela intersecta la zona viniendo de afuera; la
// visita termina cuando un cierre queda fuera. Si sale por el mismo lado por el
// que entró es un rebote (la zona actuó); si la atraviesa, no. Para que las
// oscilaciones de un rango no cuenten cada una como toque, se exige que el
// precio haya pasado sepMin velas (8×15m = 2h) sin tocar la zona antes de que
// el contacto cuente como visita nueva.
function contarToquesZona(velas, desde, hasta, sepMin = 8) {
    let toques = 0, rebotes = 0, ultimoToque = null;
    let enVisita = false, lado = null, ladoEntrada = null;
    let fuera = Infinity;
    for (const v of velas) {
        const high = v[2], low = v[3], close = v[4];
        const toca = low < hasta && high > desde;
        if (!enVisita && toca && fuera >= sepMin) {
            enVisita = true;
            ladoEntrada = lado;
            toques++;
            ultimoToque = v[0];
        }
        if (enVisita && (close >= hasta || close < desde)) {
            const ladoSalida = close >= hasta ? 'arriba' : 'abajo';
            if (ladoEntrada && ladoSalida === ladoEntrada) rebotes++;
            enVisita = false;
        }
        fuera = toca ? 0 : fuera + 1;
        if (close >= hasta) lado = 'arriba';
        else if (close < desde) lado = 'abajo';
    }
    return { toques, rebotes, ultimoToque };
}

async function calcularNiveles({ bucket, dias, tau, umbral, maxZonas }) {
    const ahora = Date.now();
    const desde = ahora - dias * 86400000;

    const [perfilR, ballenasR, velas15m] = await Promise.all([
        // 1) Volumen por bucket de precio. Cada vela 1m aporta todo su volumen al
        //    bucket de su precio típico (H+L+C)/3 — con velas de 1m el rango es
        //    menor que el bucket, así que el error es despreciable.
        pool.query(
            `SELECT (FLOOR(((high + low + close) / 3) / $2) * $2)::bigint AS nivel,
                    SUM(volume)         AS vol_total,
                    SUM(taker_buy_base) AS vol_compra,
                    SUM(volume * EXP(-(($3::bigint - open_time) / 86400000.0) / $4)) AS vol_pond
             FROM klines_1m
             WHERE open_time >= $1::bigint AND exchange = $5
             GROUP BY nivel ORDER BY nivel ASC`,
            [desde, bucket, ahora, tau, exch.name]
        ),
        // 2) Volumen ballena por bucket en la misma ventana.
        pool.query(
            `SELECT (FLOOR(precio / $2) * $2)::bigint AS nivel,
                    SUM(CASE WHEN es_venta = false THEN cantidad ELSE 0 END) AS compras,
                    SUM(CASE WHEN es_venta = true  THEN cantidad ELSE 0 END) AS ventas
             FROM ballenas
             WHERE fecha >= to_timestamp($1 / 1000.0) AND exchange = $3
             GROUP BY nivel`,
            [desde, bucket, exch.name]
        ),
        // 3) Velas 15m para contar toques/rebotes de cada zona y el precio actual.
        fetchKlinesDesdeBD('15m', dias),
    ]);

    const buckets = perfilR.rows.map(r => ({
        nivel: Number(r.nivel),
        volTotal: Number(r.vol_total),
        volCompra: Number(r.vol_compra),
        volPond: Number(r.vol_pond),
    }));
    if (buckets.length < 5 || velas15m.length === 0) {
        return { precio: null, generado: ahora, niveles: [] };
    }
    const precio = velas15m[velas15m.length - 1][4];

    // Suavizado del perfil (media móvil de 3 buckets) para que el ruido no
    // fragmente un nodo real en varias zonas pegadas.
    const suave = buckets.map((b, i) => {
        const vecinos = [buckets[i - 1], b, buckets[i + 1]].filter(Boolean);
        return vecinos.reduce((s, x) => s + x.volPond, 0) / vecinos.length;
    });
    const mediana = [...suave].sort((a, b) => a - b)[Math.floor(suave.length / 2)];
    const corte = mediana * umbral;

    // Corridas: buckets CONTIGUOS en precio (no solo en el array) sobre el corte.
    const runs = [];
    let run = null;
    buckets.forEach((b, i) => {
        const alto = suave[i] >= corte;
        if (alto && run && b.nivel === buckets[run[run.length - 1]].nivel + bucket) {
            run.push(i);
        } else if (alto) {
            if (run) runs.push(run);
            run = [i];
        } else if (run) {
            runs.push(run);
            run = null;
        }
    });
    if (run) runs.push(run);
    if (runs.length === 0) return { precio, generado: ahora, niveles: [] };

    // Una corrida puede contener varios nodos pegados (típico alrededor del precio
    // actual, donde el decaimiento hace que casi todo supere el corte). Se divide
    // en los valles (<85% del pico vecino más bajo) entre picos del perfil suavizado.
    function dividirRunEnNodos(idxs) {
        if (idxs.length < 6) return [idxs];
        const picos = [];
        for (let i = 0; i < idxs.length; i++) {
            const v   = suave[idxs[i]];
            const izq = i === 0 ? -Infinity : suave[idxs[i - 1]];
            const der = i === idxs.length - 1 ? -Infinity : suave[idxs[i + 1]];
            if (v >= izq && v > der) picos.push(i); // "> der" evita doble pico en mesetas
        }
        if (picos.length <= 1) return [idxs];
        const cortes = [];
        for (let p = 0; p < picos.length - 1; p++) {
            let vMin = Infinity, iMin = -1;
            for (let i = picos[p] + 1; i < picos[p + 1]; i++) {
                if (suave[idxs[i]] < vMin) { vMin = suave[idxs[i]]; iMin = i; }
            }
            const techo = Math.min(suave[idxs[picos[p]]], suave[idxs[picos[p + 1]]]);
            if (iMin > 0 && vMin <= 0.85 * techo) cortes.push(iMin);
        }
        if (cortes.length === 0) return [idxs];
        const segs = [];
        let ini = 0;
        cortes.forEach(c => { segs.push(idxs.slice(ini, c)); ini = c; });
        segs.push(idxs.slice(ini));
        return segs.filter(s => s.length > 0);
    }

    // Tope duro de ancho: una "zona" de miles de dólares no es un nivel operable.
    // Si tras el corte por valles un segmento sigue ancho (perfil en joroba única,
    // sin valles marcados), se parte recursivamente por su valle interior más
    // profundo hasta quedar bajo ANCHO_MAX buckets.
    const ANCHO_MAX = 12;
    function dividirPorAncho(seg) {
        if (seg.length <= ANCHO_MAX) return [seg];
        let vMin = Infinity, iMin = -1;
        for (let i = 1; i < seg.length - 1; i++) {
            if (suave[seg[i]] < vMin) { vMin = suave[seg[i]]; iMin = i; }
        }
        return [...dividirPorAncho(seg.slice(0, iMin)), ...dividirPorAncho(seg.slice(iMin))];
    }

    const zonas = [];
    runs.forEach(r => dividirRunEnNodos(r).flatMap(dividirPorAncho).forEach(seg => {
        zonas.push({
            desde: buckets[seg[0]].nivel,
            hasta: buckets[seg[seg.length - 1]].nivel + bucket,
            buckets: seg.map(i => buckets[i]),
        });
    }));

    const ballenasPorNivel = new Map(ballenasR.rows.map(r => [Number(r.nivel), r]));
    const volPondTotal = buckets.reduce((s, b) => s + b.volPond, 0);

    const niveles = zonas.map(zona => {
        const volPond  = zona.buckets.reduce((s, b) => s + b.volPond, 0);
        const volTotal = zona.buckets.reduce((s, b) => s + b.volTotal, 0);
        const volCompra = zona.buckets.reduce((s, b) => s + b.volCompra, 0);
        const centro = zona.buckets.reduce((s, b) => s + (b.nivel + bucket / 2) * b.volPond, 0) / volPond;
        let ballenasCompra = 0, ballenasVenta = 0;
        for (let n = zona.desde; n < zona.hasta; n += bucket) {
            const w = ballenasPorNivel.get(n);
            if (w) { ballenasCompra += Number(w.compras); ballenasVenta += Number(w.ventas); }
        }
        const { toques, rebotes, ultimoToque } = contarToquesZona(velas15m, zona.desde, zona.hasta);
        const rol = precio >= zona.hasta ? 'soporte' : precio < zona.desde ? 'resistencia' : 'en_precio';
        return {
            centro: Math.round(centro),
            banda: [zona.desde, zona.hasta],
            volPond: Math.round(volPond),
            pctPerfil: Math.round(volPond / volPondTotal * 1000) / 10,
            deltaPct: volTotal > 0 ? Math.round(volCompra / volTotal * 100) : 50,
            ballenasCompra: Math.round(ballenasCompra * 10) / 10,
            ballenasVenta: Math.round(ballenasVenta * 10) / 10,
            toques, rebotes,
            ultimoToque,
            rol,
        };
    });

    // Score 0–10: peso del volumen (40%), ballenas alineadas al rol (25%),
    // historial de rebotes (20%), recencia del último toque (15%). El score
    // ballena combina dirección (fracción alineada al rol) con magnitud
    // (relativa a la zona con más volumen ballena, con sqrt para suavizar):
    // 30 BTC comprados sin ventas no valen lo mismo que 1500.
    const maxVolPond = Math.max(...niveles.map(n => n.volPond));
    const maxW = Math.max(...niveles.map(n => n.ballenasCompra + n.ballenasVenta), 1);
    niveles.forEach(n => {
        const volScore = 4 * (n.volPond / maxVolPond);
        const totalW = n.ballenasCompra + n.ballenasVenta;
        const fAlineada = totalW === 0 ? 0
            : n.rol === 'soporte'     ? n.ballenasCompra / totalW
            : n.rol === 'resistencia' ? n.ballenasVenta / totalW
            : 0.5;
        const whaleScore  = 2.5 * fAlineada * Math.sqrt(totalW / maxW);
        const reboteScore = 2 * Math.min(n.rebotes, 4) / 4;
        const recencia    = n.ultimoToque ? 1.5 * Math.exp(-((ahora - n.ultimoToque) / 86400000) / 14) : 0;
        n.score = Math.round((volScore + whaleScore + reboteScore + recencia) * 10) / 10;
    });

    // Supresión de no-máximos: dos niveles casi pegados no aportan información
    // distinta; se queda el de mayor score y se descarta todo centro a menos de
    // sepMin (≈0.4% del precio, mínimo 2 buckets).
    niveles.sort((a, b) => b.score - a.score);
    const sepMin = Math.max(2 * bucket, precio * 0.004);
    const elegidos = [];
    for (const n of niveles) {
        if (elegidos.length >= maxZonas) break;
        if (elegidos.every(e => Math.abs(e.centro - n.centro) >= sepMin)) elegidos.push(n);
    }
    return { precio, generado: ahora, niveles: elegidos };
}

app.get('/api/niveles', autenticar, async (req, res) => {
    const bucket   = [50, 100, 200, 500].includes(parseInt(req.query.bucket)) ? parseInt(req.query.bucket) : 100;
    const dias     = Math.min(Math.max(parseInt(req.query.dias) || 90, 7), 365);
    const tau      = Math.min(Math.max(parseFloat(req.query.tau) || 14, 1), 90);
    const umbral   = Math.min(Math.max(parseFloat(req.query.umbral) || 1.5, 1), 5);
    const maxZonas = Math.min(Math.max(parseInt(req.query.max) || 8, 1), 30);

    const clave = `${bucket}|${dias}|${tau}|${umbral}|${maxZonas}`;
    const cacheado = cacheNiveles.get(clave);
    if (cacheado && Date.now() - cacheado.ts < TTL_NIVELES_MS) return res.json(cacheado.data);

    try {
        const data = await calcularNiveles({ bucket, dias, tau, umbral, maxZonas });
        cacheNiveles.set(clave, { ts: Date.now(), data });
        res.json(data);
    } catch (e) {
        console.error('Error niveles:', e);
        res.status(500).json({ error: 'Error interno' });
    }
});


// ============================================================
// MOTOR DE BACKTEST
// ============================================================

// El motor (indicadores + runBacktest) vive en lib/backtest-core.js para que el
// optimizador lo corra sin levantar el server. Ver ese archivo para la implementación.
const {
    calcEMA, calcRSI, calcMACDArr, calcADX, calcDMI, calcATR, calcEMAangSlope, calcVWAP,
    agregarVelas1m, lookupHTF, calcCapitalEntrada, costoOperacion,
    runBacktest, normalizarParams,
} = require('./lib/backtest-core');
const { evaluateTW, levels: twLevels } = require('./lib/tw-live');

async function fetchKlinesBatch(interval, totalBars, ex = exch) {
    const perReq = 1000;
    const CHUNK = 20; // requests en paralelo por tanda
    const dur = { '1m': 60000, '5m': 300000, '15m': 900000, '1h': 3600000, '4h': 14400000, '1d': 86400000 }[interval] || 60000;
    const n = Math.ceil(totalBars / perReq);
    const now = Date.now();

    // Cuando se piden pocas velas (p.ej. el sync incremental: ~3 velas), no tiene
    // sentido pedir 1000 al exchange y descartar 997 por dedup. Acotamos el limit.
    const lim = Math.min(perReq, totalBars);

    // No silenciar fallos: un request fallido (p.ej. rate-limit) dejaría huecos de
    // velas que corrompen indicadores y omiten trades sin aviso. Reintentamos y, si
    // persiste, abortamos el backtest con un error claro en vez de correr con datos rotos.
    async function fetchPage(i, intento = 0) {
        try {
            return await ex.fetchKlines({ interval, limit: lim, endTime: i > 0 ? now - i * perReq * dur : undefined });
        } catch (e) {
            if (intento < 2) {
                await new Promise(res => setTimeout(res, 400 * (intento + 1)));
                return fetchPage(i, intento + 1);
            }
            throw new Error(`No se pudieron descargar las velas ${interval} de ${ex.name} (${e.message}). Probá con menos días o reintentá.`);
        }
    }

    const results = [];
    const paginas = Array.from({ length: n }, (_, i) => i);
    for (let i = 0; i < paginas.length; i += CHUNK) {
        const batch = paginas.slice(i, i + CHUNK).map(idx => fetchPage(idx));
        results.push(...await Promise.all(batch));
    }

    const seen = new Set();
    const all = [];
    results.flat().forEach(v => {
        // v[6] = closeTime. Descartamos la vela en curso (aún no cerrada) para no operar
        // sobre datos incompletos ni introducir look-ahead en el último bar.
        if (Array.isArray(v) && v[6] <= now && !seen.has(v[0])) { seen.add(v[0]); all.push(v); }
    });
    return all.sort((a, b) => a[0] - b[0]);
}

// ── Cache de velas en BD ───────────────────────────────────────────────────
// Guardamos solo 1m. fetchKlinesDesdeBD devuelve velas en EL MISMO formato array
// que Binance (índices: 0 openTime, 1 open, 2 high, 3 low, 4 close, 5 volume,
// 6 closeTime, 9 takerBuyBase) para que runBacktest sea agnóstico de la fuente.
const DIAS_CACHE_KLINES = 365;
const sincronizandoKlines = new Map(); // exchangeName -> bool, uno por cada exchange en ingesta

async function upsertKlines1m(velas, exchangeName = exch.name) {
    const CHUNK = 500; // 500 filas × 9 params ≈ 4500, bajo el límite de 65535 de PG
    let insertadas = 0;
    for (let i = 0; i < velas.length; i += CHUNK) {
        const slice = velas.slice(i, i + CHUNK);
        const placeholders = [];
        const params = [];
        slice.forEach((k, idx) => {
            const o = idx * 9;
            placeholders.push(`($${o+1},$${o+2},$${o+3},$${o+4},$${o+5},$${o+6},$${o+7},$${o+8},$${o+9})`);
            // k[9] puede venir null (BingX no trae taker_buy_base en klines — se completa
            // después acumulando el WS de trades, ver acumularDelta/flushDeltaAcumulado).
            params.push(
                Number(k[0]), parseFloat(k[1]), parseFloat(k[2]), parseFloat(k[3]),
                parseFloat(k[4]), parseFloat(k[5]), Number(k[6]),
                k[9] != null ? parseFloat(k[9]) : null, exchangeName
            );
        });
        const r = await pool.query(
            `INSERT INTO klines_1m (open_time, open, high, low, close, volume, close_time, taker_buy_base, exchange)
             VALUES ${placeholders.join(',')}
             ON CONFLICT (open_time, exchange) DO NOTHING`,
            params
        );
        insertadas += r.rowCount;
    }
    return insertadas;
}

// Mantiene la cache fresca del exchange `ex`. Si la tabla está vacía hace el backfill
// inicial de DIAS_CACHE_KLINES días; si no, trae solo las velas nuevas desde la última.
async function sincronizarKlines(ex) {
    if (sincronizandoKlines.get(ex.name)) return;
    sincronizandoKlines.set(ex.name, true);
    try {
        const r = await pool.query('SELECT MAX(open_time) AS ult FROM klines_1m WHERE exchange = $1', [ex.name]);
        const ult = r.rows[0].ult ? Number(r.rows[0].ult) : null;
        const now = Date.now();
        let faltan;
        if (!ult) {
            faltan = DIAS_CACHE_KLINES * 1440;
            console.log(`[Klines] BD vacía (${ex.name}): backfill inicial de ${DIAS_CACHE_KLINES} días (~${faltan} velas 1m). Puede tardar varios minutos…`);
        } else {
            faltan = Math.ceil((now - ult) / 60000) + 2; // +2 de solape para no perder velas
            if (faltan <= 2) { sincronizandoKlines.set(ex.name, false); return; } // nada nuevo cerrado
            faltan = Math.min(faltan, DIAS_CACHE_KLINES * 1440);
        }
        const velas = await fetchKlinesBatch('1m', faltan, ex);
        if (velas.length) {
            const nuevas = await upsertKlines1m(velas, ex.name);
            if (nuevas > 0) {
                const ultIso = new Date(Number(velas[velas.length - 1][0])).toISOString().slice(0, 16).replace('T', ' ');
                console.log(`[Klines] +${nuevas} velas 1m nuevas (${ex.name}, última: ${ultIso} UTC).`);
            }
        }
        // Descartamos velas más viejas que la ventana de cache para no crecer sin límite.
        await pool.query('DELETE FROM klines_1m WHERE open_time < $1 AND exchange = $2', [now - DIAS_CACHE_KLINES * 86400000, ex.name]);
    } catch (e) {
        console.error(`[Klines] Error al sincronizar (${ex.name}):`, e.message);
    } finally {
        sincronizandoKlines.set(ex.name, false);
    }
}

for (const ex of exchangesIngesta) {
    setInterval(() => sincronizarKlines(ex), 60000);
    // Arranque diferido: damos tiempo a que inicializarBaseDeDatos cree la tabla.
    setTimeout(() => sincronizarKlines(ex), 8000);
}

async function fetchKlinesDesdeBD(interval, days, ex = exch) {
    const desde = Date.now() - days * 86400000;
    if (interval === '1m') {
        const r = await pool.query(
            `SELECT open_time, open, high, low, close, volume, close_time, taker_buy_base
             FROM klines_1m WHERE open_time >= $1::bigint AND exchange = $2 ORDER BY open_time ASC`,
            [desde, ex.name]
        );
        // taker_buy_base NULL (velas BingX sin delta acumulado) se propaga como null, NO como 0:
        // con 0 el delta calculado sería -volumen ("todo ventas"), un dato ficticio. Los
        // consumidores (gráfico, filtros de delta/CVD) tratan null como "sin dato" / aporte 0.
        return r.rows.map(f => [
            Number(f.open_time), Number(f.open), Number(f.high), Number(f.low),
            Number(f.close), Number(f.volume), Number(f.close_time), 0, 0,
            f.taker_buy_base == null ? null : Number(f.taker_buy_base)
        ]);
    }
    // Derivamos 5m / 15m agregando las velas de 1m por bucket temporal.
    const bucket = interval === '15m' ? 900000 : 300000;
    // Descartamos el bucket EN CURSO: aquel cuyo período aún no terminó ((b+1)*bucket > now).
    // Sus velas 1m están incompletas, así que su OHLC/indicadores son parciales y cambian cada
    // minuto. Incluirlo hacía que un backtest abriera trades sobre datos no finales que
    // desaparecían (o cerraban en un SL fantasma) al re-correrlo un minuto después.
    const r = await pool.query(
        `SELECT b * $2::bigint AS open_time,
                (array_agg(open  ORDER BY open_time ASC ))[1] AS open,
                MAX(high) AS high,
                MIN(low)  AS low,
                (array_agg(close ORDER BY open_time DESC))[1] AS close,
                SUM(volume) AS volume,
                MAX(close_time) AS close_time,
                SUM(taker_buy_base) AS taker_buy_base
         FROM (SELECT open_time, open_time / $2::bigint AS b, open, high, low, close, volume, close_time, taker_buy_base
               FROM klines_1m WHERE open_time >= $1::bigint AND exchange = $4) t
         GROUP BY b
         HAVING (b + 1) * $2::bigint <= $3::bigint
         ORDER BY b ASC`,
        [desde, bucket, Date.now(), ex.name]
    );
    // SUM(taker_buy_base) es NULL si TODAS las velas 1m del bucket están sin delta → null.
    return r.rows.map(f => [
        Number(f.open_time), Number(f.open), Number(f.high), Number(f.low),
        Number(f.close), Number(f.volume), Number(f.close_time), 0, 0,
        f.taker_buy_base == null ? null : Number(f.taker_buy_base)
    ]);
}


// Completa taker_buy_base (índice 9) en velas 1m traídas por REST de un exchange que no lo
// provee en sus klines (BingX): primero desde klines_1m en BD (delta ya acumulado por el WS
// de trades) y, para los minutos aún no volcados por el flush de 60s (típicamente la vela
// recién cerrada), desde el acumulador en memoria. Sin esto, los filtros de delta/CVD de las
// señales en vivo recibirían null → NaN y bloquearían silenciosamente todas las entradas.
// Las velas que igual queden sin dato permanecen en null (aporte 0 en los cálculos).
async function completarDeltaFaltante(bars1m, ex) {
    if (!ex.necesitaAcumularDelta || !Array.isArray(bars1m) || !bars1m.length) return bars1m;
    try {
        const r = await pool.query(
            `SELECT open_time, taker_buy_base FROM klines_1m
             WHERE exchange = $1 AND open_time >= $2::bigint AND taker_buy_base IS NOT NULL`,
            [ex.name, Number(bars1m[0][0])]
        );
        const porTiempo = new Map(r.rows.map(f => [Number(f.open_time), Number(f.taker_buy_base)]));
        const acumLive = acumuladoresDelta.get(ex.name);
        for (const b of bars1m) {
            if (b[9] != null) continue;
            const bd = porTiempo.get(Number(b[0]));
            if (bd != null) { b[9] = bd; continue; }
            const acc = acumLive && acumLive.get(Math.floor(Number(b[0]) / 60000) * 60);
            if (acc) b[9] = acc.buy;
        }
    } catch (e) {
        console.error(`[Delta ${ex.name}] No se pudo completar taker_buy_base desde BD:`, e.message);
    }
    return bars1m;
}



// ── Auto-Trading Loop ─────────────────────────────────────────
const N8N_WEBHOOK_URL    = process.env.N8N_WEBHOOK_URL;
const BINANCE_API_KEY    = process.env.Clave_API_Binance;
const BINANCE_SECRET     = process.env.Clave_secreta_Binance;
// Por defecto testnet (plata virtual). Para operar en real, definir en el entorno
// BINANCE_BASE=https://fapi.binance.com (y usar claves API de la cuenta real).
const BINANCE_BASE       = process.env.BINANCE_BASE || 'https://testnet.binancefuture.com';
// Testnet y real de Binance son mercados distintos con precios distintos (el WS de testnet
// tiene su propio libro, poco líquido, que puede divergir del real). BingX en cambio comparte
// el MISMO precio de mercado entre su cuenta demo (VST) y real — el fondo virtual opera sobre
// el libro real, solo cambia el balance — así que a BingX le alcanza una sola clave de precio.
// Mantenemos un feed por mercado y nunca evaluamos los stops de una cuenta con el precio de otro.
const WS_PRECIO_BINANCE_POR_ENTORNO = {
    testnet: 'wss://stream.binancefuture.com/ws/btcusdt@aggTrade',
    // /market/ws: la ruta vieja /ws de fstream quedó muda (ver lib/exchanges/binance.js).
    real:    'wss://fstream.binance.com/market/ws/btcusdt@aggTrade',
};

// Estado de sub-posiciones activas POR CUENTA (uid → array). El exchange netea las
// posiciones de un símbolo dentro de cada cuenta, así que cada sub-posición vive en memoria
// y se cierra con una orden reduceOnly PARCIAL, replicando el pyramiding del backtest.
const posicionesPorCuenta = new Map(); // uid -> [{ id, lado, qty, entry, tp, sl, entryTs, stopType, tpOrderId, slOrderId }]
const ctxActivos          = new Map(); // uid -> { uid, apiKey, secret, base, marginType, exchange } (claves descifradas en memoria)
const ultimoPrecioPorMercado = {}; // clave de mercado (ver mercadoDeCtx) -> último precio del WS de futuros

// Exchange del que salen los DATOS de una cuenta (klines, ballenas, delta, feed de precio).
// Puede diferir del de ejecución: ver la migración de exchange_datos.
function exchangeDatosDeCtx(ctx) { return ctx.exchangeDatos || ctx.exchange || 'binance'; }
// ¿La cuenta opera "cruzada" (decide con datos de un exchange y ejecuta en otro)?
function esEjecucionCruzada(ctx) { return exchangeDatosDeCtx(ctx) !== (ctx.exchange || 'binance'); }

// Clave de mercado de una cuenta: la del exchange de DATOS, porque es ese feed el que dispara
// el TP/SL/BE por tick. Para Binance distingue testnet/real (precios distintos); para BingX es
// única (demo y real comparten precio de mercado). El desdoble testnet solo aplica cuando los
// datos son del mismo Binance donde se ejecuta: si una cuenta BingX mira datos de Binance,
// ctx.base es la URL de BingX y mirarla daría siempre 'real' por accidente, no por criterio.
function mercadoDeCtx(ctx) {
    const datos = exchangeDatosDeCtx(ctx);
    if (datos !== 'binance') return datos;
    if ((ctx.exchange || 'binance') !== 'binance') return 'binance:real'; // datos públicos de Binance real
    return String(ctx.base).includes('testnet') ? 'binance:testnet' : 'binance:real';
}
// Último precio de futuros del mercado en el que opera la cuenta.
function precioDeCtx(ctx) { return ultimoPrecioPorMercado[mercadoDeCtx(ctx)] ?? null; }

// Precio de referencia para acciones puntuales (ej. la prueba manual del modal): usa el
// caché del WS si está disponible (rápido), y si no cae a un fetch REST público del propio
// adapter — cubre el caso de un feed WS que conecta pero nunca entrega ticks (ver Binance
// real, IP de hosting) sin dejar la acción bloqueada indefinidamente.
async function precioLiveDeCtx(ctx) {
    const cache = precioDeCtx(ctx);
    if (cache) return cache;
    const getPrice = tradeDe(ctx).getPrice;
    if (!getPrice) return null;
    try { return await getPrice(ctx); } catch (_) { return null; }
}

// Precio del exchange donde se EJECUTA (no el de datos). Para acciones que se miden contra el
// libro real —la prueba manual del modal, que coloca TP/SL a un % del precio— usar el precio
// del exchange de datos dejaría los niveles corridos por el basis entre venues.
async function precioEjecucionDeCtx(ctx) {
    if (!esEjecucionCruzada(ctx)) return precioLiveDeCtx(ctx);
    const getPrice = tradeDe(ctx).getPrice;
    if (getPrice) {
        try { const p = await getPrice(ctx); if (p) return p; } catch (_) {}
    }
    return precioLiveDeCtx(ctx); // último recurso: mejor un precio aproximado que ninguno
}

function posDe(uid) {
    let arr = posicionesPorCuenta.get(uid);
    if (!arr) { arr = []; posicionesPorCuenta.set(uid, arr); }
    return arr;
}

// Contexto de una cuenta (claves descifradas) a partir de su fila de cuentas_trading.
function ctxDeCuenta(row) {
    const exchange = row.exchange || 'binance';
    return {
        uid:        row.usuario_id,
        apiKey:     row.api_key,
        secret:     descifrarSecreto(row.api_secret_cifrado),
        base:       row.base_url || getExchange(exchange).trade.baseDemo,
        marginType: (row.margin_type || 'ISOLATED').toUpperCase(),
        exchange,
        // De dónde salen los datos de decisión. NULL en BD = el mismo de ejecución.
        exchangeDatos: row.exchange_datos || exchange,
    };
}

// Mantiene las columnas posicion_* (posición NETA de la cuenta) para mostrar estado en la UI.
async function sincronizarPosicionBD(uid) {
    const arr = posDe(uid);
    if (arr.length === 0) {
        await pool.query(
            `UPDATE cuentas_trading
             SET posicion_lado=NULL, posicion_qty=NULL, posicion_entry=NULL, posicion_tp=NULL, posicion_sl=NULL
             WHERE usuario_id=$1`, [uid]
        );
        return;
    }
    const qty   = arr.reduce((s, p) => s + p.qty, 0);
    const entry = arr.reduce((s, p) => s + p.entry * p.qty, 0) / (qty || 1);
    await pool.query(
        `UPDATE cuentas_trading
         SET posicion_lado=$1, posicion_qty=$2, posicion_entry=$3, posicion_tp=$4, posicion_sl=$5
         WHERE usuario_id=$6`,
        [arr[0].lado, qty, entry, arr[0].tp, arr[0].sl, uid]
    );
}

// A partir de acá, toda la ejecución despacha al adapter del broker de CADA cuenta
// (ctx.exchange) en vez de asumir Binance — así una cuenta BingX y una Binance pueden
// coexistir, cada una hablando con su propio exchange.
function tradeDe(ctx) { return getExchange(ctx.exchange || 'binance').trade; }

async function colocarOrdenEntrada(ctx, lado, qty) { return tradeDe(ctx).placeEntryOrder(ctx, { lado, qty }); }
async function colocarOrdenCierre(ctx, lado, qty)  { return tradeDe(ctx).placeCloseOrder(ctx, { lado, qty }); }
async function colocarOrdenStop(ctx, lado, qty, stopPrice, tipo) {
    return tradeDe(ctx).placeStopOrder(ctx, { lado, qty, stopPrice, tipo });
}

// Cancela una orden de protección por su id (algoId en Binance, orderId en BingX).
async function cancelarOrden(ctx, orderId) {
    if (!orderId) return;
    try { await tradeDe(ctx).cancelOrder(ctx, orderId); }
    catch (e) { console.error(`[AutoTrading] Error cancelando orden ${orderId}: ${e.message}`); }
}

// Barrido: cancela todas las órdenes abiertas del símbolo (al quedar plano / reconciliar).
async function cancelarTodasLasOrdenes(ctx) {
    try { await tradeDe(ctx).cancelAllOrders(ctx); }
    catch (e) { console.error(`[AutoTrading] Error cancelando todas las órdenes: ${e.message}`); }
}

// Colchón que se aplica a las órdenes de protección cuando la cuenta opera cruzada (decide
// con datos de un exchange y ejecuta en otro). Sin él, el exchange de ejecución dispara sus
// TP/SL con SU precio y le gana de mano al server, que decide con el precio del exchange de
// datos: bastan unos pocos dólares de basis entre venues para cerrar una operación que en el
// backtest seguía viva. Con el colchón, esas órdenes quedan como red ante caída del server
// (que es para lo único que existen) y la decisión fina la toma siempre el server.
const BUFFER_PROTECCION_CRUZADA = 0.25; // %

// Corre el nivel de una orden de protección en la dirección que la vuelve MENOS sensible:
// el TP se aleja (long arriba / short abajo) y el SL también (long abajo / short arriba).
function nivelProteccionExchange(ctx, lado, nivel, tipo) {
    if (!esEjecucionCruzada(ctx)) return nivel;
    const b = BUFFER_PROTECCION_CRUZADA / 100;
    const haciaArriba = tipo === 'tp' ? lado === 'long' : lado !== 'long';
    return nivel * (haciaArriba ? 1 + b : 1 - b);
}

// Coloca en el exchange las órdenes de protección de una sub-posición recién abierta.
// El TP siempre es un nivel fijo; el SL solo se coloca si el stop es por Porcentaje
// (los stops por Ruptura EMA / Tiempo no son niveles de precio y los gestiona el server).
// Sirven de red de seguridad: si el server se cae, el exchange igual cierra la posición.
// IDEMPOTENTE: solo intenta la(s) pata(s) que todavía falten (sub.tpOrderId/slOrderId ya
// puestos se respetan) — así se puede reintentar sin riesgo de duplicar una orden ya viva.
// Necesario porque las dos patas se piden por separado: si una falla (timeout, rate limit)
// y la otra no, un reintento ciego duplicaría la que sí prendió.
async function colocarProteccionExchange(ctx, sub) {
    const estado = { tp: null, sl: null }; // null = no intentada; {ok,msg} si se intentó
    try {
        if (sub.tp && !sub.tpOrderId) {
            const nivel = nivelProteccionExchange(ctx, sub.lado, sub.tp, 'tp');
            const r = await colocarOrdenStop(ctx, sub.lado, sub.qty, nivel, 'TAKE_PROFIT_MARKET');
            if (r.ok && r.orderId) sub.tpOrderId = r.orderId;
            estado.tp = { ok: r.ok, msg: r.body?.msg, code: r.body?.code };
        }
        if (['Porcentaje', 'TW'].includes(sub.stopType ?? 'Porcentaje') && sub.sl && !sub.slOrderId) {
            const nivel = nivelProteccionExchange(ctx, sub.lado, sub.sl, 'sl');
            const r = await colocarOrdenStop(ctx, sub.lado, sub.qty, nivel, 'STOP_MARKET');
            if (r.ok && r.orderId) sub.slOrderId = r.orderId;
            estado.sl = { ok: r.ok, msg: r.body?.msg, code: r.body?.code };
        }
        await pool.query(
            `UPDATE auto_trading_entradas SET tp_order_id=$1, sl_order_id=$2 WHERE id=$3`,
            [sub.tpOrderId || null, sub.slOrderId || null, sub.id]
        );
    } catch (e) {
        console.error(`[AutoTrading] Error colocando protección exchange #${sub.id}: ${e.message}`);
    }
    return estado;
}

// Cierra UNA sub-posición de la cuenta `ctx`. El llamador ya debe haberla removido del
// array de la cuenta (síncrono, antes de awaits) para evitar dobles cierres por ticks.
async function cerrarSubPosicion(ctx, pos, razon, precio) {
    const arr = posDe(ctx.uid);
    console.log(`[AutoTrading u${ctx.uid}] ${razon} sub-pos #${pos.id} ${pos.lado.toUpperCase()} qty ${pos.qty} @ $${precio.toFixed(1)}`);
    const ahoraMs = Date.now();
    await pool.query(
        `UPDATE auto_trading_entradas SET estado='cerrada', precio_cierre=$1, razon_cierre=$2, ts_cierre=$3 WHERE id=$4`,
        [precio, razon, ahoraMs, pos.id]
    );
    await pool.query(`UPDATE cuentas_trading SET ultima_cierre_ts=$1 WHERE usuario_id=$2`, [ahoraMs, ctx.uid]);
    // Al quedar plana, resetear la última señal para poder re-entrar en la próxima señal.
    if (arr.length === 0) {
        await pool.query(`UPDATE cuentas_trading SET ultima_senal=NULL WHERE usuario_id=$1`, [ctx.uid]);
    }
    await sincronizarPosicionBD(ctx.uid);
    // Cancelar las órdenes de protección de esta sub-posición ANTES del cierre a mercado,
    // para no dejar stops huérfanos. Si una ya se ejecutó, el cancel falla silenciosamente.
    await cancelarOrden(ctx, pos.tpOrderId);
    await cancelarOrden(ctx, pos.slOrderId);

    // Cuánto cerrar realmente. Si el TP/SL de esta sub-posición YA se ejecutó en el exchange,
    // mandar igual el cierre a mercado por pos.qty se come la posición de OTRA sub-posición
    // viva: reduceOnly solo impide agrandar el neto, no sabe nada de nuestro libro. Por eso se
    // cierra el excedente real sobre lo que las otras sub-posiciones deben conservar.
    // `arr` ya no contiene a `pos` (el llamador la saca antes de cualquier await).
    const reservado = arr.reduce((s, p) => s + p.qty, 0);
    let qtyCierre = pos.qty;
    try {
        const amt = Math.abs(await obtenerPosicionExchange(ctx));
        const step = tradeDe(ctx).qtyStep;
        const dec  = (String(step).split('.')[1] || '').length;
        qtyCierre = Number(Math.min(pos.qty, Math.max(0, amt - reservado)).toFixed(dec));
        if (qtyCierre < step) qtyCierre = 0; // el exchange ya la cerró (o no queda nada que cerrar)
    } catch (e) {
        // Sin lectura de posición no podemos afinar: cerrar pos.qty es preferible a dejarla abierta.
        console.error(`[AutoTrading u${ctx.uid}] No se pudo leer la posición para dimensionar el cierre #${pos.id}: ${e.message}`);
    }

    if (qtyCierre <= 0) {
        console.log(`[AutoTrading u${ctx.uid}] Cierre #${pos.id} ya ejecutado en el exchange — no se manda orden (reservado para otras sub-pos: ${reservado}).`);
    } else {
        if (qtyCierre < pos.qty) {
            console.warn(`[AutoTrading u${ctx.uid}] Cierre #${pos.id} parcial: ${qtyCierre} de ${pos.qty} (el resto ya lo cerró el exchange).`);
        }
        const rClose = await colocarOrdenCierre(ctx, pos.lado, qtyCierre);
        // Corregir precio_cierre con el fill real si la orden de cierre se ejecutó.
        if (rClose.ok && rClose.body?.avgPrice) {
            const fillClose = parseFloat(rClose.body.avgPrice);
            if (fillClose > 0) await pool.query(`UPDATE auto_trading_entradas SET precio_cierre=$1 WHERE id=$2`, [fillClose, pos.id]);
        }
    }
    // Barrido final al quedar plana: limpia cualquier stop residual del exchange.
    if (arr.length === 0) await cancelarTodasLasOrdenes(ctx);
}

// TP/SL por tick para TODAS las cuentas con posiciones. El SL fijo por tick aplica a stop
// por Porcentaje y a cualquier sub-posición con breakeven ya disparado (el BE es un nivel
// duro aunque el stop base sea Ruptura EMA, igual que en el backtest); el stop por Ruptura
// EMA sin BE sigue siendo dinámico (lo gestiona el ciclo de 1 min).
async function chequearSalida(precio, mercado) {
    ultimoPrecioPorMercado[mercado] = precio;
    for (const [uid, arr] of posicionesPorCuenta) {
        if (!arr.length) continue;
        const ctx = ctxActivos.get(uid);
        if (!ctx) continue; // sin claves en memoria no podemos cerrar; el exchange igual tiene el TP/SL
        if (mercadoDeCtx(ctx) !== mercado) continue; // este feed es de otro mercado: no aplica

        // Aislado por cuenta: un error cerrando/moviendo BE de UNA cuenta (timeout de red,
        // rechazo del exchange, etc.) no debe frenar el chequeo de las cuentas siguientes en
        // este mismo tick. Sin este try/catch, una excepción acá abortaba todo el for-of y
        // dejaba a las cuentas posteriores en el orden del Map (las más nuevas, insertadas
        // último) sin evaluar TP/SL/BE hasta el próximo tick — que podía tardar en volver a
        // fallar del mismo modo, dejándolas efectivamente sin monitoreo en vivo por horas.
        try {
            const aCerrar = [], aMoverBE = [];
            for (let i = arr.length - 1; i >= 0; i--) {
                const pos = arr[i];
                const golpeTP   = pos.lado === 'long' ? precio >= pos.tp : precio <= pos.tp;
                const slPorTick = ['Porcentaje', 'TW'].includes(pos.stopType ?? 'Porcentaje') || pos.beAplicado;
                const golpeSL   = slPorTick && pos.sl != null && (pos.lado === 'long' ? precio <= pos.sl : precio >= pos.sl);
                if (golpeTP || golpeSL) {
                    arr.splice(i, 1); // remover síncronamente antes de awaits
                    aCerrar.push({ pos, razon: golpeTP ? 'TP' : (pos.stagedLevel > 0 ? 'PROT' : pos.beAplicado ? 'BE' : 'SL') });
                    continue;
                }
                // Disparo del breakeven: si el precio avanzó el trigger a favor, mover el stop a
                // entrada ± offset. Igual que en el backtest ("rige desde la próxima vela"), el
                // nuevo nivel se evalúa recién en los PRÓXIMOS ticks, nunca en el que lo disparó.
                // beAplicado se marca síncrono antes de cualquier await para no re-disparar.
                if (pos.beTrigger != null && !pos.beAplicado) {
                    // Referencia en el espacio del feed que estamos evaluando (ver entryRef): con
                    // ejecución cruzada NO es el fill del exchange, sino el precio de la señal.
                    const ref = pos.entryRef ?? pos.entry;
                    const disparo = pos.lado === 'long'
                        ? precio >= ref * (1 + pos.beTrigger / 100)
                        : precio <= ref * (1 - pos.beTrigger / 100);
                    if (disparo) {
                        pos.beAplicado = true;
                        pos.sl = pos.lado === 'long'
                            ? ref * (1 + pos.beOffset / 100)
                            : ref * (1 - pos.beOffset / 100);
                        aMoverBE.push(pos);
                    }
                }
            }
            for (const { pos, razon } of aCerrar) await cerrarSubPosicion(ctx, pos, razon, precio);
            for (const pos of aMoverBE) await aplicarBreakevenExchange(ctx, pos);
        } catch (e) {
            console.error(`[AutoTrading u${uid}] Error chequeando salida por tick:`, e.message);
        }
    }
}

// Persiste el breakeven recién disparado y reubica la orden de protección en el exchange:
// primero coloca el stop NUEVO en entrada ± offset y recién si fue aceptado cancela el viejo
// (si el orden fuera al revés y el server se cayera en el medio, la posición quedaría sin
// red). Si el nuevo falla, se conserva el stop original: el nivel BE lo sigue aplicando el
// tick del server igual que en el backtest.
async function aplicarBreakevenExchange(ctx, pos) {
    console.log(`[AutoTrading u${ctx.uid}] 🟦 Breakeven sub-pos #${pos.id} ${pos.lado.toUpperCase()} — stop movido a $${pos.sl.toFixed(1)} (entrada $${pos.entry.toFixed(1)})`);
    try {
        await pool.query(
            `UPDATE auto_trading_entradas SET precio_sl=$1, be_aplicado=true WHERE id=$2`,
            [pos.sl, pos.id]
        );
        await sincronizarPosicionBD(ctx.uid);
    } catch (e) { console.error(`[AutoTrading u${ctx.uid}] Error persistiendo breakeven #${pos.id}:`, e.message); }
    try {
        const nivel = nivelProteccionExchange(ctx, pos.lado, pos.sl, 'sl');
        const r = await colocarOrdenStop(ctx, pos.lado, pos.qty, nivel, 'STOP_MARKET');
        if (r.ok && r.orderId) {
            const viejo = pos.slOrderId;
            pos.slOrderId = r.orderId;
            await pool.query(`UPDATE auto_trading_entradas SET sl_order_id=$1 WHERE id=$2`, [r.orderId, pos.id]);
            if (viejo) await cancelarOrden(ctx, viejo);
        } else {
            console.warn(`[AutoTrading u${ctx.uid}] ⚠️ No se pudo colocar el stop de breakeven #${pos.id} en el exchange — se conserva el stop original como red y el BE lo aplica el server por tick.`);
        }
    } catch (e) { console.error(`[AutoTrading u${ctx.uid}] Error moviendo stop de breakeven #${pos.id}:`, e.message); }
}

// Persiste y coloca primero el nuevo stop escalonado; recién después cancela el anterior.
// Si el exchange rechaza el reemplazo, el stop previo queda como red y el server conserva
// el nivel nuevo para aplicarlo por tick.
async function aplicarProteccionEscalonadaExchange(ctx, pos) {
    console.log(`[AutoTrading u${ctx.uid}] Protección escalonada #${pos.id} nivel ${pos.stagedLevel} — stop $${pos.sl.toFixed(1)}`);
    try {
        await pool.query(`UPDATE auto_trading_entradas SET precio_sl=$1, staged_level=$2 WHERE id=$3`,
            [pos.sl, pos.stagedLevel, pos.id]);
        await sincronizarPosicionBD(ctx.uid);
    } catch (e) { console.error(`[AutoTrading u${ctx.uid}] Error persistiendo protección escalonada #${pos.id}:`, e.message); }
    try {
        const nivel = nivelProteccionExchange(ctx, pos.lado, pos.sl, 'sl');
        const r = await colocarOrdenStop(ctx, pos.lado, pos.qty, nivel, 'STOP_MARKET');
        if (r.ok && r.orderId) {
            const viejo = pos.slOrderId;
            pos.slOrderId = r.orderId;
            await pool.query(`UPDATE auto_trading_entradas SET sl_order_id=$1 WHERE id=$2`, [r.orderId, pos.id]);
            if (viejo) await cancelarOrden(ctx, viejo);
        } else {
            console.warn(`[AutoTrading u${ctx.uid}] No se pudo reemplazar el stop escalonado #${pos.id}; se conserva la orden anterior.`);
        }
    } catch (e) { console.error(`[AutoTrading u${ctx.uid}] Error moviendo stop escalonado #${pos.id}:`, e.message); }
}

// Cada ciclo (1 min): salida por tiempo máximo y stop EMA dinámico, por sub-posición de la
// cuenta `ctx`. Usa los klines 1m compartidos del ciclo. Replica el backtest al cierre de vela.
async function gestionarPosicionAbierta(ctx, p, velas) {
    const { bars1m, bars5m, bars15m, bars1h, bars4h, bars1d } = velas;
    const arr = posDe(ctx.uid);
    if (arr.length === 0) return;
    const ahora = Date.now();

    const barsPorTf_live = { '5m': bars5m, '15m': bars15m, '1h': bars1h, '4h': bars4h, '1d': bars1d };

    const stopEMA = (p.stopType === 'Ruptura EMA' || p.stopType === 'Ruptura EMA 200' || p.stopType === 'Ruptura EMA 500');
    let precioActual = precioDeCtx(ctx), stopEmaVals = [];
    if (stopEMA && bars1m && bars1m.length >= 510) {
        const c1m_live = bars1m.map(b => parseFloat(b[4]));
        const last = bars1m.length - 1;
        precioActual = c1m_live[last];
        const tsClose_live = parseInt(bars1m[last][6]);
        const stopCfgs_live = (Array.isArray(p.stopEMAs) && p.stopEMAs.length)
            ? p.stopEMAs
            : p.stopType === 'Ruptura EMA 200' ? [{ period:200, tf:'1m' }]
            : p.stopType === 'Ruptura EMA 500' ? [{ period:500, tf:'1m' }]
            : [{ period:200, tf:'1m' }, { period:500, tf:'1m' }];
        for (const { period, tf } of stopCfgs_live) {
            let val = null;
            if (tf === '1m') {
                val = calcEMA(c1m_live, period)[last];
            } else {
                const barsTf = barsPorTf_live[tf];
                if (barsTf && barsTf.length >= period) {
                    const vals = calcEMA(barsTf.map(b => parseFloat(b[4])), period);
                    const tsArr = barsTf.map(b => parseInt(b[6])).sort((a,b)=>a-b);
                    val = lookupHTF(tsArr, new Map(barsTf.map((b,i)=>[parseInt(b[6]),vals[i]])), tsClose_live);
                }
            }
            if (val != null) stopEmaVals.push(val);
        }
    }
    if (!precioActual && bars1m && bars1m.length) precioActual = parseFloat(bars1m[bars1m.length - 1][4]);
    if (!precioActual) return;

    const aCerrar = [];
    for (let i = arr.length - 1; i >= 0; i--) {
        const pos = arr[i];
        let razon = null;
        if (pos.entryTs && (pos.stopType === 'TW'
            ? pos.twMaxHoldMinutes > 0 && (ahora - pos.entryTs) / 60000 >= pos.twMaxHoldMinutes
            : p.useMaxTradeTime && (ahora - pos.entryTs) / 60000 >= (p.maxTradeMinutes ?? 15))) {
            razon = 'Tiempo';
        } else if (pos.stopType !== 'TW' && stopEMA && stopEmaVals.length) {
            const rompe = pos.lado === 'long'
                ? stopEmaVals.some(v => precioActual < v)
                : stopEmaVals.some(v => precioActual > v);
            if (rompe) razon = 'EMA';
        }
        if (razon) {
            arr.splice(i, 1);
            aCerrar.push({ pos, razon });
        }
    }
    for (const { pos, razon } of aCerrar) await cerrarSubPosicion(ctx, pos, razon, precioActual);

    // Ratchet al cierre de 1m, nunca dentro de la misma vela que dispara el nivel.
    const ultimaCerrada = [...(bars1m || [])].reverse().find(b => Number(b[6]) <= ahora);
    if (ultimaCerrada) {
        const high = Number(ultimaCerrada[2]), low = Number(ultimaCerrada[3]);
        const aMover = [];
        for (const pos of arr) {
            if (!Array.isArray(pos.stagedLevels) || !pos.stagedLevels.length) continue;
            if (Number(ultimaCerrada[6]) < pos.entryTs) continue;
            let nextLevel = pos.stagedLevel || 0;
            const ref = pos.entryRef ?? pos.entry;
            for (let k = 0; k < pos.stagedLevels.length; k++) {
                const lv = pos.stagedLevels[k];
                if (!lv?.on) continue;
                const reached = pos.lado === 'long'
                    ? high >= ref * (1 + lv.trig / 100)
                    : low <= ref * (1 - lv.trig / 100);
                if (reached) nextLevel = Math.max(nextLevel, k + 1);
            }
            if (nextLevel <= (pos.stagedLevel || 0)) continue;
            const offset = pos.stagedLevels[nextLevel - 1].stop;
            const candidate = ref * (1 + (pos.lado === 'long' ? 1 : -1) * offset / 100);
            const tighter = pos.lado === 'long' ? Math.max(pos.sl, candidate) : Math.min(pos.sl, candidate);
            pos.stagedLevel = nextLevel;
            if (tighter !== pos.sl) { pos.sl = tighter; aMover.push(pos); }
            else await pool.query(`UPDATE auto_trading_entradas SET staged_level=$1 WHERE id=$2`, [nextLevel, pos.id]);
        }
        for (const pos of aMover) await aplicarProteccionEscalonadaExchange(ctx, pos);
    }
}

// Devuelve el NOCIONAL (USDT) de la orden de entrada según el sizing de la estrategia, sobre
// el balance de la cuenta `ctx`. En el backtest posicionValor es el MARGEN; exposición = margen × palanca.
async function calcularNocionalEntrada(ctx, p, row) {
    const tipo    = p.posicionTipo  || 'porc_capital_actual';
    const valor   = p.posicionValor ?? 100;
    const palanca = (p.palancaActivo && p.palancaValor > 1) ? p.palancaValor : 1;

    let bal;
    try { bal = await balanceDeCuenta(ctx); }
    catch (e) { return { ok: false, motivo: 'no se pudo leer balance: ' + e.message }; }

    let margin;
    if (tipo === 'monto_fijo') {
        margin = valor;
    } else if (tipo === 'porc_capital_inicial') {
        // OJO: capital_inicial_ref=0 es un snapshot válido (cuenta sin fondos en ese momento),
        // no lo mismo que "todavía no se sacó el snapshot" (null/NaN). Con `|| bal.wallet` un 0
        // genuino caía silenciosamente al saldo actual, degenerando "% capital inicial" en
        // "% capital actual" sin aviso (ver caso u1: quedó operando así durante semanas).
        const ref = parseFloat(row.capital_inicial_ref);
        margin = (Number.isFinite(ref) ? ref : bal.wallet) * (valor / 100);
    } else {
        margin = bal.wallet * (valor / 100); // porc_capital_actual
    }

    if (!(margin > 0)) return { ok: false, motivo: 'monto calculado <= 0' };
    // availableBalance ya descuenta el margen de las sub-posiciones abiertas → cubre el
    // chequeo de no sobre-exponer el capital (equivalente a calcCapitalEntrada del backtest).
    if (margin > bal.disponible) return { ok: false, motivo: `margen ${margin.toFixed(2)} > disponible ${bal.disponible.toFixed(2)}` };

    return { ok: true, nocional: margin * palanca };
}

// Pérdidas consecutivas más recientes de la cuenta (para el tamaño adaptativo TW). Igual que
// el backtest: PnL neto de comisión < 0 suma, cualquier otra cosa corta la racha. Se ignoran
// los cierres sin precio registrado y los cierres inmediatos de seguridad (TW Riesgo/Protec),
// que no son resultado de la estrategia.
async function rachaPerdidasCuenta(uid, commissionPerc) {
    const r = await pool.query(
        `SELECT lado, precio_entrada, precio_cierre, razon_cierre FROM auto_trading_entradas
         WHERE (account_id = $1 OR (account_id IS NULL AND usuario_id = $1)) AND estado = 'cerrada'
         ORDER BY COALESCE(ts_cierre, ts) DESC LIMIT 50`, [uid]);
    const fee = (Number.isFinite(commissionPerc) ? commissionPerc : 0.04) / 100;
    let n = 0;
    for (const t of r.rows) {
        const e = parseFloat(t.precio_entrada), c = parseFloat(t.precio_cierre);
        if (!(e > 0) || !(c > 0) || t.razon_cierre === 'TW Riesgo' || t.razon_cierre === 'TW Protec') continue;
        const neto = (t.lado === 'long' ? c - e : e - c) - fee * (e + c);
        if (neto < 0) n++; else break;
    }
    return n;
}

// WebSocket de precio futuros para monitoreo TP/SL en tiempo real. Un monitor por entorno
// (testnet y real), porque cada mercado tiene su propio precio y sus propias cuentas.
const monitorConectando = new Set(); // entornos con una conexión en curso (evita doble-connect)

function iniciarMonitorPrecio(wsUrl, entorno) {
    if (monitorConectando.has(entorno)) return;
    monitorConectando.add(entorno);

    const ws = new WebSocket(wsUrl);
    registrarSaludWS(`precio-${entorno}`, ws);
    let primerTick = true; // diagnóstico: confirma en el log que el feed realmente entrega datos tras conectar

    ws.on('open', () => {
        monitorConectando.delete(entorno);
        console.log(`✅ Monitor de precio futuros (${entorno}) conectado.`);
    });

    ws.on('message', async (data) => {
        latidoWS(`precio-${entorno}`);
        try {
            const evento = JSON.parse(data);
            if (primerTick) { primerTick = false; console.log(`[Monitor precio ${entorno}] primer tick recibido: $${evento.p}`); }
            await chequearSalida(parseFloat(evento.p), entorno);
        } catch (e) {
            console.error(`Error en monitor de precio (${entorno}):`, e.message);
        }
    });

    ws.on('error', (err) => {
        console.error(`Error WebSocket precio (${entorno}):`, err.message);
        ws.terminate();
    });

    ws.on('close', () => {
        monitorConectando.delete(entorno);
        setTimeout(() => iniciarMonitorPrecio(wsUrl, entorno), 5000);
    });
}

// Fallback REST cuando el WS de precio de Binance queda mudo: se vio en producción que
// fstream.binance.com puede abrir el socket y no empujar un solo mensaje durante horas sin
// disparar 'error' ni 'close' (el watchdog lo detecta recién a los 3 min y ahí reconecta, pero
// el problema tiende a repetirse en loop) — mientras tanto el TP/SL/BE por tick de las cuentas
// Binance queda ciego. Sondea cada 15 s y, si el feed lleva más de UMBRAL_FALLBACK_MS sin un
// mensaje real del WS, pide el precio por REST y corre el mismo chequearSalida que correría
// con un tick del WS. No reemplaza al WS (el watchdog lo sigue matando/reconectando igual):
// solo tapa el hueco de protección mientras el WS está mudo.
const REST_PRECIO_BINANCE_POR_ENTORNO = {
    testnet: 'https://testnet.binancefuture.com/fapi/v1/ticker/price?symbol=BTCUSDT',
    real:    'https://fapi.binance.com/fapi/v1/ticker/price?symbol=BTCUSDT',
};
const UMBRAL_FALLBACK_MS = 30 * 1000;
// Un log por transición (entra/sale de fallback) en vez de uno por poll (cada 15s) — con el WS
// mudo por horas como se vio en producción, loguear cada poll inundaría el log sin aportar nada
// nuevo después del primero.
const fallbackActivoPorEntorno = {};

async function pollFallbackPrecioBinance(entorno) {
    const nombreFeed = `precio-binance:${entorno}`;
    const s = wsSalud.get(nombreFeed);
    if (s && Date.now() - s.ultimoMsg < UMBRAL_FALLBACK_MS) {
        if (fallbackActivoPorEntorno[entorno]) {
            fallbackActivoPorEntorno[entorno] = false;
            console.log(`[Fallback REST precio binance:${entorno}] WS recuperado — vuelve a mandar chequearSalida el monitor por WS.`);
        }
        return; // el WS está al día, no hace falta
    }
    if (!fallbackActivoPorEntorno[entorno]) {
        fallbackActivoPorEntorno[entorno] = true;
        const silencioSeg = s ? Math.round((Date.now() - s.ultimoMsg) / 1000) : null;
        console.warn(`[Fallback REST precio binance:${entorno}] WS mudo hace ${silencioSeg ?? '?'}s — arranca a chequear TP/SL/BE por REST cada 15s.`);
    }
    try {
        const r = await fetch(REST_PRECIO_BINANCE_POR_ENTORNO[entorno]);
        const body = await r.json();
        const precio = parseFloat(body.price);
        if (precio > 0) await chequearSalida(precio, `binance:${entorno}`);
        else console.error(`[Fallback REST precio binance:${entorno}] Respuesta inesperada:`, JSON.stringify(body).slice(0, 200));
    } catch (e) {
        console.error(`[Fallback REST precio binance:${entorno}] Error:`, e.message);
    }
}

// Monitor de precio para BingX: reutiliza el mismo feed de trades del adapter (gzip +
// ping/pong resueltos ahí) en vez de un WS plano — BingX no distingue demo/real en precio,
// así que hay una sola clave de mercado ('bingx') para todas las cuentas de ese exchange.
// IDEMPOTENTE: se puede pedir desde varios lugares (arranque, reconciliación, gestión de
// salidas) sin abrir conexiones duplicadas — necesario porque también debe correr cuando el
// exchange activo es OTRO pero quedan posiciones BingX vivas cuyo TP/SL se evalúa por tick.
let monitorBingXIniciado = false;
function iniciarMonitorPrecioBingX() {
    if (monitorBingXIniciado) return;
    monitorBingXIniciado = true;
    conectarMonitorPrecioBingX();
}
function conectarMonitorPrecioBingX() {
    const mercado = 'bingx';
    if (monitorConectando.has(mercado)) return;
    monitorConectando.add(mercado);
    // Adapter de BingX SIEMPRE (no `exch`): el monitor debe funcionar igual cuando el
    // exchange activo es Binance.
    const feed = getExchange('bingx').whaleFeeds.find(f => f.connect);
    if (!feed) { monitorConectando.delete(mercado); return; }

    const ws = feed.connect({
        onOpen: () => {
            monitorConectando.delete(mercado);
            console.log(`✅ Monitor de precio futuros (${mercado}) conectado.`);
        },
        onTrade: async (trade) => {
            latidoWS(`precio-${mercado}`);
            try { await chequearSalida(trade.price, mercado); }
            catch (e) { console.error(`Error en monitor de precio (${mercado}):`, e.message); }
        },
        onClose: () => {
            monitorConectando.delete(mercado);
            setTimeout(conectarMonitorPrecioBingX, 5000);
        },
        onError: (err) => {
            console.error(`Error WebSocket precio (${mercado}):`, err.message);
            try { ws.terminate(); } catch (_) {}
        },
    });
    registrarSaludWS(`precio-${mercado}`, ws);
}

// Log de estado al arrancar
setTimeout(() => {
    const modo = BINANCE_BASE.includes('testnet') ? '🧪 TESTNET (plata virtual)' : '🔴 REAL (plata de verdad)';
    console.log(`[AutoTrading] Entorno Binance (base por defecto): ${modo} — ${BINANCE_BASE}`);
    console.log(`[AutoTrading] ENCRYPTION_KEY: ${ENCRYPTION_KEY ? '✅ configurada' : '❌ FALTA — no se pueden guardar/usar claves de cuentas'}`);
    console.log(`[AutoTrading] N8N_WEBHOOK_URL: ${N8N_WEBHOOK_URL ? '✅ configurado (opcional)' : '➖ no configurado (opcional)'}`);
}, 3000);

// Setea el apalancamiento real del símbolo para la cuenta `ctx` (perfil de riesgo del backtest).
async function setBinanceLeverage(ctx, leverage) {
    return tradeDe(ctx).setLeverage(ctx, leverage);
}

// Asegura que la cuenta `ctx` esté en One-way (no Hedge) y con su margin type correctos.
async function asegurarConfiguracionCuenta(ctx) {
    return tradeDe(ctx).asegurarConfiguracionCuenta(ctx);
}

// Reconcilia el estado en memoria de una cuenta con el exchange. Si el exchange está plano
// pero el libro tiene sub-posiciones, las marca como cerradas (el exchange las cerró vía
// sus propias órdenes Algo mientras el server no lo detectaba). Se llama al arrancar y
// periódicamente para eliminar la "posición fantasma" sin depender del reinicio.
async function reconciliarCuenta(ctx) {
    const arr = posDe(ctx.uid);
    try {
        const amt = await obtenerPosicionExchange(ctx);
        if (!arr.length) {
            // Caso inverso: libro vacío pero el exchange tiene posición. Pasa si el server se cae
            // entre el fill de la entrada y el INSERT en BD (posición sin registrar NI protegida),
            // o si el usuario operó manualmente en la misma cuenta. No se cierra automáticamente
            // (podría ser una posición manual legítima): se avisa fuerte en cada pasada.
            if (Math.abs(amt) >= 1e-8) {
                console.warn(`[AutoTrading u${ctx.uid}] 🚨 POSICIÓN HUÉRFANA: el exchange tiene ${amt} BTC pero el libro está vacío. Puede ser una entrada del bot sin registrar (sin TP/SL de protección) o una posición manual — revisar y cerrar/registrar a mano.`);
            }
            return;
        }
        if (Math.abs(amt) < 1e-8) {
            console.warn(`[AutoTrading u${ctx.uid}] ⚠️ Reconciliación: exchange PLANO pero libro con ${arr.length} sub-pos — marcando como cerradas.`);
            const ahoraMs = Date.now();
            // Precio de cierre: se pide fresco por REST en vez de usar el caché del WS, que
            // puede tener horas de atraso si el feed estaba mudo (ver fallback REST de precio
            // más arriba) — sin esto quedaba precio_cierre NULL en cada cierre detectado por
            // reconciliación y no se podía saber el PnL real ni compararlo contra el backtest
            // (ver caso real: entrada #363 del admin, 2026-08-17).
            let precioCierre = null;
            const getPrice = tradeDe(ctx).getPrice;
            if (getPrice) { try { precioCierre = await getPrice(ctx); } catch (_) {} }
            if (precioCierre == null) precioCierre = precioDeCtx(ctx);
            for (const pos of arr) {
                await pool.query(
                    `UPDATE auto_trading_entradas SET estado='cerrada', precio_cierre=$1, razon_cierre='Exchange', ts_cierre=$2 WHERE id=$3`,
                    [precioCierre, ahoraMs, pos.id]
                );
            }
            posicionesPorCuenta.set(ctx.uid, []);
            await cancelarTodasLasOrdenes(ctx);
            await pool.query(`UPDATE cuentas_trading SET ultima_senal=NULL, ultima_cierre_ts=$1 WHERE usuario_id=$2`, [ahoraMs, ctx.uid]);
            await sincronizarPosicionBD(ctx.uid);
        } else {
            const sumLibro = arr.reduce((s, p) => s + p.qty, 0) * (arr[0].lado === 'long' ? 1 : -1);
            if (Math.abs(amt - sumLibro) > 0.0005) {
                console.warn(`[AutoTrading u${ctx.uid}] ⚠️ Discrepancia: exchange ${amt} BTC vs libro ${sumLibro} BTC. Revisar manualmente.`);
            }
        }
    } catch (e) { console.error(`[AutoTrading u${ctx.uid}] Error en reconciliación periódica:`, e.message); }
}

// Posición NETA real del símbolo en el exchange de la cuenta `ctx` (positionAmt con signo).
async function obtenerPosicionExchange(ctx) {
    return tradeDe(ctx).getPositionAmt(ctx);
}

// Migración una-vez: pasa la config global antigua (auto_trading_config id=1, que usaba las
// claves del ENV) a una fila de cuentas_trading para su usuario, cifrando el secret del ENV.
// Así el bot que ya venía corriendo sigue operando como cuenta de ese usuario.
async function migrarConfigGlobal() {
    if (!ENCRYPTION_KEY || !BINANCE_API_KEY || !BINANCE_SECRET) return;
    const cfg = (await pool.query('SELECT * FROM auto_trading_config WHERE id=1')).rows[0];
    if (!cfg || !cfg.usuario_id) return;
    const existe = await pool.query('SELECT 1 FROM cuentas_trading WHERE usuario_id=$1', [cfg.usuario_id]);
    if (existe.rows.length) return; // ya migrado
    await pool.query(
        `INSERT INTO cuentas_trading
            (usuario_id, api_key, api_secret_cifrado, base_url, margin_type, estrategia_nombre,
             position_usdt, habilitado, posicion_lado, posicion_qty, posicion_entry, posicion_tp, posicion_sl,
             ultima_senal, ultima_senal_ts, ultima_cierre_ts, capital_inicial_ref)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17)`,
        [cfg.usuario_id, BINANCE_API_KEY, cifrarSecreto(BINANCE_SECRET), BINANCE_BASE,
         (process.env.BINANCE_MARGIN_TYPE || 'ISOLATED').toUpperCase(), cfg.estrategia_nombre,
         cfg.position_usdt, cfg.habilitado, cfg.posicion_lado, cfg.posicion_qty, cfg.posicion_entry,
         cfg.posicion_tp, cfg.posicion_sl, cfg.ultima_senal, cfg.ultima_senal_ts, cfg.ultima_cierre_ts, cfg.capital_inicial_ref]
    );
    console.log(`[AutoTrading] Config global migrada a la cuenta del usuario ${cfg.usuario_id}.`);
}

let cicloCorriendo = false;
async function ejecutarAutoTrading() {
    if (!ENCRYPTION_KEY) return;        // sin master key no podemos descifrar las claves de las cuentas
    if (cicloCorriendo) return;         // evita solapamiento de ciclos (entradas duplicadas)
    cicloCorriendo = true;
    try {
        // Cuentas a procesar: habilitadas con estrategia + claves, MÁS las que tengan posiciones
        // abiertas aunque estén apagadas (para gestionarles las salidas).
        const habil = await pool.query(
            `SELECT * FROM cuentas_trading WHERE habilitado = true AND estrategia_nombre IS NOT NULL AND api_key IS NOT NULL`
        );
        const rowsByUid = new Map(habil.rows.map(r => [r.usuario_id, r]));
        for (const uid of posicionesPorCuenta.keys()) {
            if (posDe(uid).length && !rowsByUid.has(uid)) {
                const r = await pool.query('SELECT * FROM cuentas_trading WHERE usuario_id=$1', [uid]);
                if (r.rows.length && r.rows[0].api_key) rowsByUid.set(uid, r.rows[0]);
            }
        }
        if (rowsByUid.size === 0) return;

        // Se agrupa por exchange de DATOS para descargar klines una sola vez por grupo (BTCUSDT
        // es igual para todas las cuentas que miran el mismo exchange), en vez de una por cuenta.
        // Ojo: el grupo define de dónde salen los datos de decisión, NO dónde se ejecuta — cada
        // cuenta manda sus órdenes a su propio exchange vía ctx.exchange (ver tradeDe).
        const porExchange = new Map(); // exchangeName (datos) -> [rows]
        for (const row of rowsByUid.values()) {
            const nombre = row.exchange_datos || row.exchange || 'binance';
            if (!porExchange.has(nombre)) porExchange.set(nombre, []);
            porExchange.get(nombre).push(row);
        }

        for (const [nombre, rows] of porExchange) {
            try {
                const ex = getExchange(nombre);
                if (nombre === 'bingx') iniciarMonitorPrecioBingX(); // TP/SL por tick con SU precio
                // Velas suficientes para que EMA/MACD/RSI/ADX converjan (6000 de 1m = ~100
                // velas 1h derivadas, para que el ADX 1h converja como en backtest). 1h/4h/1d
                // se piden nativas del exchange (igual que 5m/15m) para tener historial real
                // de warmup en vez de derivarlas de una ventana corta de 1m.
                const [bars1m, bars5m, bars15m, bars1h, bars4h, bars1d] = await Promise.all([
                    fetchKlinesBatch('1m',  6000, ex),
                    fetchKlinesBatch('5m',  800,  ex),
                    fetchKlinesBatch('15m', 800,  ex),
                    fetchKlinesBatch('1h',  500,  ex),
                    fetchKlinesBatch('4h',  500,  ex),
                    fetchKlinesBatch('1d',  500,  ex),
                ]);
                // BingX: las velas REST vienen sin taker_buy_base — completarlo desde BD/acumulador
                // para que los filtros de delta/CVD de las señales tengan dato real.
                await completarDeltaFaltante(bars1m, ex);
                const velas = { bars1m, bars5m, bars15m, bars1h, bars4h, bars1d };

                for (const row of rows) {
                    const uid = row.usuario_id;
                    try { await procesarCuenta(row, velas, !row.habilitado, ex); }
                    catch (e) { console.error(`[AutoTrading u${uid}] Error procesando cuenta:`, e.message); }
                }
            } catch (e) {
                console.error(`[AutoTrading] Error procesando grupo ${nombre}:`, e.message);
            }
        }
    } catch (e) {
        console.error('[AutoTrading] Error en loop:', e.message);
    } finally {
        cicloCorriendo = false;
    }
}

// Procesa UNA cuenta: gestiona salidas y evalúa/abre entrada según su estrategia. `ex` es el
// exchange de DATOS del grupo del ciclo (klines ya descargadas; ballenas/OI se consultan acá
// con ese mismo nombre), que puede no ser donde se ejecuta: las órdenes salen siempre por
// ctx.exchange. Aislada por try/catch en el llamador. Con soloSalidas=true (cuenta apagada con
// posiciones vivas) SOLO gestiona salidas — jamás abre entradas nuevas.
async function procesarCuenta(row, velas, soloSalidas = false, ex = exch) {
    const { bars1m, bars5m, bars15m } = velas;
    let ctx;
    try { ctx = ctxDeCuenta(row); }
    catch (e) { console.error(`[AutoTrading u${row.usuario_id}] No se pudo descifrar la clave:`, e.message); return; }
    ctxActivos.set(row.usuario_id, ctx);

    const stratRes = await pool.query(
        'SELECT params FROM estrategias_guardadas WHERE nombre = $1 AND usuario_id = $2 LIMIT 1',
        [row.estrategia_nombre, row.usuario_id]
    );
    const saved = stratRes.rows[0]?.params;
    const p = saved?.strategyType === 'tw_mtf' ? normalizarParams(saved) : (saved || {});
    const isTW = p.strategyType === 'tw_mtf';
    const arr = posDe(row.usuario_id);

    // Gestionar salidas de sub-posiciones abiertas (tiempo / EMA). El WS cubre TP/SL fijos.
    if (arr.length > 0) await gestionarPosicionAbierta(ctx, p, velas);

    // Cuenta de otro exchange: solo salidas — nunca abrir entradas acá.
    if (soloSalidas || !saved) return;

    // Cuenta apagada: solo gestionar salidas, no abrir nuevas entradas.
    if (!row.habilitado) return;
    if (isTW && p.palancaActivo && (!Number.isInteger(p.palancaValor) || p.palancaValor < 1 || p.palancaValor > 100)) {
        console.error(`[AutoTrading u${row.usuario_id}] TW: apalancamiento inválido (entero entre 1 y 100)`);
        return;
    }

    // ¿Se permite abrir entrada? Sin posiciones, o con pyramiding habilitado.
    if (arr.length > 0 && !p.allowMultipleEntries) return;

    const whaleRes = await pool.query(
        `SELECT EXTRACT(EPOCH FROM fecha) as ts_sec, cantidad, es_venta
         FROM ballenas WHERE fecha >= NOW() - make_interval(mins => $1) AND cantidad >= $2 AND exchange = $3 ORDER BY fecha ASC`,
        [(parseInt(p.whaleWindow) || 30) + 5, p.whaleMinBTC || 5, ex.name]
    );

    const oiRows = p.useOIFilter
        ? (await pool.query(
            'SELECT tiempo, valor FROM open_interest WHERE tiempo >= EXTRACT(EPOCH FROM NOW())::bigint - $1 AND exchange = $2 ORDER BY tiempo ASC',
            [((parseInt(p.oiLookbackMin) || 30) + 10) * 60, ex.name]
          )).rows
        : [];

    const lsRows = (p.useTopTraderFilter || p.useRetailFilter || p.useTopSlopeFilter)
        ? (await pool.query(
            // Ventana suficiente para el lookback de la pendiente (mínimo 30 min para el nivel).
            'SELECT tiempo, top_pos, global_acc FROM long_short_ratio WHERE tiempo >= EXTRACT(EPOCH FROM NOW())::bigint - $1 ORDER BY tiempo ASC',
            [Math.max(1800, ((parseInt(p.topSlopeLookbackMin) || 15) + 10) * 60)]
          )).rows
        : [];

    // Cooldown: no entrar si pasó menos del tiempo configurado desde el último cierre.
    if (p.useCooldown && row.ultima_cierre_ts) {
        const min = (Date.now() - parseInt(row.ultima_cierre_ts)) / 60000;
        if (min < (p.cooldownMinutes ?? 45)) {
            console.log(`[AutoTrading u${row.usuario_id}] Cooldown — faltan ${((p.cooldownMinutes ?? 45) - min).toFixed(1)} min`);
            return;
        }
    }

    if (isTW) {
        // Include enough native history for the configured pivot, double and HTF trend windows.
        velas = { ...velas };
        const c = p.twConfig;
        const trendNeeded = p.twUseTrendFilter ? (p.twTrendLen || 200) + 30 : 0;
        const needed = Math.max(800, c.pivotLeft + c.pivotRight + c.doubleMaxSeparation + 3, trendNeeded);
        for (const tf of new Set([c.pivotTimeframe, c.patternTimeframe, ...(p.twUseTrendFilter ? [p.twTrendTf] : [])])) {
            if ((velas['bars' + tf]?.length || 0) < needed) velas['bars' + tf] = await fetchKlinesBatch(tf, needed + 1, ex);
        }
    }
    const resultado  = evaluarSenal(velas, whaleRes.rows, p, oiRows, lsRows);
    if (isTW && resultado.signal) {
        const decisionPrice = esEjecucionCruzada(ctx) ? precioDeCtx(ctx) : await precioLiveDeCtx(ctx);
        const prices = twLevels(resultado.event, decisionPrice, p);
        if (!prices) return;
        Object.assign(resultado, prices);
    }
    const nuevaSenal = resultado.signal;

    // Filtro opcional: no apilar entradas mientras alguna sub-posición esté en pérdida.
    if (p.allowMultipleEntries && p.blockMultipleIfLosing && arr.length > 0) {
        const precioRef = resultado.entry || precioDeCtx(ctx);
        const enPerdida = precioRef && arr.some(pos =>
            (pos.lado === 'long' ? precioRef - pos.entry : pos.entry - precioRef) < 0);
        if (enPerdida) { console.log(`[AutoTrading u${row.usuario_id}] Entrada múltiple omitida — en pérdida`); return; }
    }

    // Dedup en modo una-sola-posición.
    if (!isTW && !p.allowMultipleEntries && nuevaSenal === row.ultima_senal) return;
    if (isTW && nuevaSenal && resultado.signalTs <= Number(row.ultima_tw_signal_ts || 0)) return;

    await pool.query('UPDATE cuentas_trading SET ultima_senal=$1, ultima_senal_ts=$2 WHERE usuario_id=$3',
        [nuevaSenal, Date.now(), row.usuario_id]);

    if (!nuevaSenal) {
        if (arr.length === 0) console.log(`[AutoTrading u${row.usuario_id}] Sin señal`);
        return;
    }

    // Binance netea: si ya hay sub-posiciones, solo se apila del MISMO lado.
    if (arr.length > 0 && arr[0].lado !== nuevaSenal) {
        console.log(`[AutoTrading u${row.usuario_id}] Señal ${nuevaSenal} opuesta a ${arr[0].lado} — omitida`);
        return;
    }

    const trade = tradeDe(ctx);
    const sizing = await calcularNocionalEntrada(ctx, p, row);
    if (!sizing.ok) { console.log(`[AutoTrading u${row.usuario_id}] Entrada omitida — ${sizing.motivo}`); return; }
    const qtyDecimales = (String(trade.qtyStep).split('.')[1] || '').length;
    const sizingPrice = isTW && esEjecucionCruzada(ctx) ? await precioEjecucionDeCtx(ctx) : resultado.entry;
    if (!(sizingPrice > 0) || !Number.isFinite(sizingPrice)) return;
    const aQty = n => Number((Math.floor((n / sizingPrice) / trade.qtyStep) * trade.qtyStep).toFixed(qtyDecimales));
    let qty = aQty(sizing.nocional);
    // Tamaño adaptativo (TW): tras N pérdidas seguidas se reduce la entrada por el factor.
    // Si la reducción cae debajo del mínimo del exchange (Binance: 0.001 BTC y $100), se usa
    // el menor tamaño válido, nunca más que el tamaño normal — así la entrada no se pierde.
    if (isTW && p.useLossSizing && qty >= trade.qtyStep) {
        const racha = await rachaPerdidasCuenta(row.usuario_id, p.commission);
        if (racha >= p.lossSizingN) {
            const minQty = Number((Math.ceil(Math.max(trade.qtyStep, trade.minNotionalUsdt / sizingPrice) / trade.qtyStep - 1e-9) * trade.qtyStep).toFixed(qtyDecimales));
            const reducida = Math.min(qty, Math.max(aQty(sizing.nocional * p.lossSizingFactor), minQty));
            console.log(`[AutoTrading u${row.usuario_id}] Tamaño adaptativo: ${racha} pérdidas seguidas → qty ${qty} → ${reducida} BTC`);
            qty = reducida;
        }
    }
    if (qty < trade.qtyStep) { console.log(`[AutoTrading u${row.usuario_id}] qty ${qty} < ${trade.qtyStep} BTC — omitida`); return; }
    const notionalUsdt = qty * sizingPrice;
    if (notionalUsdt < trade.minNotionalUsdt) { console.log(`[AutoTrading u${row.usuario_id}] nocional $${notionalUsdt.toFixed(2)} < $${trade.minNotionalUsdt} mínimo ${ctx.exchange} — omitida`); return; }

    console.log(`[AutoTrading u${row.usuario_id}] Nueva señal: ${nuevaSenal.toUpperCase()} @ $${resultado.entry} | TP $${resultado.tp?.toFixed(0)} | SL $${resultado.sl?.toFixed(0)} | qty ${qty} BTC`);

    if (isTW) {
        if (!await setBinanceLeverage(ctx, p.palancaActivo ? p.palancaValor : 1)) return;
        // Persistent, atomic claim survives close/reset/restart and prevents retrying an
        // ambiguous MARKET response. A new confirmed event is required for another entry.
        if (Date.now() - resultado.signalTs >= 60000) return;
        const claim = await pool.query(`UPDATE cuentas_trading SET ultima_tw_signal_ts=$1
            WHERE usuario_id=$2 AND (ultima_tw_signal_ts IS NULL OR ultima_tw_signal_ts < $1) RETURNING usuario_id`,
            [resultado.signalTs, row.usuario_id]);
        if (!claim.rows.length) return;
    } else await setBinanceLeverage(ctx, p.palancaActivo && p.palancaValor > 1 ? p.palancaValor : 1);
    // BingX exige positionSide en cada orden — asegura modo One-way antes de la primera
    // entrada real de la cuenta (idempotente; ver hallazgo del 2026-07-26: error 109400).
    if (ctx.exchange === 'bingx' && arr.length === 0) { try { await asegurarConfiguracionCuenta(ctx); } catch (_) {} }
    if (isTW && Date.now() - resultado.signalTs >= 60000) return;

    const ordenEntrada = await colocarOrdenEntrada(ctx, nuevaSenal, qty);
    if (ordenEntrada.ok) {
        const stopType = isTW ? 'TW' : (p.stopType ?? 'Porcentaje');
        // Breakeven: los umbrales de la estrategia se congelan en la entrada (si después se
        // edita la estrategia, las posiciones ya abiertas conservan su configuración).
        const beTrigger = p.useBreakeven === true ? (p.breakevenTrigger ?? 0.3)  : null;
        const beOffset  = p.useBreakeven === true ? (p.breakevenOffset  ?? 0.12) : null;
        // Usar el precio de fill real (avgPrice) en vez del cierre de vela estimado: es el
        // costo real de la posición y con eso se calcula el PnL. Si el exchange no lo trae en
        // la respuesta inmediata de la orden MARKET (pasa cuando la confirmación del match
        // tarda unos ms más que la respuesta HTTP), reintentar consultando la orden antes de
        // resignarse al precio de señal — ver caso real: entrada #366 del admin, 2026-08-19,
        // donde precio_entrada quedó en el precio de señal y corrió TP/SL/breakeven ~26 USD
        // del costo real.
        let fillEntry = ordenEntrada.avgPrice;
        for (let intento = 0; !fillEntry && intento < 3 && ordenEntrada.orderId && trade.getOrderFill; intento++) {
            await new Promise(res => setTimeout(res, 300));
            try { fillEntry = await trade.getOrderFill(ctx, ordenEntrada.orderId); } catch (_) {}
        }
        if (!fillEntry) fillEntry = resultado.entry;
        // Referencia para los niveles de decisión. TP y SL ya vienen del backtest en el espacio
        // del exchange de datos; el BE debe medirse contra la misma referencia (precio de la
        // señal) para no quedar corrido por el basis cuando la ejecución es en otro venue.
        const entryRef = esEjecucionCruzada(ctx) ? resultado.entry : fillEntry;
        // TP/SL (%) recalculados sobre el fill real cuando la cuenta decide y ejecuta en el
        // MISMO exchange: dejarlos calculados sobre el precio de señal corre los niveles por el
        // slippage/basis entre la señal y el fill sin que el % configurado cambie. En ejecución
        // cruzada NO se rebasa: TP/SL ya están a propósito en el espacio del exchange de datos.
        let tpFinal = resultado.tp, slFinal = resultado.sl;
        if (!isTW && !esEjecucionCruzada(ctx) && fillEntry !== resultado.entry) {
            if (resultado.tp != null) tpFinal = fillEntry * (1 + (resultado.tp - resultado.entry) / resultado.entry);
            if (stopType === 'Porcentaje' && resultado.sl != null) {
                slFinal = fillEntry * (1 + (resultado.sl - resultado.entry) / resultado.entry);
            }
        }
        const fillLevels = isTW ? twLevels(resultado.event, entryRef, p) : null;
        if (fillLevels) { tpFinal = fillLevels.tp; slFinal = fillLevels.sl; }
        const frozenStaged = (isTW || stopType === 'Porcentaje') && p.useStagedProtection ? p.stagedLevels : null;
        const ins = await pool.query(
            `INSERT INTO auto_trading_entradas (ts, lado, precio_entrada, precio_entrada_datos, precio_tp, precio_sl, qty, stop_type, estado, usuario_id, account_id, exchange, be_trigger, be_offset, staged_levels, tw_max_hold_minutes)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 'abierta', $9, $9, $10, $11, $12, $13, $14) RETURNING id`,
            [Date.now(), nuevaSenal, fillEntry, esEjecucionCruzada(ctx) ? entryRef : null,
             tpFinal, slFinal, qty, stopType, row.usuario_id, ctx.exchange, beTrigger, beOffset,
             frozenStaged ? JSON.stringify(frozenStaged) : null, isTW ? p.twMaxHoldMinutes : null]
        );
        const sub = {
            id: ins.rows[0].id, lado: nuevaSenal, qty, entry: fillEntry, entryRef,
            tp: tpFinal, sl: slFinal, entryTs: Date.now(), stopType,
            beTrigger, beOffset, beAplicado: false, twMaxHoldMinutes: isTW ? p.twMaxHoldMinutes : null,
            stagedLevels: frozenStaged, stagedLevel: 0,
        };
        arr.push(sub);
        await sincronizarPosicionBD(row.usuario_id);
        // Red de seguridad: TP/SL reales en el exchange aunque el server se caiga.
        await colocarProteccionExchange(ctx, sub);
        if (isTW && (!fillLevels || !sub.tpOrderId || !sub.slOrderId)) {
            const idx = arr.indexOf(sub);
            if (idx >= 0) {
                arr.splice(idx, 1);
                await cerrarSubPosicion(ctx, sub, !fillLevels ? 'TW Riesgo' : 'TW Protec', fillEntry);
            }
        }
        console.log(`[AutoTrading u${row.usuario_id}] Sub-posición #${ins.rows[0].id} abierta — abiertas: ${arr.length}`);
    }

    if (N8N_WEBHOOK_URL) {
        fetch(N8N_WEBHOOK_URL, {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({
                usuario_id: row.usuario_id, signal: nuevaSenal, entry: resultado.entry,
                tp: resultado.tp, sl: resultado.sl, qty, estrategia: row.estrategia_nombre,
                ordenOk: ordenEntrada.ok,
            }),
        }).catch(() => {});
    }
}

// Arrancar loop después de que la BD esté lista
setTimeout(async () => {
    // 0. Migrar la config global antigua a cuentas_trading (una sola vez), para no perder el
    //    bot que ya venía corriendo con las claves del ENV.
    try { await migrarConfigGlobal(); } catch (e) { console.error('[AutoTrading] Error migrando config global:', e.message); }

    // 1. Recuperar sub-posiciones abiertas agrupadas por cuenta (usuario_id).
    try {
        const openRows = await pool.query(
            `SELECT id, ts, lado, precio_entrada, precio_entrada_datos, precio_tp, precio_sl, qty, stop_type,
                    tp_order_id, sl_order_id, usuario_id, be_trigger, be_offset, be_aplicado, tw_max_hold_minutes,
                    staged_levels, staged_level
             FROM auto_trading_entradas WHERE estado = 'abierta' ORDER BY ts ASC`
        );
        for (const row of openRows.rows) {
            const uid = row.usuario_id;
            if (!uid) { console.warn(`[AutoTrading] Entrada #${row.id} sin usuario_id — no se gestiona.`); continue; }
            const qty = parseFloat(row.qty);
            if (!(qty > 0)) { console.warn(`[AutoTrading] Sub-pos #${row.id} sin qty válida — revisar manualmente.`); continue; }
            posDe(uid).push({
                id: row.id, lado: row.lado, qty,
                entry: parseFloat(row.precio_entrada), tp: parseFloat(row.precio_tp), sl: parseFloat(row.precio_sl),
                // Referencia del BE en el espacio del exchange de datos (NULL = no cruzada).
                entryRef: row.precio_entrada_datos != null ? parseFloat(row.precio_entrada_datos) : parseFloat(row.precio_entrada),
                entryTs: parseInt(row.ts), stopType: row.stop_type || 'Porcentaje',
                twMaxHoldMinutes: row.tw_max_hold_minutes == null ? null : Number(row.tw_max_hold_minutes),
                tpOrderId: row.tp_order_id || null, slOrderId: row.sl_order_id || null,
                // Breakeven: si ya estaba aplicado, precio_sl YA es el nivel BE persistido —
                // el reinicio no lo des-aplica ni vuelve a mover el stop.
                beTrigger: row.be_trigger != null ? parseFloat(row.be_trigger) : null,
                beOffset:  row.be_offset  != null ? parseFloat(row.be_offset)  : null,
                beAplicado: row.be_aplicado === true,
                stagedLevels: Array.isArray(row.staged_levels) ? row.staged_levels : null,
                stagedLevel: Number(row.staged_level) || 0,
            });
        }

        // 2. Por cada cuenta con posiciones: ctx, reconciliar con el exchange y fijar el modo.
        for (const uid of posicionesPorCuenta.keys()) {
            const arr = posDe(uid);
            if (!arr.length) continue;
            const cr = await pool.query('SELECT * FROM cuentas_trading WHERE usuario_id=$1', [uid]);
            if (!cr.rows.length || !cr.rows[0].api_key) {
                console.warn(`[AutoTrading u${uid}] ${arr.length} posición(es) abiertas pero la cuenta no tiene claves — no se gestionarán.`);
                continue;
            }
            let ctx;
            try { ctx = ctxDeCuenta(cr.rows[0]); }
            catch (e) { console.error(`[AutoTrading u${uid}] No se pudo descifrar clave:`, e.message); continue; }
            ctxActivos.set(uid, ctx);
            await sincronizarPosicionBD(uid);
            console.log(`[AutoTrading u${uid}] ${arr.length} sub-posición(es) recuperada(s).`);

            // Reconciliar: si el exchange está plano, los stops cerraron la posición con el server caído.
            try {
                await reconciliarCuenta(ctx);
                // Si tras reconciliar siguen abiertas, recolocar protección a sub-pos con
                // alguna pata faltante (OR, no AND: colocarProteccionExchange es idempotente y
                // solo pide la que falte, así que alcanza con que falte una para reintentar).
                for (const sub of posDe(uid)) {
                    if (!sub.tpOrderId || !sub.slOrderId) await colocarProteccionExchange(ctx, sub);
                }
            } catch (e) { console.error(`[AutoTrading u${uid}] Error reconciliando al arrancar:`, e.message); }

            try { await asegurarConfiguracionCuenta(ctx); } catch (_) {}
        }
    } catch (e) {
        console.error('[AutoTrading] Error cargando posiciones desde BD:', e.message);
    }

    iniciarMonitorPrecio(WS_PRECIO_BINANCE_POR_ENTORNO.testnet, 'binance:testnet');
    iniciarMonitorPrecio(WS_PRECIO_BINANCE_POR_ENTORNO.real,    'binance:real');
    // Red de seguridad del punto anterior: cubre los huecos en que el WS está mudo (ver
    // pollFallbackPrecioBinance) sin esperar a que el watchdog lo mate y reconecte.
    setInterval(() => {
        pollFallbackPrecioBinance('testnet').catch(() => {});
        pollFallbackPrecioBinance('real').catch(() => {});
    }, 15 * 1000);
    // El monitor BingX arranca si es el exchange activo, o si alguna cuenta BingX tiene el
    // bot encendido o posiciones abiertas: sus TP/SL por tick se evalúan con el precio de
    // SU mercado aunque el activo sea otro exchange.
    try {
        const hayBingx = exch.name === 'bingx'
            || [...ctxActivos.values()].some(c => exchangeDatosDeCtx(c) === 'bingx')
            || (await pool.query(
                   `SELECT 1 FROM cuentas_trading
                     WHERE COALESCE(exchange_datos, exchange) = 'bingx'
                       AND api_key IS NOT NULL AND habilitado = true LIMIT 1`
               )).rows.length > 0;
        if (hayBingx) iniciarMonitorPrecioBingX();
    } catch (e) {
        if (exch.name === 'bingx') iniciarMonitorPrecioBingX();
    }

    // Reconciliación periódica: detecta posiciones cerradas por el exchange (Algo TP/SL) y
    // posiciones huérfanas (exchange con posición, libro vacío) sin depender del reinicio.
    // Corre cada 5 minutos sobre todas las cuentas habilitadas con claves, tengan o no libro.
    setInterval(async () => {
        if (!ENCRYPTION_KEY) return;
        try {
            const r = await pool.query('SELECT * FROM cuentas_trading WHERE api_key IS NOT NULL');
            for (const row of r.rows) {
                const uid = row.usuario_id;
                if (!row.habilitado && !posDe(uid).length) continue;
                let ctx = ctxActivos.get(uid);
                if (!ctx) {
                    try { ctx = ctxDeCuenta(row); ctxActivos.set(uid, ctx); }
                    catch (_) { continue; }
                }
                // Cuenta que decide con datos de BingX detectada en runtime (p.ej. recién
                // configurada): asegurar su feed de precio para el TP/SL por tick (idempotente).
                if (exchangeDatosDeCtx(ctx) === 'bingx') iniciarMonitorPrecioBingX();
                await reconciliarCuenta(ctx).catch(() => {});
                // Autocura sin depender de un reinicio: si a alguna sub-posición le falta el
                // TP o el SL en el exchange (una pata falló al abrir y nunca se reintentó),
                // se completa acá cada 5 min. colocarProteccionExchange es idempotente.
                for (const sub of posDe(uid)) {
                    if (!sub.tpOrderId || !sub.slOrderId) await colocarProteccionExchange(ctx, sub).catch(() => {});
                }
            }
        } catch (e) { console.error('[AutoTrading] Error en pasada de reconciliación:', e.message); }
    }, 5 * 60 * 1000);

    ejecutarAutoTrading();
    // Alinear el ciclo al cierre de vela (+2 s de buffer) para minimizar el slippage
    // estructural respecto al backtest, que entra exactamente al cierre.
    const msToNextClose = 60000 - (Date.now() % 60000) + 2000;
    setTimeout(() => {
        ejecutarAutoTrading();
        setInterval(ejecutarAutoTrading, 60 * 1000);
    }, msToNextClose);

}, 5000);

// Notificaciones WhatsApp: bloque independiente, alineado al cierre de vela (+2 s)
setTimeout(() => {
    const msToNextCloseWspp = 60000 - (Date.now() % 60000) + 2000;
    setTimeout(() => {
        tickWsppNotificaciones();
        setInterval(tickWsppNotificaciones, 60 * 1000);
    }, msToNextCloseWspp);
}, 5000);

// ── Endpoints de Auto-Trading (per-usuario; alias de /api/mi-cuenta para la UI actual) ──
app.get('/api/autotrading', autenticar, async (req, res) => {
    try {
        const r = await pool.query(
            // exchange_datos se devuelve resuelto (NULL en BD = el mismo de ejecución) porque el
            // modal lo usa para preseleccionar el combo: sin el COALESCE volvía siempre al
            // default del <select> y guardaba 'binance' aunque la cuenta mirara otro exchange.
            `SELECT habilitado, estrategia_nombre, position_usdt, exchange,
                    COALESCE(exchange_datos, exchange) AS exchange_datos,
                    (api_key IS NOT NULL) AS configurada
             FROM cuentas_trading WHERE usuario_id = $1`, [req.usuario.id]
        );
        res.json(r.rows[0] || { configurada: false, habilitado: false });
    } catch (e) { res.status(500).json({ error: e.message }); }
});

// Handler compartido por PUT /api/autotrading y PUT /api/mi-cuenta/autotrading (la UI usa
// ambos alias con la misma semántica — antes eran dos copias que ya habían divergido).
async function actualizarConfigAutotrading(req, res) {
    const { habilitado, estrategia_nombre, position_usdt, exchange_datos } = req.body;
    try {
        const cuenta = await pool.query(
            'SELECT api_key, api_secret_cifrado, base_url, exchange FROM cuentas_trading WHERE usuario_id = $1',
            [req.usuario.id]
        );
        if (!cuenta.rows.length || !cuenta.rows[0].api_key) {
            return res.status(400).json({ error: 'Primero cargá las claves API de tu exchange (Binance o BingX)' });
        }
        if (habilitado === true && !estrategia_nombre) {
            return res.status(400).json({ error: 'Seleccioná una estrategia para encender el bot' });
        }
        if (estrategia_nombre) {
            const s = await pool.query('SELECT params FROM estrategias_guardadas WHERE nombre=$1 AND usuario_id=$2', [estrategia_nombre, req.usuario.id]);
            if (!s.rows.length) return res.status(400).json({ error: 'Estrategia no encontrada' });
            if (s.rows[0].params.strategyType === 'tw_mtf') {
                const p = normalizarParams(s.rows[0].params);
                if (p.twRiskMode === 'structural' && p.twMinStopPerc > p.twMaxStopPerc) return res.status(400).json({ error: 'TW: el stop mínimo no puede superar al máximo.' });
                if (p.palancaActivo && (!Number.isInteger(p.palancaValor) || p.palancaValor < 1 || p.palancaValor > 100)) return res.status(400).json({ error: 'TW: el apalancamiento debe ser un entero entre 1 y 100.' });
            }
        }
        // Exchange de datos: debe ser uno soportado. Se guarda NULL cuando coincide con el de
        // ejecución, para que la cuenta siga el default si algún día cambia de exchange.
        let datos;
        if (exchange_datos !== undefined) {
            const nombre = String(exchange_datos || '').toLowerCase();
            try { getExchange(nombre); }
            catch (_) { return res.status(400).json({ error: `Exchange de datos no soportado: ${exchange_datos}` }); }
            datos = nombre === (cuenta.rows[0].exchange || 'binance') ? null : nombre;
        }
        await pool.query(
            `UPDATE cuentas_trading SET
                habilitado        = COALESCE($1, habilitado),
                estrategia_nombre = COALESCE($2, estrategia_nombre),
                position_usdt     = COALESCE($3, position_usdt)
                ${exchange_datos !== undefined ? ', exchange_datos = $5' : ''}
             WHERE usuario_id = $4`,
            [
                habilitado !== undefined ? habilitado : null,
                estrategia_nombre !== undefined ? estrategia_nombre : null,
                position_usdt     !== undefined ? parseFloat(position_usdt) : null,
                req.usuario.id,
                ...(exchange_datos !== undefined ? [datos] : []),
            ]
        );
        // Reset de la última señal al cambiar config / encender, para re-evaluar limpio.
        if (estrategia_nombre !== undefined || habilitado === true) {
            await pool.query('UPDATE cuentas_trading SET ultima_senal = NULL WHERE usuario_id = $1', [req.usuario.id]);
        }
        // Snapshot del capital inicial al encender (base para sizing "% capital inicial").
        if (habilitado === true) {
            try {
                const c = cuenta.rows[0];
                // El ctx DEBE llevar el exchange de la cuenta: sin él, balanceDeCuenta cae al
                // adapter de Binance, que contra una cuenta BingX falla y deja capital_inicial_ref
                // nulo — el sizing "% capital inicial" degeneraría en "% capital actual" sin aviso.
                const bal = await balanceDeCuenta({
                    apiKey:   c.api_key,
                    secret:   descifrarSecreto(c.api_secret_cifrado),
                    base:     c.base_url,
                    exchange: c.exchange || 'binance',
                });
                await pool.query('UPDATE cuentas_trading SET capital_inicial_ref = $1 WHERE usuario_id = $2', [bal.wallet, req.usuario.id]);
                console.log(`[AutoTrading u${req.usuario.id}] Capital inicial de referencia: ${bal.wallet} USDT (${c.exchange || 'binance'})`);
            } catch (e) {
                console.error(`[AutoTrading u${req.usuario.id}] No se pudo snapshotear capital inicial:`, e.message);
            }
        }
        res.json({ ok: true });
    } catch (e) { res.status(500).json({ error: e.message }); }
}

app.put('/api/autotrading', autenticar, actualizarConfigAutotrading);

app.get('/api/autotrading/status', autenticar, async (req, res) => {
    try {
        const r = await pool.query(
            'SELECT habilitado, estrategia_nombre, ultima_senal, ultima_senal_ts, position_usdt FROM cuentas_trading WHERE usuario_id = $1',
            [req.usuario.id]
        );
        res.json(r.rows[0] || { habilitado: false });
    } catch (e) { res.status(500).json({ error: e.message }); }
});

// Filtrado por exchange (?exchange=...): las entradas reales quedan tageadas con el exchange
// donde se ejecutaron, para no dibujar niveles de precio de un exchange sobre las velas de
// otro (ver migración de auto_trading_entradas.exchange y exchangeConsultado).
app.get('/api/autotrading/entradas', autenticar, async (req, res) => {
    const exVista = exchangeConsultado(req);
    try {
        const r = await pool.query(
            `SELECT id, ts, lado, precio_entrada, precio_tp, precio_sl,
                    estado, precio_cierre, razon_cierre, ts_cierre
             FROM auto_trading_entradas
             WHERE usuario_id = $1 AND exchange = $2
             ORDER BY ts DESC LIMIT 200`,
            [req.usuario.id, exVista.name]
        );
        res.json(r.rows);
    } catch (e) { res.status(500).json({ error: e.message }); }
});

// Overview de admin: estado de las cuentas de todos los usuarios.
app.get('/api/admin/autotrading', autenticar, soloAdmin, async (req, res) => {
    try {
        const r = await pool.query(
            `SELECT c.usuario_id, u.username, c.habilitado, c.estrategia_nombre, c.position_usdt,
                    c.ultima_senal, c.posicion_lado, c.posicion_qty, (c.api_key IS NOT NULL) AS tiene_claves
             FROM cuentas_trading c JOIN usuarios u ON u.id = c.usuario_id
             ORDER BY u.username ASC`
        );
        res.json(r.rows);
    } catch (e) { res.status(500).json({ error: e.message }); }
});

// ── Notificaciones WhatsApp ───────────────────────────────────────────────────
app.get('/api/wspp-config', autenticar, async (req, res) => {
    try {
        const r = await pool.query(
            `SELECT estrategia, tipo_senal, canal, webhook_url, telefono, discord_webhook_url, exchange_datos,
                    activo, ultima_senal_enviada, ultima_senal_ts
             FROM wspp_notificaciones WHERE usuario_id=$1`,
            [req.usuario.id]
        );
        if (!r.rows.length) return res.json(null);
        const c = r.rows[0];
        // NULL en BD = el exchange activo global del server (ver EXCHANGE_ACTIVO) — se resuelve
        // acá para que el selector del modal siempre muestre un valor concreto.
        res.json({ ...c, exchange_datos: c.exchange_datos || exch.name });
    } catch (e) { res.status(500).json({ error: e.message }); }
});

app.put('/api/wspp-config', autenticar, async (req, res) => {
    const { estrategia, tipo_senal, canal, webhook_url, telefono, discord_webhook_url, exchange_datos, activo } = req.body;
    const canalNorm = canal === 'discord' ? 'discord' : 'whatsapp';
    if (activo && !estrategia) return res.status(400).json({ error: 'Seleccioná una estrategia' });
    if (activo && canalNorm === 'discord' && !discord_webhook_url) return res.status(400).json({ error: 'Falta la URL del webhook de Discord' });
    if (activo && canalNorm === 'whatsapp' && !telefono) return res.status(400).json({ error: 'Falta el número de WhatsApp' });
    let exchangeDatosNorm = null;
    if (exchange_datos) {
        try { exchangeDatosNorm = getExchange(exchange_datos).name; }
        catch (e) { return res.status(400).json({ error: `Exchange de datos no soportado: ${exchange_datos}` }); }
    }
    try {
        await pool.query(
            `INSERT INTO wspp_notificaciones (usuario_id, estrategia, tipo_senal, canal, webhook_url, telefono, discord_webhook_url, exchange_datos, activo, actualizado_en)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, NOW())
             ON CONFLICT (usuario_id) DO UPDATE SET
                estrategia           = EXCLUDED.estrategia,
                tipo_senal           = EXCLUDED.tipo_senal,
                canal                = EXCLUDED.canal,
                webhook_url          = EXCLUDED.webhook_url,
                telefono             = EXCLUDED.telefono,
                discord_webhook_url  = EXCLUDED.discord_webhook_url,
                exchange_datos       = EXCLUDED.exchange_datos,
                activo               = EXCLUDED.activo,
                actualizado_en       = NOW()`,
            [req.usuario.id, estrategia || null, tipo_senal || 'compra', canalNorm, webhook_url || null, telefono || null, discord_webhook_url || null, exchangeDatosNorm, activo !== false]
        );
        res.json({ ok: true });
    } catch (e) { res.status(500).json({ error: e.message }); }
});

// Endpoint de test WSPP: dispara una notificación de prueba usando la config guardada del usuario.
app.post('/api/wspp-test', autenticar, async (req, res) => {
    try {
        const r = await pool.query(
            'SELECT estrategia, canal, webhook_url, telefono, discord_webhook_url FROM wspp_notificaciones WHERE usuario_id=$1 AND activo=true',
            [req.usuario.id]
        );
        const cfg = r.rows[0];
        if (!cfg) return res.status(400).json({ error: 'No hay configuración activa de notificaciones.' });
        if (!cfg.webhook_url) return res.status(400).json({ error: 'Falta la Webhook URL.' });
        if (cfg.canal === 'discord') {
            if (!cfg.discord_webhook_url) return res.status(400).json({ error: 'Falta la URL del webhook de Discord.' });
        } else if (!cfg.telefono) {
            return res.status(400).json({ error: 'Falta el número de WhatsApp.' });
        }

        const payload = {
            estrategia: cfg.estrategia,
            tipo_senal: 'compra',
            canal:      cfg.canal || 'whatsapp',
            telefono:   cfg.telefono,
            discord_webhook_url: cfg.discord_webhook_url,
            simbolo:    'BTCUSDT',
            precio:     95000,
            timestamp:  Date.now(),
            prueba:     true,
        };

        const controller = new AbortController();
        const timeoutId = setTimeout(() => controller.abort(), 8000);
        try {
            const resp = await fetch(cfg.webhook_url, {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify(payload),
                signal: controller.signal,
            });
            clearTimeout(timeoutId);
            if (!resp.ok) return res.status(502).json({ error: `Webhook respondió ${resp.status}` });
        } catch (fetchErr) {
            clearTimeout(timeoutId);
            return res.status(502).json({ error: 'No se pudo conectar al webhook: ' + fetchErr.message });
        }

        const destinoLog = cfg.canal === 'discord' ? cfg.discord_webhook_url : cfg.telefono;
        console.log(`[WSPP] Prueba enviada → ${destinoLog} (${cfg.estrategia})`);
        res.json({ ok: true });
    } catch (e) { res.status(500).json({ error: e.message }); }
});

// Endpoint de test: ejecuta una orden real en la cuenta (demo/testnet/real) del propio
// usuario. Con `prueba:true` arma una entrada de verificación: usa el precio actual de
// mercado y permite elegir palanca, TP/SL (por % o por precio absoluto) y el margen a
// probar (nocional = margen × palanca, igual que calcularNocionalEntrada). Sirve para
// validar de punta a punta (incluidas las órdenes de protección) con los MISMOS
// parámetros que usaría la estrategia en vivo, sin esperar una señal real — por eso el
// nocional se valida igual que en `procesarCuenta` (nunca se infla la qty para forzar
// que pase: si no llega al mínimo del exchange, se avisa y no se manda la orden).
app.post('/api/autotrading/test', autenticar, async (req, res) => {
    const signal       = req.body.signal                    || 'long';
    const positionUsdt = parseFloat(req.body.positionUsdt)  || 100; // MARGEN (no nocional)
    const leverage     = parseFloat(req.body.leverage)      || null;
    const tpMode       = req.body.tpMode === 'precio' ? 'precio' : 'pct';
    const slMode       = req.body.slMode === 'precio' ? 'precio' : 'pct';
    const tpValue      = parseFloat(req.body.tpValue);
    const slValue      = parseFloat(req.body.slValue);
    let entry          = parseFloat(req.body.entry)         || 95000;
    let tp             = parseFloat(req.body.tp)            || 95475;
    let sl             = parseFloat(req.body.sl)            || 94050;

    try {
        const cr = await pool.query('SELECT * FROM cuentas_trading WHERE usuario_id = $1', [req.usuario.id]);
        if (!cr.rows.length || !cr.rows[0].api_key) return res.status(400).json({ error: 'Cargá las claves API de tu exchange primero' });
        let ctx;
        try { ctx = ctxDeCuenta(cr.rows[0]); }
        catch (e) { return res.status(500).json({ error: 'No se pudo descifrar la clave: ' + e.message }); }
        ctxActivos.set(req.usuario.id, ctx);
        // Cuenta que mira datos de BingX: asegurar su feed de precio (idempotente) — sin él,
        // precioDeCtx nunca tendría dato y la prueba respondería 503 indefinidamente.
        if (exchangeDatosDeCtx(ctx) === 'bingx') iniciarMonitorPrecioBingX();
        // Ejecución en BingX: asegurar modo One-way (positionSide 'BOTH'), por si la cuenta se
        // vinculó antes de ese fix.
        if (ctx.exchange === 'bingx') {
            try { await asegurarConfiguracionCuenta(ctx); } catch (_) {}
        }

        // Palanca: se aplica ANTES de calcular qty/colocar la entrada, para que la prueba
        // refleje exactamente la palanca elegida en el formulario (igual que hace la
        // estrategia en vivo con palancaValor — ver procesarCuenta).
        let leverageAplicado = null;
        if (leverage && leverage > 0) {
            try { leverageAplicado = { ok: await setBinanceLeverage(ctx, leverage), leverage: Math.round(leverage) }; }
            catch (e) { leverageAplicado = { ok: false, error: e.message }; }
        }

        if (req.body.prueba) {
            // Precio del exchange donde se va a ejecutar la prueba (testnet o real), no de un
            // feed global ni del exchange de datos: los TP/SL de la prueba son un % sobre el
            // libro contra el que se opera. Cae a REST si el WS no tiene dato en caché.
            const ref = await precioEjecucionDeCtx(ctx);
            if (!ref) return res.status(503).json({ error: 'Aún no hay precio de mercado en vivo para tu entorno; probá de nuevo en unos segundos.' });
            entry = ref;
            const tpPct = Number.isFinite(tpValue) ? tpValue : 0.15; // ±0.15% default: se gatilla rápido
            const slPct = Number.isFinite(slValue) ? slValue : 0.15;
            tp = tpMode === 'precio' && Number.isFinite(tpValue) ? tpValue : (signal === 'long' ? ref * (1 + tpPct / 100) : ref * (1 - tpPct / 100));
            sl = slMode === 'precio' && Number.isFinite(slValue) ? slValue : (signal === 'long' ? ref * (1 - slPct / 100) : ref * (1 + slPct / 100));
        }

        const trade = tradeDe(ctx);
        const qtyDecimales = (String(trade.qtyStep).split('.')[1] || '').length;
        // positionUsdt es MARGEN, no nocional — igual que calcularNocionalEntrada (server.js:1824):
        // nocional = margen × palanca. Sin palanca cargada, se asume 1x (nunca se amplifica sola).
        const nocionalObjetivo = positionUsdt * (leverage || 1);
        const qty = Number((Math.floor((nocionalObjetivo / entry) / trade.qtyStep) * trade.qtyStep).toFixed(qtyDecimales));
        const notionalUsdt = qty * entry;

        // Mismo chequeo que la estrategia en vivo (procesarCuenta): si no llega al mínimo
        // del exchange, NO se manda la orden — se avisa con el motivo, sin gastar un
        // intento real. Antes esto se escondía inflando la qty artificialmente.
        if (qty < trade.qtyStep || notionalUsdt < trade.minNotionalUsdt) {
            return res.json({
                bloqueado: true,
                motivo: qty < trade.qtyStep
                    ? `qty ${qty} < ${trade.qtyStep} BTC (mínimo del exchange)`
                    : `nocional $${notionalUsdt.toFixed(2)} < $${trade.minNotionalUsdt} mínimo (${ctx.exchange})`,
                qty, notionalUsdt, minNotionalUsdt: trade.minNotionalUsdt, leverageAplicado,
            });
        }

        // Balance leído justo antes de la orden — para diagnosticar rechazos de margen sin
        // adivinar (best-effort: si falla la lectura, no bloquea la prueba en sí).
        let balance = null;
        try { balance = await trade.getBalance(ctx); } catch (_) {}

        const resEntrada = await colocarOrdenEntrada(ctx, signal, qty);
        let proteccion = null;
        if (resEntrada.ok) {
            const ins = await pool.query(
                `INSERT INTO auto_trading_entradas (ts, lado, precio_entrada, precio_tp, precio_sl, qty, stop_type, estado, usuario_id, account_id, exchange)
                 VALUES ($1, $2, $3, $4, $5, $6, 'Porcentaje', 'abierta', $7, $7, $8) RETURNING id`,
                [Date.now(), signal, entry, tp, sl, qty, req.usuario.id, ctx.exchange]
            );
            const sub = { id: ins.rows[0].id, lado: signal, qty, entry, tp, sl, entryTs: Date.now(), stopType: 'Porcentaje' };
            posDe(req.usuario.id).push(sub);
            await sincronizarPosicionBD(req.usuario.id);
            proteccion = await colocarProteccionExchange(ctx, sub);
        }

        res.json({
            entrada: { ok: resEntrada.ok, orderId: resEntrada.orderId, msg: resEntrada.body?.msg, code: resEntrada.body?.code },
            proteccion,
            qty, signal, entry, tp, sl, balance, notionalUsdt, minNotionalUsdt: trade.minNotionalUsdt, leverageAplicado,
        });
    } catch (e) {
        res.status(500).json({ error: e.message });
    }
});

// Ajusta el leverage del símbolo en el exchange de la cuenta del usuario (algunos exchanges,
// como BingX, no exponen esto claramente en su app — se necesita vía API).
app.post('/api/mi-cuenta/leverage', autenticar, async (req, res) => {
    const leverage = parseFloat(req.body.leverage);
    if (!(leverage > 0)) return res.status(400).json({ error: 'leverage inválido' });
    try {
        const cr = await pool.query('SELECT * FROM cuentas_trading WHERE usuario_id = $1', [req.usuario.id]);
        if (!cr.rows.length || !cr.rows[0].api_key) return res.status(400).json({ error: 'Cargá las claves API de tu exchange primero' });
        let ctx;
        try { ctx = ctxDeCuenta(cr.rows[0]); }
        catch (e) { return res.status(500).json({ error: 'No se pudo descifrar la clave: ' + e.message }); }
        const ok = await setBinanceLeverage(ctx, leverage);
        if (!ok) return res.status(400).json({ error: 'El exchange rechazó el cambio de leverage (revisá los logs del server para el código exacto)' });
        res.json({ ok: true, leverage: Math.round(leverage) });
    } catch (e) {
        res.status(500).json({ error: e.message });
    }
});

// ── Evaluación de señal en tiempo real ────────────────────────
function evaluarSenal(velas, whalesArr, p, oiArr, lsArr) {
    if (p.strategyType === 'tw_mtf') return evaluateTW(velas, p);
    const { bars1m, bars5m, bars15m, bars1h, bars4h, bars1d } = velas;
    if (bars1m.length < 510) return { signal: null, reason: 'datos_insuficientes' };

    const c1m  = bars1m.map(b => parseFloat(b[4]));

    // Resuelve el array de velas para cualquier temporalidad soportada por los filtros HTF
    // (idéntico criterio que barsPorTf en backtest-core.js).
    const barsPorTf_sn = (tf) => tf === '5m' ? bars5m : tf === '15m' ? bars15m
        : tf === '1h' ? bars1h : tf === '4h' ? bars4h : bars1d;

    // Pullback EMAs configurables
    const pbEMAConfig = (Array.isArray(p.pullbackEMAs) && p.pullbackEMAs.length > 0)
        ? p.pullbackEMAs
        : [{ period:50,tf:'1m' },{ period:100,tf:'1m' },{ period:200,tf:'1m' },{ period:500,tf:'1m' }];
    const pbSn1m = {}, pbSnHTF = { '5m': {}, '15m': {}, '1h': {}, '4h': {}, '1d': {} };
    const c5m_sn  = bars5m.map(b => parseFloat(b[4]));
    const c15m_sn = bars15m.map(b => parseFloat(b[4]));
    for (const { period, tf } of pbEMAConfig) {
        if (tf === '1m') {
            if (!pbSn1m[period]) pbSn1m[period] = calcEMA(c1m, period);
        } else if (!pbSnHTF[tf][period]) {
            const barsTf = barsPorTf_sn(tf);
            const vals = calcEMA(barsTf.map(b => parseFloat(b[4])), period);
            pbSnHTF[tf][period] = {
                ts:  barsTf.map(b => parseInt(b[6])).sort((a, b) => a - b),
                map: new Map(barsTf.map((b, idx) => [parseInt(b[6]), vals[idx]]))
            };
        }
    }

    // RSI — configurable período, temporalidad y umbrales de entrada
    const rsiPeriod_sn   = p.rsiPeriod   || 14;
    const rsiTf_sn       = ['1m','5m','15m','1h','4h','1d'].includes(p.rsiTf) ? p.rsiTf : '15m';
    const rsiLongMin_sn  = p.rsiLongMin  ?? 60;
    const rsiShortMax_sn = p.rsiShortMax ?? 40;
    const useRsiFilter_sn = p.useRsiFilter !== false;   // default ON (compat. estrategias previas)
    let rsiSnByTs = null, rsiSnTs = null, rsiSnDirect = null;
    if (rsiTf_sn === '1m') {
        rsiSnDirect = calcRSI(c1m, rsiPeriod_sn);
    } else {
        const barsRsi = barsPorTf_sn(rsiTf_sn);
        const closesRsi = rsiTf_sn === '5m' ? c5m_sn : rsiTf_sn === '15m' ? c15m_sn : barsRsi.map(b => parseFloat(b[4]));
        const arr = calcRSI(closesRsi, rsiPeriod_sn);
        rsiSnByTs = new Map(barsRsi.map((b, i) => [parseInt(b[6]), arr[i]]));
        rsiSnTs   = [...rsiSnByTs.keys()].sort((a, b) => a - b);
    }

    // ADX / DMI — temporalidad y modo configurables (idéntico al backtest).
    const adxTf_sn = ['1m', '5m', '15m', '1h', '4h', '1d'].includes(p.adxTf) ? p.adxTf : '15m';
    const adxMode_sn = p.adxMode === 'dmi' ? 'dmi' : 'adx';
    const dmiLen_sn = p.dmiLength || 14;
    const adxSmooth_sn = p.adxSmoothing || 14;
    let adxValue = null, diPlusVal_sn = null, diMinusVal_sn = null;
    if (adxMode_sn === 'dmi') {
        if (adxTf_sn === '1m') {
            const d = calcDMI(bars1m.map(b => parseFloat(b[2])), bars1m.map(b => parseFloat(b[3])), c1m, dmiLen_sn, adxSmooth_sn);
            diPlusVal_sn = d.plusDI[bars1m.length - 1];
            diMinusVal_sn = d.minusDI[bars1m.length - 1];
            adxValue = d.adx[bars1m.length - 1];
        } else {
            const barsDmi = barsPorTf_sn(adxTf_sn);
            const d = calcDMI(barsDmi.map(b => parseFloat(b[2])), barsDmi.map(b => parseFloat(b[3])), barsDmi.map(b => parseFloat(b[4])), dmiLen_sn, adxSmooth_sn);
            const tsArr = barsDmi.map(b => parseInt(b[6])).sort((a, b) => a - b);
            const lastCloseTs = parseInt(bars1m[bars1m.length - 1][6]);
            diPlusVal_sn = lookupHTF(tsArr, new Map(barsDmi.map((b, idx) => [parseInt(b[6]), d.plusDI[idx]])), lastCloseTs);
            diMinusVal_sn = lookupHTF(tsArr, new Map(barsDmi.map((b, idx) => [parseInt(b[6]), d.minusDI[idx]])), lastCloseTs);
            adxValue = lookupHTF(tsArr, new Map(barsDmi.map((b, idx) => [parseInt(b[6]), d.adx[idx]])), lastCloseTs);
        }
    } else if (adxTf_sn === '1m') {
        adxValue = calcADX(bars1m.map(b => parseFloat(b[2])), bars1m.map(b => parseFloat(b[3])), c1m)[bars1m.length - 1];
    } else {
        const barsAdx = barsPorTf_sn(adxTf_sn);
        const arr = calcADX(barsAdx.map(b => parseFloat(b[2])), barsAdx.map(b => parseFloat(b[3])), barsAdx.map(b => parseFloat(b[4])));
        const adxByTs_sn = new Map(barsAdx.map((b, idx) => [parseInt(b[6]), arr[idx]]));
        const adxTs_sn   = [...adxByTs_sn.keys()].sort((a, b) => a - b);
        adxValue = lookupHTF(adxTs_sn, adxByTs_sn, parseInt(bars1m[bars1m.length - 1][6]));
    }

    // Angulación de EMA — pendiente normalizada por ATR (idéntico al backtest)
    const useEmaAngFilter_sn = p.useEmaAngFilter === true;
    const emaAngTf_sn        = ['1m','5m','15m','1h','4h','1d'].includes(p.emaAngTf) ? p.emaAngTf : '15m';
    const emaAngLen_sn       = p.emaAngLen       || 200;
    const emaAngSlopeBars_sn = p.emaAngSlopeBars || 10;
    const emaAngAtr_sn       = p.emaAngAtr       || 14;
    const emaAngGate_sn      = p.emaAngMode === 'strong'
        ? (p.emaAngStrongSlope ?? 0.60)
        : (p.emaAngMinSlope    ?? 0.25);
    let emaAngSnDirect = null, emaAngSnByTs = null, emaAngSnTs = null;
    if (useEmaAngFilter_sn) {
        if (emaAngTf_sn === '1m') {
            emaAngSnDirect = calcEMAangSlope(c1m, bars1m.map(b => parseFloat(b[2])), bars1m.map(b => parseFloat(b[3])), emaAngLen_sn, emaAngAtr_sn, emaAngSlopeBars_sn);
        } else {
            const barsAng = barsPorTf_sn(emaAngTf_sn);
            const cAng = barsAng.map(b => parseFloat(b[4]));
            const hAng = barsAng.map(b => parseFloat(b[2]));
            const lAng = barsAng.map(b => parseFloat(b[3]));
            const arr = calcEMAangSlope(cAng, hAng, lAng, emaAngLen_sn, emaAngAtr_sn, emaAngSlopeBars_sn);
            emaAngSnByTs = new Map(barsAng.map((b, i) => [parseInt(b[6]), arr[i]]));
            emaAngSnTs   = [...emaAngSnByTs.keys()].sort((a, b) => a - b);
        }
    }

    // EMA de Tendencia — sesgo direccional (idéntico al backtest)
    const useEmaTrendFilter_sn = p.useEmaTrendFilter === true;
    const emaTrendTf_sn  = ['1m','5m','15m','1h','4h','1d'].includes(p.emaTrendTf) ? p.emaTrendTf : '1h';
    const emaTrendLen_sn = p.emaTrendLen || 21;
    let emaTrendSnDirect = null, emaTrendSnByTs = null, emaTrendSnTs = null;
    if (useEmaTrendFilter_sn) {
        if (emaTrendTf_sn === '1m') {
            emaTrendSnDirect = calcEMA(c1m, emaTrendLen_sn);
        } else {
            const barsTrend_sn = barsPorTf_sn(emaTrendTf_sn);
            const arr = calcEMA(barsTrend_sn.map(b => parseFloat(b[4])), emaTrendLen_sn);
            emaTrendSnByTs = new Map(barsTrend_sn.map((b, i) => [parseInt(b[6]), arr[i]]));
            emaTrendSnTs   = [...emaTrendSnByTs.keys()].sort((a, b) => a - b);
        }
    }

    // VWAP — configurable timeframe y sesión
    const vwapTf_sn      = ['1m','5m','15m','1h','4h','1d'].includes(p.vwapTf) ? p.vwapTf : '5m';
    const vwapSession_sn = p.vwapSession || 'daily';
    let vwapDirect_sn = null, vwapByTs_sn = null, tsVwap_sn = null;
    if (p.useVwapFilter) {
        if (vwapTf_sn === '1m') {
            vwapDirect_sn = calcVWAP(bars1m, vwapSession_sn);
        } else {
            const barsVwap_sn = barsPorTf_sn(vwapTf_sn);
            const vals = calcVWAP(barsVwap_sn, vwapSession_sn);
            vwapByTs_sn = new Map(barsVwap_sn.map((b, idx) => [parseInt(b[6]), vals[idx]]));
            tsVwap_sn   = [...vwapByTs_sn.keys()].sort((a, b) => a - b);
        }
    }

    // MACD — configurable período (fast/slow/signal) y temporalidad
    const macdFast_sn   = p.macdFast   || 12;
    const macdSlow_sn   = p.macdSlow   || 26;
    const macdSignal_sn = p.macdSignal || 9;
    const macdTf_sn     = ['1m','5m','15m','1h','4h','1d'].includes(p.macdTf) ? p.macdTf : '5m';
    const useMacdFilter_sn = p.useMacdFilter !== false;  // default ON (compat. estrategias previas)
    let macdSnDirect = null, macdSnByTs = null, macdSnTs = null;
    if (macdTf_sn === '1m') {
        const { macd: mArr, signal: sArr } = calcMACDArr(c1m, macdFast_sn, macdSlow_sn, macdSignal_sn);
        macdSnDirect = mArr.map((m, idx) => ({ macd: m, sig: sArr[idx] }));
    } else {
        const barsMacd = barsPorTf_sn(macdTf_sn);
        const closesMacd = macdTf_sn === '5m' ? c5m_sn : macdTf_sn === '15m' ? c15m_sn : barsMacd.map(b => parseFloat(b[4]));
        const { macd: mArr, signal: sArr } = calcMACDArr(closesMacd, macdFast_sn, macdSlow_sn, macdSignal_sn);
        macdSnByTs = new Map(barsMacd.map((b, i) => [parseInt(b[6]), { macd: mArr[i], sig: sArr[i] }]));
        macdSnTs   = [...macdSnByTs.keys()].sort((a, b) => a - b);
    }

    const i     = bars1m.length - 1;
    const bar   = bars1m[i];
    const ts    = parseInt(bar[0]);
    const tsClose = parseInt(bar[6]); // instante real de la decisión (cierre de la vela 1m)
    const close = parseFloat(bar[4]);

    const alignVals = pbEMAConfig.map(({ period, tf }) => {
        if (tf === '1m') return pbSn1m[period]?.[i] ?? null;
        const idx = pbSnHTF[tf]?.[period];
        return idx ? lookupHTF(idx.ts, idx.map, tsClose) : null;
    });
    if (alignVals.some(v => !v)) return { signal: null, reason: 'emas_no_calentadas', indicadores: {} };
    // El alineamiento se evalúa por período (de la EMA más chica a la más grande),
    // no por el orden en que el usuario cargó la lista en la UI.
    const alignValsOrdered = pbEMAConfig
        .map(({ period }, idx) => ({ period, val: alignVals[idx] }))
        .sort((a, b) => a.period - b.period)
        .map(x => x.val);

    const rsiLookup  = rsiTf_sn  === '1m' ? rsiSnDirect[i]  : lookupHTF(rsiSnTs,  rsiSnByTs,  tsClose);
    const macdLookup = macdTf_sn === '1m' ? macdSnDirect[i] : lookupHTF(macdSnTs, macdSnByTs, tsClose);
    if (!macdLookup || macdLookup.macd == null || macdLookup.sig == null)
        return { signal: null, reason: 'macd_no_calentado', indicadores: {} };
    // Coherencia con el backtest: si el RSI no está calentado, no se evalúa señal
    // (el backtest saltea esa vela en vez de asumir un valor neutro de 50).
    if (rsiLookup == null)
        return { signal: null, reason: 'rsi_no_calentado', indicadores: {} };
    const rsiVal = rsiLookup;
    const macd5 = macdLookup.macd;
    const sig5  = macdLookup.sig;

    const argDate  = new Date(ts - 3 * 3600000); // horario Argentina (UTC-3)
    const barHour  = argDate.getUTCHours();
    const argDay   = argDate.getUTCDay(); // 0=Dom, 6=Sáb
    const dayOk_sn = p.useDayFilter
        ? !!(Array.isArray(p.tradeDays) && p.tradeDays[argDay])
        : (p.operaFinDeSemana || (argDay !== 0 && argDay !== 6));
    const horarioOk = barHour >= (p.startHour ?? 9) && barHour < (p.endHour ?? 20) && dayOk_sn;

    const above     = alignVals.every(v => close > v);
    const below     = alignVals.every(v => close < v);
    const bullAlign = alignValsOrdered.length < 2 || alignValsOrdered.every((v, j) => j === 0 || alignValsOrdered[j-1] > v);
    const bearAlign = alignValsOrdered.length < 2 || alignValsOrdered.every((v, j) => j === 0 || alignValsOrdered[j-1] < v);

    const pbSnVals = alignVals;
    const nearEMA = !p.usePullbackFilter || (pbSnVals.length > 0 && pbSnVals.some(e =>
        Math.abs(close - e) / close * 100 <= (p.pullbackPerc ?? 0.2)
    ));

    // Velas sin taker_buy_base (b[9] null, BingX) aportan delta 0 — ver deltaPfx.
    const deltaSlice   = bars1m.slice(-(p.deltaVelas ?? 3));
    const deltaRolling = deltaSlice.reduce((s, b) => {
        const totalVol = parseFloat(b[5]);
        const buyVol   = b[9] == null ? null : parseFloat(b[9]);
        return s + (Number.isFinite(buyVol) ? 2 * buyVol - totalVol : 0);
    }, 0);
    const deltaOkLong  = !p.useDeltaFilter || deltaRolling > 0;
    const deltaOkShort = !p.useDeltaFilter || deltaRolling < 0;

    // CVD slope — net taker flow acumulado en los últimos cvdLookback velas de 1m.
    // Comparte la misma fuente de datos que deltaRolling pero con una ventana más larga
    // para capturar la dirección del order flow en el contexto de velas recientes.
    const useCVDFilter_sn = p.useCVDFilter === true;
    const cvdLookback_sn  = p.cvdLookback || 20;
    let cvdSlope_sn = null;
    if (useCVDFilter_sn) {
        const start = Math.max(0, bars1m.length - cvdLookback_sn);
        let acc = 0;
        for (let k = start; k < bars1m.length; k++) {
            const bv = bars1m[k][9] == null ? null : parseFloat(bars1m[k][9]);
            acc += Number.isFinite(bv) ? 2 * bv - parseFloat(bars1m[k][5]) : 0;
        }
        cvdSlope_sn = acc;
    }
    const cvdOkLong_sn  = !useCVDFilter_sn || (cvdSlope_sn !== null && cvdSlope_sn > 0);
    const cvdOkShort_sn = !useCVDFilter_sn || (cvdSlope_sn !== null && cvdSlope_sn < 0);

    // Ventana de ballenas anclada al CIERRE de la última vela 1m (tsClose), igual que el sliding
    // window del backtest [tsClose - windowMs, tsClose]. Antes se anclaba a Date.now(), así que si
    // el poll caía lejos del cierre de vela la ventana no coincidía con la del backtest y la señal
    // divergía (el backtest abría con ballenas que el vivo ya no contaba, o viceversa).
    const windowMs = (p.whaleWindow ?? 30) * 60000;
    const whaleDelta = whalesArr
        .filter(w => { const t = parseFloat(w.ts_sec) * 1000; return t >= tsClose - windowMs && t <= tsClose; })
        .reduce((s, w) => s + (w.es_venta ? -parseFloat(w.cantidad) : parseFloat(w.cantidad)), 0);
    const whaleOkLong  = !p.useWhaleFilter || whaleDelta > 0;
    const whaleOkShort = !p.useWhaleFilter || whaleDelta < 0;

    const alignLong  = !p.useEmaAlignment || bullAlign;
    const alignShort = !p.useEmaAlignment || bearAlign;

    const adxOkLong_sn  = !p.useADXFilter || (adxMode_sn === 'dmi'
        ? (diPlusVal_sn != null && diPlusVal_sn >= (p.diPlusMin ?? 25))
        : (adxValue != null && adxValue >= (p.adxThreshold ?? 25)));
    const adxOkShort_sn = !p.useADXFilter || (adxMode_sn === 'dmi'
        ? (diMinusVal_sn != null && diMinusVal_sn >= (p.diMinusMin ?? 25))
        : (adxValue != null && adxValue >= (p.adxThreshold ?? 25)));

    // EMAs multi-timeframe (grupo TW) — idéntico a lib/backtest-core.js
    let twOkLong_sn = true, twOkShort_sn = true;
    if (p.useTwEmasFilter === true) {
        const high_sn = parseFloat(bar[2]), low_sn = parseFloat(bar[3]);
        const twVals_sn = (tf, fL, mL, sL) => {
            if (tf === '1m') return [calcEMA(c1m, fL)[i] ?? null, calcEMA(c1m, mL)[i] ?? null, calcEMA(c1m, sL)[i] ?? null];
            const b = barsPorTf_sn(tf);
            const cX = b.map(x => parseFloat(x[4]));
            const tsArr = b.map(x => parseInt(x[6])).sort((a, c) => a - c);
            return [fL, mL, sL].map(len => {
                const e = calcEMA(cX, len);
                return lookupHTF(tsArr, new Map(b.map((x, idx) => [parseInt(x[6]), e[idx]])), tsClose);
            });
        };
        const ctf = ['1m', '5m', '15m', '1h'].includes(p.twChartTf) ? p.twChartTf : '5m';
        const [cf, cm, cs] = twVals_sn(ctf, p.twChartFast || 21, p.twChartMid || 35, p.twChartSlow || 50);
        if (cf == null || cm == null || cs == null) { twOkLong_sn = false; twOkShort_sn = false; }
        else {
            if (p.twUseAlign !== false) {
                twOkLong_sn  = twOkLong_sn  && cf > cm && cm > cs;
                twOkShort_sn = twOkShort_sn && cf < cm && cm < cs;
            }
            if (p.twUseSlowClose) {
                twOkLong_sn  = twOkLong_sn  && close > cs;
                twOkShort_sn = twOkShort_sn && close < cs;
            }
            if (p.twUsePullback) {
                const maxD = p.twPullbackPerc ?? 0.40;
                const dl = Math.min(Math.abs(low_sn - cf) / cf, Math.abs(low_sn - cm) / cm, Math.abs(low_sn - cs) / cs) * 100;
                const dh = Math.min(Math.abs(high_sn - cf) / cf, Math.abs(high_sn - cm) / cm, Math.abs(high_sn - cs) / cs) * 100;
                twOkLong_sn  = twOkLong_sn  && dl <= maxD;
                twOkShort_sn = twOkShort_sn && dh <= maxD;
            }
        }
        if (p.twUse15) {
            const [a, b2, c2] = twVals_sn('15m', p.tw15Fast || 21, p.tw15Mid || 35, p.tw15Slow || 50);
            const listo = a != null && b2 != null && c2 != null;
            twOkLong_sn  = twOkLong_sn  && listo && a > b2 && b2 > c2;
            twOkShort_sn = twOkShort_sn && listo && a < b2 && b2 < c2;
        }
        if (p.twUse1h) {
            const [a, b2, c2] = twVals_sn('1h', p.tw1hFast || 21, p.tw1hMid || 35, p.tw1hSlow || 50);
            const listo = a != null && b2 != null && c2 != null;
            twOkLong_sn  = twOkLong_sn  && listo && a > b2 && b2 > c2;
            twOkShort_sn = twOkShort_sn && listo && a < b2 && b2 < c2;
        }
    }

    // VWAP — dirección y/o pullback
    const vwapVal_sn = !p.useVwapFilter ? null
        : vwapTf_sn === '1m' ? vwapDirect_sn[i] : lookupHTF(tsVwap_sn, vwapByTs_sn, tsClose);
    const vwapOkLong_sn  = !p.useVwapFilter || (vwapVal_sn !== null &&
        (!p.vwapUseDirection || close > vwapVal_sn) &&
        (!p.vwapUsePullback  || Math.abs(close - vwapVal_sn) / close * 100 <= (p.vwapPullbackPerc ?? 0.3))
    );
    const vwapOkShort_sn = !p.useVwapFilter || (vwapVal_sn !== null &&
        (!p.vwapUseDirection || close < vwapVal_sn) &&
        (!p.vwapUsePullback  || Math.abs(close - vwapVal_sn) / close * 100 <= (p.vwapPullbackPerc ?? 0.3))
    );

    // Angulación de EMA — pendiente de la EMA en su temporalidad propia
    const emaAngSlope_sn = !useEmaAngFilter_sn ? null
        : emaAngTf_sn === '1m' ? emaAngSnDirect[i] : lookupHTF(emaAngSnTs, emaAngSnByTs, tsClose);
    const emaAngOkLong_sn  = !useEmaAngFilter_sn || (emaAngSlope_sn !== null && emaAngSlope_sn >=  emaAngGate_sn);
    const emaAngOkShort_sn = !useEmaAngFilter_sn || (emaAngSlope_sn !== null && emaAngSlope_sn <= -emaAngGate_sn);

    // EMA de Tendencia — sesgo direccional según la posición del precio respecto a la EMA
    const emaTrendVal_sn = !useEmaTrendFilter_sn ? null
        : emaTrendTf_sn === '1m' ? emaTrendSnDirect[i] : lookupHTF(emaTrendSnTs, emaTrendSnByTs, tsClose);
    const emaTrendOkLong_sn  = !useEmaTrendFilter_sn || (emaTrendVal_sn !== null && close > emaTrendVal_sn);
    const emaTrendOkShort_sn = !useEmaTrendFilter_sn || (emaTrendVal_sn !== null && close < emaTrendVal_sn);

    // Open Interest — confirma que el OI viene subiendo (idéntico al backtest). Aplica a ambos lados.
    const useOIFilter_sn = p.useOIFilter === true;
    const oiLookbackMs_sn = (p.oiLookbackMin || 30) * 60000;
    const oiThreshold_sn  = Number.isFinite(p.oiThreshold) ? p.oiThreshold : 0.5;
    let oiSlope_sn = null, oiOk_sn = !useOIFilter_sn;
    if (useOIFilter_sn && Array.isArray(oiArr) && oiArr.length) {
        const oiByTs_sn = new Map();
        for (const o of oiArr) oiByTs_sn.set(Number(o.tiempo) * 1000, parseFloat(o.valor));
        const oiTs_sn = [...oiByTs_sn.keys()].sort((a, b) => a - b);
        const oiNow  = lookupHTF(oiTs_sn, oiByTs_sn, tsClose);
        const oiPast = lookupHTF(oiTs_sn, oiByTs_sn, tsClose - oiLookbackMs_sn);
        if (oiNow != null && oiPast != null && oiPast > 0) {
            oiSlope_sn = (oiNow - oiPast) / oiPast * 100;
            oiOk_sn = oiSlope_sn >= oiThreshold_sn;
        }
    }

    // Posicionamiento de traders — por nivel del ratio (idéntico al backtest).
    const useTopTraderFilter_sn = p.useTopTraderFilter === true;
    const useRetailFilter_sn    = p.useRetailFilter === true;
    const useTopSlopeFilter_sn  = p.useTopSlopeFilter === true;
    const topSlopeLookbackMs_sn = (p.topSlopeLookbackMin ?? 15) * 60000;
    const topTraderRatio_sn = Number.isFinite(p.topTraderRatio) ? p.topTraderRatio : 1.05;
    const retailExtreme_sn  = Number.isFinite(p.retailExtreme)  ? p.retailExtreme  : 2.0;
    let topRatioVal_sn = null, globRatioVal_sn = null;
    if ((useTopTraderFilter_sn || useRetailFilter_sn || useTopSlopeFilter_sn) && Array.isArray(lsArr) && lsArr.length) {
        const topByTs_sn = new Map(), globByTs_sn = new Map();
        for (const r of lsArr) {
            const tms = Number(r.tiempo) * 1000;
            if (r.top_pos    != null) topByTs_sn.set(tms, parseFloat(r.top_pos));
            if (r.global_acc != null) globByTs_sn.set(tms, parseFloat(r.global_acc));
        }
        const topTs_sn  = [...topByTs_sn.keys()].sort((a, b) => a - b);
        const globTs_sn = [...globByTs_sn.keys()].sort((a, b) => a - b);
        if ((useTopTraderFilter_sn || useTopSlopeFilter_sn) && topTs_sn.length) topRatioVal_sn  = lookupHTF(topTs_sn,  topByTs_sn,  tsClose);
        if (useRetailFilter_sn    && globTs_sn.length) globRatioVal_sn = lookupHTF(globTs_sn, globByTs_sn, tsClose);
    }
    const topOkLong_sn    = !useTopTraderFilter_sn || (topRatioVal_sn  != null && topRatioVal_sn  >= topTraderRatio_sn);
    const topOkShort_sn   = !useTopTraderFilter_sn || (topRatioVal_sn  != null && topRatioVal_sn  <= 1 / topTraderRatio_sn);
    const retailOkLong_sn  = !useRetailFilter_sn || (globRatioVal_sn != null && globRatioVal_sn <= retailExtreme_sn);
    const retailOkShort_sn = !useRetailFilter_sn || (globRatioVal_sn != null && globRatioVal_sn >= 1 / retailExtreme_sn);

    // Pendiente del ratio de top traders — smart money acumulando AHORA vs hace N minutos.
    let topSlopeVal_sn = null;
    if (useTopSlopeFilter_sn && topRatioVal_sn != null) {
        const topByTs_temp = new Map(), topTs_temp = [];
        if (Array.isArray(lsArr)) {
            for (const r of lsArr) {
                if (r.top_pos != null) { const t = Number(r.tiempo) * 1000; topByTs_temp.set(t, parseFloat(r.top_pos)); topTs_temp.push(t); }
            }
            topTs_temp.sort((a, b) => a - b);
        }
        const topPast_sn = topTs_temp.length ? lookupHTF(topTs_temp, topByTs_temp, tsClose - topSlopeLookbackMs_sn) : null;
        topSlopeVal_sn = topPast_sn != null ? topRatioVal_sn - topPast_sn : null;
    }
    const topSlopeOkLong_sn  = !useTopSlopeFilter_sn || (topSlopeVal_sn !== null && topSlopeVal_sn >  (p.topSlopeMin ?? 0));
    const topSlopeOkShort_sn = !useTopSlopeFilter_sn || (topSlopeVal_sn !== null && topSlopeVal_sn < -(p.topSlopeMin ?? 0));

    let signal = null;
    if (p.enableLongs !== false && horarioOk && above && alignLong && (!useRsiFilter_sn || rsiVal >= rsiLongMin_sn) && (!useMacdFilter_sn || macd5 > sig5) && nearEMA && deltaOkLong && whaleOkLong && adxOkLong_sn && twOkLong_sn && vwapOkLong_sn && emaAngOkLong_sn && emaTrendOkLong_sn && oiOk_sn && topOkLong_sn && retailOkLong_sn && topSlopeOkLong_sn && cvdOkLong_sn)
        signal = 'long';
    else if (p.enableShorts !== false && horarioOk && below && alignShort && (!useRsiFilter_sn || rsiVal <= rsiShortMax_sn) && (!useMacdFilter_sn || macd5 < sig5) && nearEMA && deltaOkShort && whaleOkShort && adxOkShort_sn && twOkShort_sn && vwapOkShort_sn && emaAngOkShort_sn && emaTrendOkShort_sn && oiOk_sn && topOkShort_sn && retailOkShort_sn && topSlopeOkShort_sn && cvdOkShort_sn)
        signal = 'short';

    const tpPerc = p.tpPerc ?? 0.5;
    const slPerc = p.slPerc ?? 1.0;
    const stopType = p.stopType ?? 'Porcentaje';

    const tp = signal === 'long'  ? close * (1 + tpPerc / 100) :
               signal === 'short' ? close * (1 - tpPerc / 100) : null;

    let sl = null;
    if (signal) {
        if (stopType === 'Porcentaje') {
            sl = signal === 'long' ? close * (1 - slPerc / 100) : close * (1 + slPerc / 100);
        } else {
            const stopCfgs_sl = Array.isArray(p.stopEMAs) && p.stopEMAs.length
                ? p.stopEMAs : [{ period:200, tf:'1m' }, { period:500, tf:'1m' }];
            const stopVals_sl = stopCfgs_sl.map(({ period, tf }) => {
                if (tf === '1m') return calcEMA(c1m, period)[i];
                const bars = barsPorTf_sn(tf);
                const vals = calcEMA(bars.map(b => parseFloat(b[4])), period);
                const map = new Map(bars.map((b, idx) => [parseInt(b[6]), vals[idx]]));
                const tsArr = bars.map(b => parseInt(b[6])).sort((a,b) => a-b);
                return lookupHTF(tsArr, map, tsClose);
            }).filter(v => v != null);
            sl = signal === 'long'
                ? (stopVals_sl.length ? Math.max(...stopVals_sl) : close * 0.99)
                : (stopVals_sl.length ? Math.min(...stopVals_sl) : close * 1.01);
        }
    }

    return {
        signal, timestamp: ts, entry: close, tp, sl,
        indicadores: { rsi15: rsiVal, rsiTf: rsiTf_sn, macd5, macdTf: macdTf_sn, adx: adxValue, adxTf: adxTf_sn, adxMode: adxMode_sn, diPlus: diPlusVal_sn, diMinus: diMinusVal_sn, vwap: vwapVal_sn, vwapTf: vwapTf_sn, emaAngSlope: emaAngSlope_sn, emaAngTf: emaAngTf_sn, oiSlope: oiSlope_sn, topRatio: topRatioVal_sn, topSlope: topSlopeVal_sn, globalRatio: globRatioVal_sn, cvdSlope: cvdSlope_sn, horarioOk, above, below, nearEMA, deltaRolling, whaleDelta, alignVals }
    };
}

// ── Ticker de Notificaciones WhatsApp ─────────────────────────────────────
async function tickWsppNotificaciones() {
    try {
        const cfgs = await pool.query(
            `SELECT w.id, w.usuario_id, w.estrategia, w.tipo_senal, w.canal, w.exchange_datos,
                    w.webhook_url, w.telefono, w.discord_webhook_url, w.ultima_senal_enviada
             FROM wspp_notificaciones w
             WHERE w.activo = true
               AND w.webhook_url IS NOT NULL AND w.webhook_url <> ''
               AND (
                     (w.canal = 'discord' AND w.discord_webhook_url IS NOT NULL AND w.discord_webhook_url <> '')
                  OR (w.canal <> 'discord' AND w.telefono IS NOT NULL AND w.telefono <> '')
               )`
        );
        if (!cfgs.rows.length) return;

        // Se agrupa por exchange de DATOS elegido en cada config (NULL = el global del server,
        // ver EXCHANGE_ACTIVO) para descargar klines una sola vez por grupo — mismo criterio que
        // ejecutarAutoTrading, así cada usuario puede recibir alertas con datos de un exchange
        // distinto al que tiene configurado el proceso.
        const porExchange = new Map(); // exchangeName -> [cfgs]
        for (const cfg of cfgs.rows) {
            const nombre = cfg.exchange_datos || exch.name;
            if (!porExchange.has(nombre)) porExchange.set(nombre, []);
            porExchange.get(nombre).push(cfg);
        }

        for (const [nombre, grupo] of porExchange) {
            let ex;
            try { ex = getExchange(nombre); }
            catch (e) { console.warn(`[WSPP] Exchange de datos desconocido "${nombre}":`, e.message); continue; }

            const [bars1m, bars5m, bars15m, bars1h, bars4h, bars1d] = await Promise.all([
                fetchKlinesBatch('1m', 6000, ex),
                fetchKlinesBatch('5m', 800, ex),
                fetchKlinesBatch('15m', 800, ex),
                fetchKlinesBatch('1h', 600, ex),
                fetchKlinesBatch('4h', 600, ex),
                fetchKlinesBatch('1d', 600, ex),
            ]);
            // Igual que en ejecutarAutoTrading: sin esto, los filtros de delta/CVD en BingX
            // evaluarían NaN y las notificaciones nunca dispararían.
            await completarDeltaFaltante(bars1m, ex);
            const velas = { bars1m, bars5m, bars15m, bars1h, bars4h, bars1d };

            for (const cfg of grupo) {
                try {
                    const stratRes = await pool.query(
                        'SELECT params FROM estrategias_guardadas WHERE usuario_id=$1 AND nombre=$2',
                        [cfg.usuario_id, cfg.estrategia]
                    );
                    if (!stratRes.rows.length) continue;
                    const p = stratRes.rows[0].params;

                    const [whaleRes, oiRes, lsRes] = await Promise.all([
                        pool.query(
                            `SELECT EXTRACT(EPOCH FROM fecha) as ts_sec, cantidad, es_venta
                             FROM ballenas WHERE fecha >= NOW() - make_interval(mins => $1) AND cantidad >= $2 AND exchange = $3 ORDER BY fecha ASC`,
                            [(parseInt(p.whaleWindow) || 30) + 5, p.whaleMinBTC || 5, ex.name]
                        ),
                        p.useOIFilter
                            ? pool.query('SELECT tiempo, valor FROM open_interest WHERE tiempo >= EXTRACT(EPOCH FROM NOW())::bigint - $1 AND exchange = $2 ORDER BY tiempo ASC', [((parseInt(p.oiLookbackMin) || 30) + 10) * 60, ex.name])
                            : Promise.resolve({ rows: [] }),
                        (p.useTopTraderFilter || p.useRetailFilter || p.useTopSlopeFilter)
                            ? pool.query('SELECT tiempo, top_pos, global_acc FROM long_short_ratio WHERE tiempo >= EXTRACT(EPOCH FROM NOW())::bigint - $1 ORDER BY tiempo ASC', [Math.max(1800, ((parseInt(p.topSlopeLookbackMin) || 15) + 10) * 60)])
                            : Promise.resolve({ rows: [] }),
                    ]);

                    const resultado = evaluarSenal(velas, whaleRes.rows, p, oiRes.rows, lsRes.rows);
                    const signal = resultado.signal; // 'long' | 'short' | null

                    if (!signal) {
                        if (cfg.ultima_senal_enviada) {
                            await pool.query('UPDATE wspp_notificaciones SET ultima_senal_enviada=NULL WHERE id=$1', [cfg.id]);
                        }
                        continue;
                    }

                    const tipoSenal = signal === 'long' ? 'compra' : 'venta';
                    const debeNotificar = cfg.tipo_senal === 'ambas' || cfg.tipo_senal === tipoSenal;
                    if (!debeNotificar) continue;

                    // Dedup: no re-notificar mientras la señal sea la misma
                    if (cfg.ultima_senal_enviada === signal) continue;

                    const payload = {
                        estrategia: cfg.estrategia,
                        tipo_senal: tipoSenal,
                        canal:      cfg.canal || 'whatsapp',
                        telefono:   cfg.telefono,
                        discord_webhook_url: cfg.discord_webhook_url,
                        simbolo:    `${ex.symbol} (${ex.name})`,
                        precio:     resultado.entry,
                        timestamp:  Date.now(),
                    };

                    const controller = new AbortController();
                    const timer = setTimeout(() => controller.abort(), 8000);
                    try {
                        const resp = await fetch(cfg.webhook_url, {
                            method: 'POST',
                            headers: { 'Content-Type': 'application/json' },
                            body: JSON.stringify(payload),
                            signal: controller.signal,
                        });
                        if (resp.ok || resp.status < 500) {
                            await pool.query(
                                'UPDATE wspp_notificaciones SET ultima_senal_enviada=$1, ultima_senal_ts=$2 WHERE id=$3',
                                [signal, Date.now(), cfg.id]
                            );
                            const destinoLog = cfg.canal === 'discord' ? cfg.discord_webhook_url : cfg.telefono;
                            console.log(`[WSPP] Notificación enviada: ${signal.toUpperCase()} — "${cfg.estrategia}" (${ex.name}) → ${destinoLog} (${cfg.canal || 'whatsapp'})`);
                        } else {
                            console.warn(`[WSPP] Webhook ${resp.status} para usuario ${cfg.usuario_id}`);
                        }
                    } finally {
                        clearTimeout(timer);
                    }
                } catch (e) {
                    console.warn(`[WSPP] Error en config ${cfg.id}:`, e.message);
                }
            }
        }
    } catch (e) {
        console.error('[WSPP] Error en ticker:', e.message);
    }
}

app.get('/api/estrategia/signal', autenticar, async (req, res) => {
    const { nombre } = req.query;
    if (!nombre) return res.status(400).json({ error: 'nombre requerido' });
    const exVista = exchangeConsultado(req);
    try {
        const stratRes = await pool.query(
            'SELECT params FROM estrategias_guardadas WHERE usuario_id = $1 AND nombre = $2',
            [req.usuario.id, nombre]
        );
        if (stratRes.rows.length === 0) return res.status(404).json({ error: 'Estrategia no encontrada' });
        const p = stratRes.rows[0].params;

        const [bars1m, bars5m, bars15m, bars1h, bars4h, bars1d, whaleRes, oiRes, lsRes] = await Promise.all([
            // Suficientes velas para que EMA/MACD/RSI/ADX (incluso de período alto en HTF)
            // converjan igual que en el backtest y no diverja la señal en vivo
            // (6000 de 1m = ~100 velas 1h derivadas para el ADX 1h). 1h/4h/1d se piden
            // nativas del exchange para tener historial real de warmup.
            fetchKlinesBatch('1m',  6000, exVista),
            fetchKlinesBatch('5m',  800, exVista),
            fetchKlinesBatch('15m', 800, exVista),
            fetchKlinesBatch('1h',  600, exVista),
            fetchKlinesBatch('4h',  600, exVista),
            fetchKlinesBatch('1d',  600, exVista),
            pool.query(
                `SELECT EXTRACT(EPOCH FROM fecha) as ts_sec, cantidad, es_venta
                 FROM ballenas WHERE fecha >= NOW() - make_interval(mins => $1) AND cantidad >= $2 AND exchange = $3 ORDER BY fecha ASC`,
                [(parseInt(p.whaleWindow) || 30) + 5, p.whaleMinBTC || 5, exVista.name]
            ),
            p.useOIFilter
                ? pool.query(
                    'SELECT tiempo, valor FROM open_interest WHERE tiempo >= EXTRACT(EPOCH FROM NOW())::bigint - $1 AND exchange = $2 ORDER BY tiempo ASC',
                    [((parseInt(p.oiLookbackMin) || 30) + 10) * 60, exVista.name]
                  )
                : Promise.resolve({ rows: [] }),
            (p.useTopTraderFilter || p.useRetailFilter || p.useTopSlopeFilter)
                ? pool.query(
                    'SELECT tiempo, top_pos, global_acc FROM long_short_ratio WHERE tiempo >= EXTRACT(EPOCH FROM NOW())::bigint - $1 ORDER BY tiempo ASC',
                    [Math.max(1800, ((parseInt(p.topSlopeLookbackMin) || 15) + 10) * 60)]
                  )
                : Promise.resolve({ rows: [] }),
        ]);

        res.json(evaluarSenal({ bars1m, bars5m, bars15m, bars1h, bars4h, bars1d }, whaleRes.rows, p, oiRes.rows, lsRes.rows));
    } catch (e) {
        console.error('Error signal:', e);
        res.status(500).json({ error: e.message });
    }
});

// ── Estrategias guardadas ──────────────────────────────────────
app.get('/api/estrategias', autenticar, async (req, res) => {
    try {
        // ?todas=1: incluye también las estrategias guardadas por otros usuarios (solo lectura),
        // para el buscador de /estrategias. Sin el flag, comportamiento original: solo las propias
        // (usado por los selectores de señal en vivo / auto-trading, que no soportan compartir).
        const result = req.query.todas === '1'
            ? await pool.query(
                `SELECT e.nombre, e.params, e.actualizado_en, u.username AS propietario,
                        (e.usuario_id = $1) AS es_propia
                 FROM estrategias_guardadas e
                 JOIN usuarios u ON u.id = e.usuario_id
                 ORDER BY es_propia DESC, u.username ASC, e.nombre ASC`,
                [req.usuario.id]
              )
            : await pool.query(
                `SELECT nombre, params, actualizado_en FROM estrategias_guardadas
                 WHERE usuario_id = $1 ORDER BY nombre ASC`,
                [req.usuario.id]
              );
        res.json(result.rows);
    } catch (e) {
        res.status(500).json({ error: e.message });
    }
});

app.post('/api/estrategias', autenticar, async (req, res) => {
    const { nombre, params } = req.body;
    if (!nombre || !nombre.trim()) return res.status(400).json({ error: 'Nombre requerido' });
    if (!params || typeof params !== 'object') return res.status(400).json({ error: 'Parámetros inválidos' });
    const nombreLimpio = nombre.trim().slice(0, 100);
    try {
        await pool.query(
            `INSERT INTO estrategias_guardadas (usuario_id, nombre, params, actualizado_en)
             VALUES ($1, $2, $3, NOW())
             ON CONFLICT (usuario_id, nombre) DO UPDATE SET params = EXCLUDED.params, actualizado_en = NOW()`,
            [req.usuario.id, nombreLimpio, params]
        );
        res.json({ ok: true });
    } catch (e) {
        res.status(500).json({ error: e.message });
    }
});

app.delete('/api/estrategias/:nombre', autenticar, async (req, res) => {
    try {
        const result = await pool.query(
            `DELETE FROM estrategias_guardadas WHERE usuario_id = $1 AND nombre = $2`,
            [req.usuario.id, req.params.nombre]
        );
        if (result.rowCount === 0) return res.status(404).json({ error: 'No encontrada' });
        res.json({ ok: true });
    } catch (e) {
        res.status(500).json({ error: e.message });
    }
});

// ============================================================
// CUENTA DE TRADING (multi-cuenta: una cuenta Binance por usuario)
// ============================================================

// Config de la cuenta del usuario (nunca expone el secret; la api_key va enmascarada).
app.get('/api/mi-cuenta', autenticar, async (req, res) => {
    try {
        const r = await pool.query(
            `SELECT api_key, base_url, margin_type, estrategia_nombre, position_usdt, habilitado, exchange, exchange_datos
             FROM cuentas_trading WHERE usuario_id = $1`,
            [req.usuario.id]
        );
        if (!r.rows.length) return res.json({ configurada: false });
        const c = r.rows[0];
        const ex = getExchange(c.exchange || 'binance');
        res.json({
            configurada:       !!c.api_key,
            api_key_mascara:   enmascararClave(c.api_key),
            exchange:          ex.name,
            exchange_datos:    c.exchange_datos || ex.name,
            base_url:          c.base_url,
            entorno:           String(c.base_url) === ex.trade.baseDemo ? 'demo' : 'real',
            margin_type:       c.margin_type,
            estrategia_nombre: c.estrategia_nombre,
            position_usdt:     c.position_usdt,
            habilitado:        c.habilitado,
        });
    } catch (e) { res.status(500).json({ error: e.message }); }
});

// Guarda/actualiza las claves del broker elegido. El secret se cifra. Valida contra el
// exchange correspondiente antes de guardar.
app.put('/api/mi-cuenta', autenticar, async (req, res) => {
    const apiKey    = (req.body.api_key    || '').trim();
    const apiSecret = (req.body.api_secret || '').trim();
    if (!apiKey || !apiSecret) return res.status(400).json({ error: 'api_key y api_secret requeridos' });
    if (!ENCRYPTION_KEY) return res.status(503).json({ error: 'El servidor no tiene ENCRYPTION_KEY configurada; no se pueden guardar claves de forma segura' });

    // Exchange elegido por el usuario — default al que tenga activo el server, para que no
    // tenga que saber cuál es si sólo usa uno. 'binance' si el valor no es reconocido.
    let ex;
    try { ex = getExchange(req.body.exchange || exch.name); }
    catch (e) { return res.status(400).json({ error: e.message }); }

    // Entorno elegido por el usuario. 'real' opera con plata de verdad; cualquier valor no
    // reconocido cae en demo por seguridad (nunca asumir real sin que lo pidan explícito).
    // BingX: demo (VST) opera sobre el MISMO precio de mercado que real, solo cambia el saldo
    // — a diferencia del testnet de Binance, que es un libro aparte con precio propio.
    const entorno = String(req.body.entorno || 'demo').toLowerCase() === 'real' ? 'real' : 'demo';
    const base = entorno === 'real' ? ex.trade.baseReal : ex.trade.baseDemo;
    try {
        // Verificar las claves contra el exchange antes de persistir (evita guardar claves rotas).
        // Se valida contra la base del entorno elegido: una clave de demo no sirve en real.
        let balance;
        try { balance = await ex.trade.getBalance({ apiKey, secret: apiSecret, base, exchange: ex.name }); }
        catch (e) {
            // El error crudo de Binance/BingX ante clave inválida, IP no autorizada o mismatch
            // de entorno es el mismo código ("Invalid API-key, IP, or permissions for action"),
            // así que ante ese caso puntual se agrega un hint con las 3 causas típicas — en
            // especial la de Binance, donde Testnet y cuenta real son sistemas de claves
            // totalmente separados (a diferencia de BingX, donde demo/real comparten clave).
            let hint = '';
            if (/invalid api-key/i.test(e.message)) {
                hint = ex.name === 'binance'
                    ? ' — revisá: (1) que el Entorno elegido sea el correcto (las claves de Binance Futures Testnet y las de tu cuenta REAL son independientes, no sirve una en el otro sistema); (2) que la API key tenga habilitado "Enable Futures"; (3) si tiene restricción de IP, que incluya la IP de este servidor.'
                    : ' — revisá: (1) que la API key tenga habilitado el trading de futuros; (2) si tiene restricción de IP, que incluya la IP de este servidor.';
            }
            return res.status(400).json({ error: `Las claves no pasaron la verificación con ${ex.name}: ${e.message}${hint}` });
        }

        const secretCifrado = cifrarSecreto(apiSecret);
        await pool.query(
            `INSERT INTO cuentas_trading (usuario_id, api_key, api_secret_cifrado, base_url, exchange)
             VALUES ($1, $2, $3, $4, $5)
             ON CONFLICT (usuario_id) DO UPDATE
                SET api_key = EXCLUDED.api_key,
                    api_secret_cifrado = EXCLUDED.api_secret_cifrado,
                    base_url = EXCLUDED.base_url,
                    exchange = EXCLUDED.exchange`,
            [req.usuario.id, apiKey, secretCifrado, base, ex.name]
        );
        // Deja la cuenta en modo One-way (positionSide 'BOTH' en las órdenes) desde que se
        // vincula, para no depender de que el server la reconfigure recién al reiniciar.
        try {
            await asegurarConfiguracionCuenta({ uid: req.usuario.id, apiKey, secret: apiSecret, base, marginType: 'ISOLATED', exchange: ex.name });
        } catch (_) {}
        res.json({ ok: true, exchange: ex.name, entorno, balance_usdt: balance.wallet });
    } catch (e) { res.status(500).json({ error: e.message }); }
});

// Desvincula la cuenta (borra las claves). Bloqueado si el bot está encendido.
app.delete('/api/mi-cuenta', autenticar, async (req, res) => {
    try {
        const r = await pool.query('SELECT habilitado FROM cuentas_trading WHERE usuario_id = $1', [req.usuario.id]);
        if (r.rows.length && r.rows[0].habilitado) {
            return res.status(409).json({ error: 'Apagá el auto-trading antes de desvincular la cuenta' });
        }
        await pool.query('DELETE FROM cuentas_trading WHERE usuario_id = $1', [req.usuario.id]);
        res.json({ ok: true });
    } catch (e) { res.status(500).json({ error: e.message }); }
});

// Configura estrategia + monto + encendido del bot para la cuenta del usuario.
// Mismo handler que PUT /api/autotrading (ver actualizarConfigAutotrading).
app.put('/api/mi-cuenta/autotrading', autenticar, actualizarConfigAutotrading);

// Estado liviano de la cuenta del usuario (para el indicador en la UI).
app.get('/api/mi-cuenta/status', autenticar, async (req, res) => {
    try {
        const r = await pool.query(
            `SELECT habilitado, estrategia_nombre, ultima_senal, ultima_senal_ts, position_usdt,
                    posicion_lado, posicion_qty, posicion_entry
             FROM cuentas_trading WHERE usuario_id = $1`,
            [req.usuario.id]
        );
        res.json(r.rows[0] || { configurada: false, habilitado: false });
    } catch (e) { res.status(500).json({ error: e.message }); }
});

// Historial de entradas de la cuenta del usuario.
app.get('/api/mi-cuenta/entradas', autenticar, async (req, res) => {
    try {
        const r = await pool.query(
            `SELECT id, ts, lado, precio_entrada, precio_tp, precio_sl,
                    estado, precio_cierre, razon_cierre, ts_cierre
             FROM auto_trading_entradas WHERE usuario_id = $1 ORDER BY ts DESC LIMIT 200`,
            [req.usuario.id]
        );
        res.json(r.rows);
    } catch (e) { res.status(500).json({ error: e.message }); }
});

// Límite de backtests simultáneos: una corrida de 365 días carga ~525k velas 1m más todos
// los indicadores en memoria; varias en paralelo pueden tirar el proceso entero (y con él,
// el auto-trading y los recolectores). Los excedentes reciben 429 y la UI muestra el mensaje.
let backtestsActivos = 0;
const MAX_BACKTESTS_SIMULTANEOS = 2;

app.post('/api/backtest', autenticar, async (req, res) => {
    if (backtestsActivos >= MAX_BACKTESTS_SIMULTANEOS) {
        return res.status(429).json({ error: `Ya hay ${MAX_BACKTESTS_SIMULTANEOS} backtests corriendo; esperá a que terminen y reintentá.` });
    }
    backtestsActivos++;
    try {
        const p = normalizarParams(req.body);
        // Devolver TODOS los trades: la UI muestra los últimos 300 en la tabla/gráfico, pero
        // el botón "Descargar Excel" exporta la lista completa.
        p.maxTradesDevueltos = 1e9;
        // Un offset >= trigger pondría el stop de breakeven en o por encima del precio de
        // disparo: la posición cerraría casi seguro en la vela siguiente. Configuración inválida.
        if (p.useBreakeven && p.breakevenOffset >= p.breakevenTrigger) {
            return res.status(400).json({ error: 'Breakeven: el offset debe ser menor que el % de disparo.' });
        }
        const days = Math.min(Math.max(parseInt(req.body.lookbackDays) || 7, 1), 365);
        const evaluationEnd = Math.floor(Date.now() / 60000) * 60000;
        const periodStart = new Date(evaluationEnd - days * 24 * 60 * 60 * 1000);
        const isTW = p.strategyType === 'tw_mtf';
        const warmupDays = isTW ? Math.min(90, Math.ceil(require('./lib/tw-backtest').warmupMs(p) / 86400000) + 1) : 0;
        const dataDays = days + warmupDays;
        if (isTW) { p._tradeStartTs = periodStart.getTime(); p._endTs = evaluationEnd; }
        // Exchange elegido en /estrategias (default: exchange activo si no viene o es inválido).
        const exVista = exchangeConsultado(req);
        // Fuente de velas: 'bd' (cache local, default) o el exchange elegido (descarga en vivo).
        // El toggle en /estrategias permite comparar ambas para validar que coinciden.
        const fuente = req.body.fuenteDatos === exVista.name ? exVista.name : 'bd';
        const cargarKlines = fuente === exVista.name
            ? (tf, n) => fetchKlinesBatch(tf, n, exVista)
            : (tf)    => fetchKlinesDesdeBD(tf, dataDays, exVista);
        // Serie de OI del período (solo si el filtro está activo). Traemos un poco antes del inicio
        // para que el lookback de las primeras velas tenga muestra previa.
        const oiDesdeSeg = Math.floor((periodStart.getTime() - (p.oiLookbackMin || 30) * 60000) / 1000);
        const [bars1m, bars5m, bars15m, whaleRes, oiRes, lsRes] = await Promise.all([
            cargarKlines('1m',  dataDays * 1440).then(b => fuente === 'bd' || isTW ? b : completarDeltaFaltante(b, exVista)),
            isTW ? Promise.resolve([]) : cargarKlines('5m', days * 288),
            isTW ? Promise.resolve([]) : cargarKlines('15m', days * 96),
            isTW ? Promise.resolve({ rows: [] }) : pool.query(
                `SELECT EXTRACT(EPOCH FROM fecha) as ts_sec, cantidad, es_venta
                 FROM ballenas WHERE fecha >= $1 AND cantidad >= $2 AND exchange = $3 ORDER BY fecha ASC`,
                [periodStart.toISOString(), p.whaleMinBTC, exVista.name]
            ),
            p.useOIFilter
                ? pool.query('SELECT tiempo, valor FROM open_interest WHERE tiempo >= $1 AND exchange = $2 ORDER BY tiempo ASC', [oiDesdeSeg, exVista.name])
                : Promise.resolve({ rows: [] }),
            (p.useTopTraderFilter || p.useRetailFilter || p.useTopSlopeFilter)
                // Margen extra hacia atrás para que el lookback de la pendiente tenga muestra previa
                // en las primeras velas del período (igual que el OI con oiDesdeSeg).
                ? pool.query('SELECT tiempo, top_pos, global_acc FROM long_short_ratio WHERE tiempo >= $1 ORDER BY tiempo ASC', [Math.floor((periodStart.getTime() - (p.topSlopeLookbackMin + 10) * 60000) / 1000)])
                : Promise.resolve({ rows: [] }),
        ]);
        if (fuente === 'bd' && bars1m.length === 0) {
            throw new Error(`La BD todavía no tiene velas cacheadas (el backfill inicial puede tardar unos minutos). Probá de nuevo en un rato o cambiá la fuente a ${exVista.name}.`);
        }
        const resultado = runBacktest(bars1m, bars5m, bars15m, whaleRes.rows, p, oiRes.rows, lsRes.rows);
        resultado.fuenteDatos = fuente;
        resultado.exchange = exVista.name;
        resultado.barsUsadas = { m1: bars1m.length, m5: bars5m.length, m15: bars15m.length };

        // ── Advertencias de calidad de datos que afectan la validez del backtest ──
        const warnings = resultado.warnings || [];
        if (p.useWhaleFilter) {
            const covRes = await pool.query(
                'SELECT MIN(fecha) AS primera FROM ballenas WHERE cantidad >= $1 AND exchange = $2',
                [p.whaleMinBTC, exVista.name]
            );
            const primera = covRes.rows[0] && covRes.rows[0].primera ? new Date(covRes.rows[0].primera) : null;
            if (!primera) {
                warnings.push('Filtro de Ballenas activo pero no hay datos de ballenas guardados para ese mínimo de BTC: ningún trade pasará el filtro.');
            } else if (primera.getTime() > periodStart.getTime()) {
                const diasCubiertos = Math.max(0, (Date.now() - primera.getTime()) / 86400000);
                warnings.push(`Filtro de Ballenas activo: solo hay datos desde ${primera.toISOString().slice(0, 16).replace('T', ' ')} UTC (~${diasCubiertos.toFixed(1)} días). El tramo anterior del período NO genera trades; las métricas reflejan solo el subperíodo con cobertura de ballenas.`);
            }
            if (p.whaleMinBTC < limiteGuardadoBD) {
                warnings.push(`El "Mínimo BTC" del filtro (${p.whaleMinBTC}) es menor que el umbral de guardado en BD (${limiteGuardadoBD} BTC): solo existen trades ≥ ${limiteGuardadoBD} BTC, por lo que el filtro corre con datos incompletos.`);
            }
        }
        if (p.useOIFilter) {
            const oiCov = await pool.query('SELECT MIN(tiempo) AS primera, COUNT(*)::int AS n FROM open_interest WHERE exchange = $1', [exVista.name]);
            const primeraOI = oiCov.rows[0] && oiCov.rows[0].primera ? Number(oiCov.rows[0].primera) * 1000 : null;
            if (!primeraOI || oiCov.rows[0].n === 0) {
                warnings.push('Filtro de Open Interest activo pero no hay datos de OI guardados: ningún trade pasará el filtro.');
            } else if (primeraOI > periodStart.getTime()) {
                const diasCubiertos = Math.max(0, (Date.now() - primeraOI) / 86400000);
                const motivo = exVista.name === 'binance'
                    ? 'Binance solo expone OI de los últimos ~30 días'
                    : `${exVista.name} no expone histórico de OI, solo se acumula desde que el collector arrancó`;
                warnings.push(`Filtro de Open Interest activo: solo hay datos de OI desde ${new Date(primeraOI).toISOString().slice(0, 16).replace('T', ' ')} UTC (~${diasCubiertos.toFixed(1)} días). ${motivo}, así que el tramo anterior del período NO genera trades; las métricas reflejan solo el subperíodo con cobertura de OI.`);
            }
        }
        if (exVista.name === 'binance' && (p.useTopTraderFilter || p.useRetailFilter || p.useTopSlopeFilter)) {
            const lsCov = await pool.query('SELECT MIN(tiempo) AS primera, COUNT(*)::int AS n FROM long_short_ratio');
            const primeraLS = lsCov.rows[0] && lsCov.rows[0].primera ? Number(lsCov.rows[0].primera) * 1000 : null;
            if (!primeraLS || lsCov.rows[0].n === 0) {
                warnings.push('Filtro de Posicionamiento activo pero no hay datos de ratios guardados: ningún trade pasará el filtro.');
            } else if (primeraLS > periodStart.getTime()) {
                const diasCubiertos = Math.max(0, (Date.now() - primeraLS) / 86400000);
                warnings.push(`Filtro de Posicionamiento activo: solo hay datos de ratios desde ${new Date(primeraLS).toISOString().slice(0, 16).replace('T', ' ')} UTC (~${diasCubiertos.toFixed(1)} días). Binance solo expone los últimos ~30 días, así que el tramo anterior NO genera trades; las métricas reflejan solo el subperíodo con cobertura.`);
            }
        } else if (exVista.name !== 'binance' && (p.useTopTraderFilter || p.useRetailFilter || p.useTopSlopeFilter)) {
            warnings.push(`Filtro de Posicionamiento activo pero ${exVista.name} no expone un endpoint público de long/short ratio: ningún trade pasará este filtro. Desactivalo para operar en ${exVista.name}.`);
        }
        resultado.warnings = warnings;

        res.json(resultado);
    } catch (err) {
        console.error('Error backtest:', err);
        res.status(500).json({ error: err.message || 'Error al ejecutar backtest' });
    } finally {
        backtestsActivos--;
    }
});

// Estado de la cache de velas: cobertura y si el backfill sigue corriendo.
// Velas cacheadas del exchange elegido (?exchange=binance|bingx), en el mismo array shape
// que la API REST de Binance ([t,o,h,l,c,v,closeTime,...]). Reemplaza al fetch directo del
// navegador contra api.binance.com: así el gráfico puede mostrar cualquier exchange soportado
// sin que el browser necesite hablarle a cada API pública por separado. 5m/15m se derivan por
// SQL (fetchKlinesDesdeBD); temporalidades más altas (1h/4h/1d) se agregan en JS desde 1m.
const INTERVALOS_CHART = { '1m': 60000, '5m': 300000, '15m': 900000, '1h': 3600000, '4h': 14400000, '1d': 86400000 };
app.get('/api/klines', autenticar, async (req, res) => {
    const interval = INTERVALOS_CHART[req.query.interval] ? req.query.interval : '1m';
    const limit = Math.min(Math.max(parseInt(req.query.limit) || 1000, 1), 10000);
    // ?activo=NASDAQ100 → velas de un activo de /acciones (tabla propia), no de BTC.
    if (req.query.activo !== undefined) {
        const activo = getActivo(req.query.activo);
        if (!activo) return res.status(400).json({ error: `Activo desconocido: ${req.query.activo}` });
        try { return res.json(await servicioActivos.klines(activo, interval, limit, parseInt(req.query.hasta) || null)); }
        catch (e) { return res.status(500).json({ error: `No se pudieron leer velas de ${activo.id}: ${e.message}` }); }
    }
    const exVista = exchangeConsultado(req);
    try {
        const bucketMs = INTERVALOS_CHART[interval];
        const diasNecesarios = Math.min(Math.ceil((limit * bucketMs) / 86400000) + 1, DIAS_CACHE_KLINES);
        if (interval === '1m' || interval === '5m' || interval === '15m') {
            const velas = await fetchKlinesDesdeBD(interval, diasNecesarios, exVista);
            return res.json(velas.slice(-limit));
        }
        const bars1m = await fetchKlinesDesdeBD('1m', diasNecesarios, exVista);
        const velas = agregarVelas1m(bars1m, bucketMs);
        res.json(velas.slice(-limit));
    } catch (e) {
        res.status(500).json({ error: `No se pudieron leer velas de ${exVista.name}: ${e.message}` });
    }
});

// ── Backtest de /acciones: estrategias de Pine portadas (lib/estrategias-nq.js) ──
const estrategiasNQ = require('./lib/estrategias-nq');
const ESTRATEGIAS_ACCIONES = {
    nq_ema: 'NQ EMA + DI + Pivot Breakout + Press Winners',
    nq_sweep: 'NQ LIQUIDEZ Sweep Reversal + Micro Break',
};
app.get('/api/acciones/estrategias', autenticar, (req, res) => {
    res.json({
        estrategias: Object.entries(ESTRATEGIAS_ACCIONES).map(([id, nombre]) => ({ id, nombre, defaults: estrategiasNQ.DEFAULTS[id] })),
        exitModes: estrategiasNQ.EXIT_MODES, zonas: estrategiasNQ.ZONAS,
    });
});
// Corre el backtest de una estrategia NQ sobre un activo de /acciones. Lo usan /backtest y
// /fondeo. Lanza Error con .status para los errores de validación.
// velas (opcional): { dias, desdeTs, filas } ya leídas, para correr varias variantes sin releer la BD.
async function backtestAcciones(body, velas = null) {
    const activo = getActivo(body && body.activo);
    if (!activo) throw Object.assign(new Error('Activo desconocido.'), { status: 400 });
    const estrategia = String(body.estrategia || '');
    if (!ESTRATEGIAS_ACCIONES[estrategia]) throw Object.assign(new Error('Estrategia desconocida.'), { status: 400 });
    if (backtestsActivos >= MAX_BACKTESTS_SIMULTANEOS) {
        throw Object.assign(new Error(`Ya hay ${MAX_BACKTESTS_SIMULTANEOS} backtests corriendo; esperá a que terminen y reintentá.`), { status: 429 });
    }
    backtestsActivos++;
    try {
        const { dias, desdeTs, filas } = velas || await velasAcciones(activo, body.lookbackDays);
        const r = estrategiasNQ.correrBacktest(estrategia, filas, { ...body, desdeTs });
        if (filas[0][0] > desdeTs) {
            r.warnings.push(`El histórico de ${activo.nombre} empieza el ${new Date(filas[0][0]).toISOString().slice(0, 10)}: el período pedido (${dias} días) se recortó a lo disponible.`);
        }
        r.estrategia = { id: estrategia, nombre: ESTRATEGIAS_ACCIONES[estrategia] };
        r.activo = { id: activo.id, nombre: activo.nombre };
        r.velas = { total: filas.length, desde: filas[0][0], hasta: filas[filas.length - 1][0] };
        return r;
    } finally {
        backtestsActivos--;
    }
}
async function velasAcciones(activo, lookbackDays) {
    const dias = Math.min(Math.max(parseInt(lookbackDays) || 30, 1), 800);
    const desdeTs = Date.now() - dias * 86400000;
    // 7 días extra de calentamiento: la EMA 50 de 1h necesita ~50 velas horarias (más fines
    // de semana sin mercado en la primera parte del histórico).
    const filas = await servicioActivos.filas1m(activo, desdeTs - 7 * 86400000);
    if (!filas.length) throw new Error(`Todavía no hay velas de ${activo.nombre} en la BD.`);
    return { dias, desdeTs, filas };
}
app.post('/api/acciones/backtest', autenticar, async (req, res) => {
    try {
        res.json(await backtestAcciones(req.body || {}));
    } catch (e) {
        if (!e.status) console.error('Error backtest acciones:', e.message);
        res.status(e.status || 400).json({ error: e.message });
    }
});

// ── Simulación de cuenta fondeada (/acciones/fondeo) ──
// Corre el backtest y pasa sus trades, convertidos a P&L de futuros (puntos × $/punto ×
// contratos), por las reglas del challenge/funded (lib/fondeo-sim.js). Los costos del
// backtest (comisión %, slippage %, funding) se anulan: los de futuros van en "tamano".
const fondeoSim = require('./lib/fondeo-sim');
app.get('/api/acciones/fondeo/defaults', autenticar, (req, res) => {
    res.json({ reglas: fondeoSim.REGLAS_DEFAULT, tamano: fondeoSim.TAMANO_DEFAULT, montecarlo: fondeoSim.MC_DEFAULT, combinacion: fondeoSim.COMB_DEFAULT, walkforward: walkforward.WF_DEFAULT, zonas: importarTV.ZONAS });
});
// Una fuente de trades: backtest de una estrategia NQ sobre velas de BingX, o CSV de TradingView
// importado. Devuelve los trades en el formato del backtest (con baseQty por trade).
async function cargarFuenteFondeo(f, body, cierreForzado) {
    if (f.tipo === 'csv') {
        await asegurarTablaImportados();
        const r = await pool.query('SELECT nombre, trades, resumen FROM fondeo_importados WHERE id = $1', [parseInt(f.id, 10) || 0]);
        if (!r.rows.length) { const e = new Error(`No existe el CSV importado "${f.nombre || f.id}"`); e.status = 404; throw e; }
        const x = r.rows[0];
        return { nombre: x.nombre, tipo: 'csv', trades: x.trades, rango: { desde: x.resumen.desde, hasta: x.resumen.hasta }, warnings: [] };
    }
    const bt = await backtestAcciones({ activo: body.activo, estrategia: f.estrategia, params: f.params || {}, lookbackDays: body.lookbackDays,
        commission: 0, slippagePerc: 0, fundingPerc: 0, initialCapital: 100000, posicionTipo: 'monto_fijo', posicionValor: 1000, cierreForzado });
    const baseQty = bt.estrategia.id === 'nq_ema' ? (bt.params.baseQty || 1) : 1;
    const dias = Math.min(Math.max(parseInt(body.lookbackDays) || 30, 1), 800);
    return {
        nombre: f.nombre || bt.estrategia.nombre, tipo: 'backtest', trades: bt.trades.map(t => ({ ...t, baseQty })),
        rango: { desde: Math.max(Date.now() - dias * 86400000, bt.velas.desde), hasta: bt.velas.hasta },
        warnings: bt.warnings, estrategia: bt.estrategia, activo: bt.activo, velas: bt.velas,
    };
}
// Carga las fuentes pedidas (o la estrategia suelta, por compatibilidad) y las combina.
async function fuentesCombinadas(body) {
    const pedidas = Array.isArray(body.fuentes) && body.fuentes.length ? body.fuentes.slice(0, 8)
        : [{ tipo: 'backtest', estrategia: body.estrategia, params: body.params, nombre: body.nombre }];
    const cierreForzado = !!(body.reglas && body.reglas.cierreForzado);
    const fuentes = [];
    for (const f of pedidas) fuentes.push(await cargarFuenteFondeo(f, body, cierreForzado));
    const R = fondeoSim.normalizarReglas(body.reglas);
    return { fuentes, cierreForzado, comb: fondeoSim.combinarFuentes(fuentes, body.combinacion || {}, R.corteDia) };
}
app.post('/api/acciones/fondeo', autenticar, async (req, res) => {
    const body = req.body || {};
    try {
        const { fuentes, cierreForzado, comb } = await fuentesCombinadas(body);
        const sim = fondeoSim.simular(comb.trades, { reglas: body.reglas, tamano: body.tamano, montecarlo: body.montecarlo || null, rango: comb.rango, porFuente: comb.porFuente }, 1);
        const bt0 = fuentes.find(f => f.tipo === 'backtest');
        const warnings = fuentes.flatMap(f => f.warnings.map(w => fuentes.length > 1 ? `${f.nombre}: ${w}` : w));
        if (cierreForzado && fuentes.some(f => f.tipo === 'csv')) warnings.push('El cierre forzado de CME solo se aplica a las estrategias del backtest: los CSV de TradingView se simulan tal como se exportaron.');
        res.json({
            ...sim, warnings, combinacion: { ...comb.opciones, rango: comb.rango },
            estrategia: { nombre: fuentes.length > 1 ? `${fuentes.length} fuentes combinadas` : fuentes[0].tipo === 'csv' ? 'CSV de TradingView' : fuentes[0].estrategia.nombre }, activo: bt0 ? bt0.activo : null, velas: bt0 ? bt0.velas : null,
        });
    } catch (e) {
        if (!e.status) console.error('Error simulación fondeo:', e.message);
        res.status(e.status || 400).json({ error: e.message });
    }
});

// ── Barrido: la misma simulación con distintos valores de hasta 2 reglas ──
// claves: las de las reglas o 'tamano.<clave>'. Cada combinación corre carrera, arranques y un
// Monte Carlo chico (los trades se cargan una sola vez).
const MAX_BARRIDO = 30;
app.post('/api/acciones/fondeo/barrido', autenticar, async (req, res) => {
    const body = req.body || {};
    try {
        const ejes = (Array.isArray(body.barrido) ? body.barrido : []).slice(0, 2).map(e => {
            const tam = String(e.clave || '').startsWith('tamano.');
            const k = tam ? e.clave.slice(7) : e.clave;
            const def = tam ? fondeoSim.TAMANO_DEFAULT[k] : fondeoSim.REGLAS_DEFAULT[k];
            if (typeof def !== 'number') throw Object.assign(new Error(`No se puede barrer "${e.clave}".`), { status: 400 });
            const valores = [...new Set((Array.isArray(e.valores) ? e.valores : []).map(Number).filter(Number.isFinite))].slice(0, 15);
            if (!valores.length) throw Object.assign(new Error(`Faltan valores para "${e.clave}".`), { status: 400 });
            return { clave: e.clave, tam, k, valores };
        });
        if (!ejes.length) return res.status(400).json({ error: 'Elegí al menos una regla para comparar.' });
        let combos = [{}];
        for (const e of ejes) combos = combos.flatMap(c => e.valores.map(v => ({ ...c, [e.clave]: v })));
        if (combos.length > MAX_BARRIDO) return res.status(400).json({ error: `Son ${combos.length} combinaciones; el máximo es ${MAX_BARRIDO}.` });
        const { comb } = await fuentesCombinadas(body);
        const mc = body.montecarlo ? { ...body.montecarlo, simulaciones: Math.min(Number(body.montecarlo.simulaciones) || 2000, 2000) } : null;
        const filas = [];
        for (const c of combos) {
            const reglas = { ...(body.reglas || {}) }, tamano = { ...(body.tamano || {}) };
            for (const e of ejes) (e.tam ? tamano : reglas)[e.k] = c[e.clave];
            const sim = fondeoSim.simular(comb.trades, { reglas, tamano, montecarlo: mc, rango: comb.rango }, 1);
            const k = sim.kpis, a = sim.arranques.resumen, m = sim.montecarlo;
            filas.push({
                valores: c,
                trades: sim.resumenTrades.trades, pnl: sim.resumenTrades.pnlTotal, peorDia: sim.resumenTrades.peorDia,
                passRate: a.passRate, challengeAPago: a.challengeAPago, costoPorPago: a.costoPorPago, ev: a.evPorIntento, netoFunded: a.netoPromedioFunded,
                neto: k.roi, gasto: k.gasto, retiros: k.retiros, bolsillo: k.maxBolsillo, quemadasFunded: k.quemadasFunded, rachaFallidos: k.rachaMaxFallidos,
                mc: m && !m.error ? { probCobro: m.probCobro, p5: m.neto.p5, p50: m.neto.p50, bolsillo95: m.bolsillo.p95 } : null,
            });
            await new Promise(r => setImmediate(r));
        }
        res.json({ ejes: ejes.map(e => ({ clave: e.clave, valores: e.valores })), filas, rango: comb.rango });
    } catch (e) {
        if (!e.status) console.error('Error barrido fondeo:', e.message);
        res.status(e.status || 400).json({ error: e.message });
    }
});

// ── Walk-forward (lib/walkforward.js) ──
// Candidatos = las fuentes pedidas; a las del backtest se les puede variar hasta 2 parámetros
// (grilla). Elige en cada ventana de entrenamiento y opera la de prueba; sobre los trades
// fuera de muestra corre la carrera de fondeo, los arranques y (opcional) el Monte Carlo.
const walkforward = require('./lib/walkforward');
const MAX_CANDIDATOS_WF = 40;
function combinacionesGrilla(grilla, defaults) {
    const ejes = (Array.isArray(grilla) ? grilla : []).slice(0, 2)
        .filter(g => g && Object.prototype.hasOwnProperty.call(defaults, g.clave) && Array.isArray(g.valores) && g.valores.length)
        .map(g => ({ clave: g.clave, valores: [...new Set(g.valores.map(v => typeof defaults[g.clave] === 'number' ? Number(v) : typeof defaults[g.clave] === 'boolean' ? v === true || v === 'true' : String(v)))]
            .filter(v => typeof v !== 'number' || Number.isFinite(v)).slice(0, 20) }));
    let combos = [{}];
    for (const e of ejes) combos = combos.flatMap(c => e.valores.map(v => ({ ...c, [e.clave]: v })));
    return combos;
}
app.post('/api/acciones/fondeo/walkforward', autenticar, async (req, res) => {
    const body = req.body || {};
    try {
        const pedidas = (Array.isArray(body.fuentes) ? body.fuentes : []).slice(0, 8);
        if (!pedidas.length) return res.status(400).json({ error: 'Elegí al menos una fuente.' });
        const R = fondeoSim.normalizarReglas(body.reglas), T = fondeoSim.normalizarTamano(body.tamano);
        const cierreForzado = !!R.cierreForzado;
        // Variantes a correr.
        const tareas = [];
        for (const f of pedidas) {
            if (f.tipo === 'csv') { tareas.push({ f }); continue; }
            const defaults = estrategiasNQ.DEFAULTS[f.estrategia];
            if (!defaults) return res.status(400).json({ error: `Estrategia desconocida en "${f.nombre}".` });
            for (const c of combinacionesGrilla(body.grilla, defaults)) tareas.push({ f, variante: c });
        }
        if (tareas.length > MAX_CANDIDATOS_WF) return res.status(400).json({ error: `La grilla genera ${tareas.length} candidatos; el máximo es ${MAX_CANDIDATOS_WF}.` });
        const candidatos = [], rangos = [];
        let velas = null;
        for (const t of tareas) {
            const nombreVar = t.variante && Object.keys(t.variante).length ? ' · ' + Object.entries(t.variante).map(([k, v]) => `${k}=${v}`).join(', ') : '';
            if (!t.variante) {
                const x = await cargarFuenteFondeo(t.f, body, cierreForzado);
                candidatos.push({ nombre: x.nombre, trades: fondeoSim.aFuturos(x.trades, T, R.corteDia, 1, R.tramosLista.map(t => t.n)) }); rangos.push(x.rango);
                continue;
            }
            if (!velas) velas = await velasAcciones(getActivo(body.activo) || getActivo('NASDAQ100'), body.lookbackDays);
            const bt = await backtestAcciones({ activo: body.activo, estrategia: t.f.estrategia, params: { ...(t.f.params || {}), ...t.variante }, lookbackDays: body.lookbackDays,
                commission: 0, slippagePerc: 0, fundingPerc: 0, initialCapital: 100000, posicionTipo: 'monto_fijo', posicionValor: 1000, cierreForzado }, velas);
            const baseQty = bt.estrategia.id === 'nq_ema' ? (bt.params.baseQty || 1) : 1;
            candidatos.push({ nombre: (t.f.nombre || bt.estrategia.nombre) + nombreVar, trades: fondeoSim.aFuturos(bt.trades.map(x => ({ ...x, baseQty })), T, R.corteDia, 1, R.tramosLista.map(t => t.n)) });
            rangos.push({ desde: Math.max(velas.desdeTs, bt.velas.desde), hasta: bt.velas.hasta });
            await new Promise(r => setImmediate(r));   // no bloquear el servidor entre variantes
        }
        // Período común a todos los candidatos (y desde/hasta de la combinación, si vienen).
        const cb = fondeoSim.normalizarComb(body.combinacion || {});
        let desde = Math.max(...rangos.map(r => r.desde)), hasta = Math.min(...rangos.map(r => r.hasta));
        if (cb.desde) desde = Math.max(desde, Date.parse(cb.desde + 'T03:00:00Z'));
        if (cb.hasta) hasta = Math.min(hasta, Date.parse(cb.hasta + 'T03:00:00Z') + 86400000 - 1);
        if (!(hasta > desde)) return res.status(400).json({ error: 'Las fuentes no comparten un período en común.' });
        const dD = fondeoSim.diaDe(desde, R.corteDia), dH = fondeoSim.diaDe(hasta, R.corteDia);
        candidatos.forEach(c => { c.trades = c.trades.filter(t => t.dia >= dD && t.dia <= dH); });
        const wf = walkforward.walkforward(candidatos, body.walkforward || {}, R, { desde, hasta });
        // Fondeo sobre los trades fuera de muestra.
        const oos = wf.tradesOOS;
        delete wf.tradesOOS;
        const carrera = fondeoSim.simularCarrera(oos, R, true);
        const arranques = fondeoSim.analizarArranques(oos, R);
        const primeraPrueba = wf.pliegues.length ? Date.parse(wf.pliegues[0].prueba.desde + 'T03:00:00Z') : desde;
        const mc = body.montecarlo && oos.length ? fondeoSim.montecarlo(oos, R, body.montecarlo, { desde: primeraPrueba, hasta }) : null;
        res.json({ ...wf, reglas: R, tamano: T, fondeo: { kpis: carrera.kpis, arranques: arranques.resumen, montecarlo: mc } });
    } catch (e) {
        if (!e.status) console.error('Error walk-forward:', e.message);
        res.status(e.status || 400).json({ error: e.message });
    }
});

// CSV de TradingView importados ("Lista de operaciones"), guardados ya convertidos a trades.
const importarTV = require('./lib/importar-tv');
let tablaImportadosLista = null;
function asegurarTablaImportados() {
    if (!tablaImportadosLista) {
        tablaImportadosLista = pool.query(`
            CREATE TABLE IF NOT EXISTS fondeo_importados (
                id SERIAL PRIMARY KEY,
                usuario_id INTEGER REFERENCES usuarios(id) ON DELETE CASCADE,
                nombre VARCHAR(100) NOT NULL,
                trades JSONB NOT NULL,
                resumen JSONB NOT NULL,
                actualizado_en TIMESTAMP DEFAULT NOW(),
                UNIQUE(usuario_id, nombre)
            )`).catch(e => { tablaImportadosLista = null; throw e; });
    }
    return tablaImportadosLista;
}
app.get('/api/acciones/fondeo/importados', autenticar, async (req, res) => {
    try {
        await asegurarTablaImportados();
        const r = await pool.query(
            `SELECT f.id, f.nombre, f.resumen, f.actualizado_en, u.username AS propietario, (f.usuario_id = $1) AS es_propia
             FROM fondeo_importados f JOIN usuarios u ON u.id = f.usuario_id
             ORDER BY es_propia DESC, u.username ASC, f.nombre ASC`, [req.usuario.id]);
        res.json(r.rows);
    } catch (e) { res.status(500).json({ error: e.message }); }
});
app.post('/api/acciones/fondeo/importados', autenticar, async (req, res) => {
    const { nombre, zona, csv } = req.body || {};
    if (!nombre || !String(nombre).trim()) return res.status(400).json({ error: 'Nombre requerido' });
    try {
        const { trades, resumen } = importarTV.parsearCsvTV(csv, { zona: zona || undefined });
        await asegurarTablaImportados();
        const r = await pool.query(
            `INSERT INTO fondeo_importados (usuario_id, nombre, trades, resumen, actualizado_en) VALUES ($1, $2, $3, $4, NOW())
             ON CONFLICT (usuario_id, nombre) DO UPDATE SET trades = EXCLUDED.trades, resumen = EXCLUDED.resumen, actualizado_en = NOW()
             RETURNING id`,
            [req.usuario.id, String(nombre).trim().slice(0, 100), JSON.stringify(trades), resumen]);
        res.json({ ok: true, id: r.rows[0].id, resumen });
    } catch (e) { res.status(400).json({ error: e.message }); }
});
app.delete('/api/acciones/fondeo/importados/:id', autenticar, async (req, res) => {
    try {
        await asegurarTablaImportados();
        const r = await pool.query('DELETE FROM fondeo_importados WHERE usuario_id = $1 AND id = $2', [req.usuario.id, parseInt(req.params.id, 10) || 0]);
        if (r.rowCount === 0) return res.status(404).json({ error: 'No encontrado' });
        res.json({ ok: true });
    } catch (e) { res.status(500).json({ error: e.message }); }
});

// Juegos de reglas guardados con nombre (propios editables; los de otros, solo lectura).
let tablaReglasFondeoLista = null;
function asegurarTablaReglasFondeo() {
    if (!tablaReglasFondeoLista) {
        tablaReglasFondeoLista = pool.query(`
            CREATE TABLE IF NOT EXISTS fondeo_reglas (
                id SERIAL PRIMARY KEY,
                usuario_id INTEGER REFERENCES usuarios(id) ON DELETE CASCADE,
                nombre VARCHAR(100) NOT NULL,
                reglas JSONB NOT NULL,
                actualizado_en TIMESTAMP DEFAULT NOW(),
                UNIQUE(usuario_id, nombre)
            )`).catch(e => { tablaReglasFondeoLista = null; throw e; });
    }
    return tablaReglasFondeoLista;
}
app.get('/api/acciones/fondeo/reglas', autenticar, async (req, res) => {
    try {
        await asegurarTablaReglasFondeo();
        const r = await pool.query(
            `SELECT f.nombre, f.reglas, f.actualizado_en, u.username AS propietario, (f.usuario_id = $1) AS es_propia
             FROM fondeo_reglas f JOIN usuarios u ON u.id = f.usuario_id
             ORDER BY es_propia DESC, u.username ASC, f.nombre ASC`, [req.usuario.id]);
        res.json(r.rows);
    } catch (e) { res.status(500).json({ error: e.message }); }
});
app.post('/api/acciones/fondeo/reglas', autenticar, async (req, res) => {
    const { nombre, reglas } = req.body || {};
    if (!nombre || !String(nombre).trim()) return res.status(400).json({ error: 'Nombre requerido' });
    if (!reglas || typeof reglas !== 'object') return res.status(400).json({ error: 'Reglas inválidas' });
    try {
        await asegurarTablaReglasFondeo();
        const guardar = { reglas: fondeoSim.normalizarReglas(reglas.reglas || {}), tamano: fondeoSim.normalizarTamano(reglas.tamano || {}) };
        await pool.query(
            `INSERT INTO fondeo_reglas (usuario_id, nombre, reglas, actualizado_en) VALUES ($1, $2, $3, NOW())
             ON CONFLICT (usuario_id, nombre) DO UPDATE SET reglas = EXCLUDED.reglas, actualizado_en = NOW()`,
            [req.usuario.id, String(nombre).trim().slice(0, 100), guardar]);
        res.json({ ok: true });
    } catch (e) { res.status(500).json({ error: e.message }); }
});
app.delete('/api/acciones/fondeo/reglas/:nombre', autenticar, async (req, res) => {
    try {
        await asegurarTablaReglasFondeo();
        const r = await pool.query('DELETE FROM fondeo_reglas WHERE usuario_id = $1 AND nombre = $2', [req.usuario.id, req.params.nombre]);
        if (r.rowCount === 0) return res.status(404).json({ error: 'No encontrada' });
        res.json({ ok: true });
    } catch (e) { res.status(500).json({ error: e.message }); }
});

// ── Estrategias guardadas de /acciones/backtest ──
// Tabla aparte de estrategias_guardadas: esas las leen la señal en vivo y el auto-trading
// de BTC, que no entienden los parámetros de las estrategias NQ. Mismo comportamiento que
// /api/estrategias?todas=1: propias editables, las de otros usuarios solo lectura.
let tablaEstrategiasAccionesLista = null;
function asegurarTablaEstrategiasAcciones() {
    if (!tablaEstrategiasAccionesLista) {
        tablaEstrategiasAccionesLista = pool.query(`
            CREATE TABLE IF NOT EXISTS estrategias_acciones (
                id SERIAL PRIMARY KEY,
                usuario_id INTEGER REFERENCES usuarios(id) ON DELETE CASCADE,
                nombre VARCHAR(100) NOT NULL,
                params JSONB NOT NULL,
                actualizado_en TIMESTAMP DEFAULT NOW(),
                UNIQUE(usuario_id, nombre)
            )`).catch(e => { tablaEstrategiasAccionesLista = null; throw e; });
    }
    return tablaEstrategiasAccionesLista;
}
app.get('/api/acciones/estrategias-guardadas', autenticar, async (req, res) => {
    try {
        await asegurarTablaEstrategiasAcciones();
        const r = await pool.query(
            `SELECT e.nombre, e.params, e.actualizado_en, u.username AS propietario, e.usuario_id AS propietario_id, (e.usuario_id = $1) AS es_propia
             FROM estrategias_acciones e JOIN usuarios u ON u.id = e.usuario_id
             ORDER BY es_propia DESC, u.username ASC, e.nombre ASC`, [req.usuario.id]);
        res.json(r.rows);
    } catch (e) { res.status(500).json({ error: e.message }); }
});
app.post('/api/acciones/estrategias-guardadas', autenticar, async (req, res) => {
    const { nombre, params } = req.body || {};
    if (!nombre || !String(nombre).trim()) return res.status(400).json({ error: 'Nombre requerido' });
    if (!params || typeof params !== 'object' || !ESTRATEGIAS_ACCIONES[params.estrategia]) return res.status(400).json({ error: 'Parámetros inválidos' });
    try {
        await asegurarTablaEstrategiasAcciones();
        await pool.query(
            `INSERT INTO estrategias_acciones (usuario_id, nombre, params, actualizado_en) VALUES ($1, $2, $3, NOW())
             ON CONFLICT (usuario_id, nombre) DO UPDATE SET params = EXCLUDED.params, actualizado_en = NOW()`,
            [req.usuario.id, String(nombre).trim().slice(0, 100), params]);
        res.json({ ok: true });
    } catch (e) { res.status(500).json({ error: e.message }); }
});
app.delete('/api/acciones/estrategias-guardadas/:nombre', autenticar, async (req, res) => {
    try {
        await asegurarTablaEstrategiasAcciones();
        const r = await pool.query('DELETE FROM estrategias_acciones WHERE usuario_id = $1 AND nombre = $2', [req.usuario.id, req.params.nombre]);
        if (r.rowCount === 0) return res.status(404).json({ error: 'No encontrada' });
        res.json({ ok: true });
    } catch (e) { res.status(500).json({ error: e.message }); }
});

// ── Notificaciones de /acciones (WhatsApp / Discord vía n8n) ──
// Mismo esquema que las de BTC (wspp_notificaciones): una config por usuario, el server llama
// al webhook de n8n con los datos de la señal y n8n la reenvía por WhatsApp (EvolutionAPI) o
// a Discord. La estrategia es una de /acciones/backtest (guardada propia, de otro usuario o
// los valores del código) y la señal sale del mismo motor del backtest: cada minuto se corre
// sobre las últimas velas de 1m y se avisa si la última vela cerrada genera una entrada.
const NOTIF_ACC_CODIGO = '__codigo__:';   // estrategia_nombre de "valores del código" (+ id de la estrategia)
const NOTIF_ACC_DIAS_VELAS = 14;          // velas que se leen (calentamiento de EMAs/DMI de 1h)
const NOTIF_ACC_DIAS_EVAL = 3;            // período evaluado (estado de la posición: abierta o no)
const NOTIF_ACC_VENTANA_MS = 5 * 60000;   // antigüedad máxima de una señal para avisarla
let tablaNotifAccionesLista = null;
function asegurarTablaNotifAcciones() {
    if (!tablaNotifAccionesLista) {
        tablaNotifAccionesLista = pool.query(`
            CREATE TABLE IF NOT EXISTS notificaciones_acciones (
                id SERIAL PRIMARY KEY,
                usuario_id INTEGER REFERENCES usuarios(id) ON DELETE CASCADE,
                activo_id VARCHAR(20) NOT NULL,
                estrategia_nombre VARCHAR(100) NOT NULL,
                estrategia_usuario_id INTEGER,
                tipo_senal VARCHAR(20) NOT NULL DEFAULT 'compra',
                canal VARCHAR(20) NOT NULL DEFAULT 'whatsapp',
                webhook_url TEXT,
                telefono VARCHAR(30),
                discord_webhook_url TEXT,
                activo BOOLEAN NOT NULL DEFAULT false,
                ultima_senal_enviada VARCHAR(10),
                ultima_senal_ts BIGINT,
                actualizado_en TIMESTAMP DEFAULT NOW(),
                UNIQUE(usuario_id)
            )`).catch(e => { tablaNotifAccionesLista = null; throw e; });
    }
    return tablaNotifAccionesLista;
}

// Resuelve la estrategia de una config → { estrategia (id del motor), valores, etiqueta } o null.
async function resolverEstrategiaNotifAcciones(nombre, usuarioId) {
    if (nombre.startsWith(NOTIF_ACC_CODIGO)) {
        const id = nombre.slice(NOTIF_ACC_CODIGO.length);
        return ESTRATEGIAS_ACCIONES[id] ? { estrategia: id, valores: {}, etiqueta: `${ESTRATEGIAS_ACCIONES[id]} (código)` } : null;
    }
    await asegurarTablaEstrategiasAcciones();
    const r = await pool.query('SELECT params FROM estrategias_acciones WHERE usuario_id=$1 AND nombre=$2', [usuarioId, nombre]);
    const f = r.rows[0] && r.rows[0].params;
    if (!f || !ESTRATEGIAS_ACCIONES[f.estrategia]) return null;
    return { estrategia: f.estrategia, valores: f.valores || {}, etiqueta: nombre };
}

app.get('/api/acciones/notif-config', autenticar, async (req, res) => {
    try {
        await asegurarTablaNotifAcciones();
        const r = await pool.query(
            `SELECT n.activo_id, n.estrategia_nombre, n.estrategia_usuario_id, u.username AS estrategia_propietario,
                    n.tipo_senal, n.canal, n.webhook_url, n.telefono, n.discord_webhook_url, n.activo,
                    n.ultima_senal_enviada, n.ultima_senal_ts
             FROM notificaciones_acciones n LEFT JOIN usuarios u ON u.id = n.estrategia_usuario_id
             WHERE n.usuario_id=$1`, [req.usuario.id]);
        res.json(r.rows[0] || null);
    } catch (e) { res.status(500).json({ error: e.message }); }
});

app.put('/api/acciones/notif-config', autenticar, async (req, res) => {
    const { activo_id, estrategia_nombre, estrategia_usuario_id, tipo_senal, canal, webhook_url, telefono, discord_webhook_url, activo } = req.body || {};
    const canalNorm = canal === 'discord' ? 'discord' : 'whatsapp';
    const tipoNorm = ['compra', 'venta', 'ambas'].includes(tipo_senal) ? tipo_senal : 'compra';
    const activoInfo = getActivo(activo_id);
    const esCodigo = String(estrategia_nombre || '').startsWith(NOTIF_ACC_CODIGO);
    const duenoId = esCodigo ? null : (parseInt(estrategia_usuario_id) || req.usuario.id);
    if (activo) {
        if (!activoInfo) return res.status(400).json({ error: 'Activo desconocido' });
        if (!estrategia_nombre) return res.status(400).json({ error: 'Seleccioná una estrategia' });
        if (!webhook_url) return res.status(400).json({ error: 'Falta la Webhook URL (n8n)' });
        if (canalNorm === 'discord' && !discord_webhook_url) return res.status(400).json({ error: 'Falta la URL del webhook de Discord' });
        if (canalNorm === 'whatsapp' && !telefono) return res.status(400).json({ error: 'Falta el número de WhatsApp' });
        try {
            if (!await resolverEstrategiaNotifAcciones(String(estrategia_nombre), duenoId)) return res.status(400).json({ error: 'La estrategia no existe o no es válida' });
        } catch (e) { return res.status(500).json({ error: e.message }); }
    }
    try {
        await asegurarTablaNotifAcciones();
        await pool.query(
            `INSERT INTO notificaciones_acciones (usuario_id, activo_id, estrategia_nombre, estrategia_usuario_id, tipo_senal, canal,
                                                 webhook_url, telefono, discord_webhook_url, activo, actualizado_en)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, NOW())
             ON CONFLICT (usuario_id) DO UPDATE SET
                activo_id             = EXCLUDED.activo_id,
                estrategia_nombre     = EXCLUDED.estrategia_nombre,
                estrategia_usuario_id = EXCLUDED.estrategia_usuario_id,
                tipo_senal            = EXCLUDED.tipo_senal,
                canal                 = EXCLUDED.canal,
                webhook_url           = EXCLUDED.webhook_url,
                telefono              = EXCLUDED.telefono,
                discord_webhook_url   = EXCLUDED.discord_webhook_url,
                activo                = EXCLUDED.activo,
                actualizado_en        = NOW()`,
            [req.usuario.id, activoInfo ? activoInfo.id : String(activo_id || ''), String(estrategia_nombre || '').slice(0, 100), duenoId,
             tipoNorm, canalNorm, webhook_url || null, telefono || null, discord_webhook_url || null, activo !== false]);
        res.json({ ok: true });
    } catch (e) { res.status(500).json({ error: e.message }); }
});

// POST al webhook de n8n con timeout. Devuelve la Response (o lanza si no conecta).
async function postWebhookNotif(url, payload) {
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), 8000);
    try {
        return await fetch(url, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(payload), signal: controller.signal });
    } finally {
        clearTimeout(timer);
    }
}

app.post('/api/acciones/notif-test', autenticar, async (req, res) => {
    try {
        await asegurarTablaNotifAcciones();
        const r = await pool.query('SELECT * FROM notificaciones_acciones WHERE usuario_id=$1 AND activo=true', [req.usuario.id]);
        const cfg = r.rows[0];
        if (!cfg) return res.status(400).json({ error: 'No hay configuración activa de notificaciones.' });
        if (!cfg.webhook_url) return res.status(400).json({ error: 'Falta la Webhook URL.' });
        if (cfg.canal === 'discord' ? !cfg.discord_webhook_url : !cfg.telefono) {
            return res.status(400).json({ error: cfg.canal === 'discord' ? 'Falta la URL del webhook de Discord.' : 'Falta el número de WhatsApp.' });
        }
        const activo = getActivo(cfg.activo_id);
        const est = await resolverEstrategiaNotifAcciones(cfg.estrategia_nombre, cfg.estrategia_usuario_id);
        let precio = null;
        if (activo) {
            const v = await servicioActivos.klines(activo, '1m', 1).catch(() => []);
            if (v.length) precio = v[v.length - 1][4];
        }
        const payload = {
            estrategia: est ? est.etiqueta : cfg.estrategia_nombre,
            tipo_senal: 'compra',
            canal:      cfg.canal || 'whatsapp',
            telefono:   cfg.telefono,
            discord_webhook_url: cfg.discord_webhook_url,
            simbolo:    activo ? `${activo.nombre} (${activo.simbolo})` : cfg.activo_id,
            precio,
            timestamp:  Date.now(),
            seccion:    'acciones',
            prueba:     true,
        };
        let resp;
        try { resp = await postWebhookNotif(cfg.webhook_url, payload); }
        catch (fetchErr) { return res.status(502).json({ error: 'No se pudo conectar al webhook: ' + fetchErr.message }); }
        if (!resp.ok) return res.status(502).json({ error: `Webhook respondió ${resp.status}` });
        console.log(`[NotifAcciones] Prueba enviada → ${cfg.canal === 'discord' ? cfg.discord_webhook_url : cfg.telefono} (${payload.estrategia})`);
        res.json({ ok: true });
    } catch (e) { res.status(500).json({ error: e.message }); }
});

// Ticker: corre la estrategia de cada config activa sobre las velas de 1m de su activo y avisa
// si la última vela cerrada generó una entrada (la que el backtest llenaría en la apertura de
// la siguiente). Dedup por timestamp de la vela de la señal.
async function tickNotificacionesAcciones() {
    try {
        await asegurarTablaNotifAcciones();
        const cfgs = await pool.query(
            `SELECT * FROM notificaciones_acciones
             WHERE activo = true AND webhook_url IS NOT NULL AND webhook_url <> ''
               AND ((canal = 'discord' AND discord_webhook_url IS NOT NULL AND discord_webhook_url <> '')
                 OR (canal <> 'discord' AND telefono IS NOT NULL AND telefono <> ''))`);
        if (!cfgs.rows.length) return;

        const porActivo = new Map();
        for (const cfg of cfgs.rows) {
            if (!porActivo.has(cfg.activo_id)) porActivo.set(cfg.activo_id, []);
            porActivo.get(cfg.activo_id).push(cfg);
        }
        for (const [activoId, grupo] of porActivo) {
            const activo = getActivo(activoId);
            if (!activo) continue;
            // Traer lo último antes de evaluar (si ya hay una sincronización corriendo, vuelve enseguida).
            await servicioActivos.sincronizar(activo);
            const ahora = Date.now();
            const filas = await servicioActivos.filas1m(activo, ahora - NOTIF_ACC_DIAS_VELAS * 86400000);
            if (!filas.length) continue;
            const ultimaTs = filas[filas.length - 1][0];
            // Velas viejas (mercado cerrado o sync caído): no hay señal "en vivo" que avisar.
            if (ahora - ultimaTs > 3 * 60000) continue;

            for (const cfg of grupo) {
                try {
                    const est = await resolverEstrategiaNotifAcciones(cfg.estrategia_nombre, cfg.estrategia_usuario_id);
                    if (!est) continue;
                    const r = estrategiasNQ.correrBacktest(est.estrategia, filas, {
                        params: est.valores, desdeTs: ahora - NOTIF_ACC_DIAS_EVAL * 86400000, commission: 0, slippagePerc: 0, fundingPerc: 0,
                    });
                    // Señal de la última vela (pendiente de llenarse) o, si un tick llegó tarde, una
                    // entrada ya llenada en los últimos minutos. Solo entradas base (no el agregado).
                    const candidatas = [
                        ...r.pendientes.filter(pe => !pe.agregado),
                        ...r.trades.map(t => ({ lado: t.type === 'Long' ? 'long' : 'short', senalTs: t.signalTs, precio: t.entryPrice })),
                    ].filter(c => c.senalTs >= ahora - NOTIF_ACC_VENTANA_MS && c.senalTs > (Number(cfg.ultima_senal_ts) || 0));
                    if (!candidatas.length) continue;
                    const senal = candidatas.reduce((a, b) => b.senalTs > a.senalTs ? b : a);

                    const tipoSenal = senal.lado === 'long' ? 'compra' : 'venta';
                    if (cfg.tipo_senal !== 'ambas' && cfg.tipo_senal !== tipoSenal) continue;

                    const payload = {
                        estrategia: est.etiqueta,
                        tipo_senal: tipoSenal,
                        canal:      cfg.canal || 'whatsapp',
                        telefono:   cfg.telefono,
                        discord_webhook_url: cfg.discord_webhook_url,
                        simbolo:    `${activo.nombre} (${activo.simbolo})`,
                        precio:     senal.precio,
                        timestamp:  Date.now(),
                        seccion:    'acciones',
                    };
                    const resp = await postWebhookNotif(cfg.webhook_url, payload);
                    if (resp.ok || resp.status < 500) {
                        await pool.query('UPDATE notificaciones_acciones SET ultima_senal_enviada=$1, ultima_senal_ts=$2 WHERE id=$3',
                            [senal.lado, senal.senalTs, cfg.id]);
                        console.log(`[NotifAcciones] ${senal.lado.toUpperCase()} — "${est.etiqueta}" (${activo.id}) → ${cfg.canal === 'discord' ? cfg.discord_webhook_url : cfg.telefono} (${cfg.canal})`);
                    } else {
                        console.warn(`[NotifAcciones] Webhook ${resp.status} para usuario ${cfg.usuario_id}`);
                    }
                } catch (e) {
                    console.warn(`[NotifAcciones] Error en config ${cfg.id}:`, e.message);
                }
            }
        }
    } catch (e) {
        console.error('[NotifAcciones] Error en ticker:', e.message);
    }
}
// Alineado al cierre de vela (+5 s, para que la sincronización de BingX ya tenga la vela cerrada).
setTimeout(() => {
    tickNotificacionesAcciones();
    setInterval(tickNotificacionesAcciones, 60 * 1000);
}, 60000 - (Date.now() % 60000) + 5000);

app.get('/api/acciones/activos', autenticar, async (req, res) => {
    try { res.json(await servicioActivos.estado()); }
    catch (e) { res.status(500).json({ error: e.message }); }
});

app.get('/api/klines/estado', autenticar, async (req, res) => {
    // Acepta ?exchange= igual que el resto de las lecturas; sin el parámetro cae al activo.
    const exVista = exchangeConsultado(req);
    try {
        const r = await pool.query(
            'SELECT COUNT(*)::int AS filas, MIN(open_time) AS primera, MAX(open_time) AS ultima FROM klines_1m WHERE exchange = $1',
            [exVista.name]
        );
        const row = r.rows[0];
        const diasCobertura = row.primera
            ? (Number(row.ultima) - Number(row.primera)) / 86400000
            : 0;
        res.json({
            filas: row.filas,
            primera: row.primera ? Number(row.primera) : null,
            ultima:  row.ultima  ? Number(row.ultima)  : null,
            diasCobertura: Math.round(diasCobertura * 10) / 10,
            exchange: exVista.name,
            sincronizando: sincronizandoKlines.get(exVista.name) || false,
            diasObjetivo: DIAS_CACHE_KLINES,
        });
    } catch (err) {
        res.status(500).json({ error: err.message });
    }
});


// ── Snapshot de tramo ──────────────────────────────────────────────────────
// "Foto" completa de un rango del gráfico para analizarlo fuera de la terminal
// (p.ej. pegándolo en un LLM): velas + indicadores + ballenas + OI + posiciona-
// miento, con un resumen agregado y eventos destacados. Tres capas: resumen
// (lectura rápida), eventos (qué pasó puntualmente) y series (detalle fino).
app.get('/api/snapshot', autenticar, async (req, res) => {
    try {
        const desde = parseInt(req.query.desde);
        let   hasta = Math.min(parseInt(req.query.hasta), Date.now());
        if (!Number.isFinite(desde) || !Number.isFinite(hasta) || hasta <= desde) {
            return res.status(400).json({ error: 'Parámetros desde/hasta inválidos (timestamps en ms, hasta > desde).' });
        }
        if (hasta - desde > 48 * 3600000) {
            return res.status(400).json({ error: 'El rango máximo del snapshot es 48 horas.' });
        }

        // Warmup previo al rango para que EMA500/RSI/ADX/MACD lleguen calentados al
        // inicio (mismo criterio que el backtest); 2 días de 1m cubre todos los períodos.
        const WARMUP_MS  = 2 * 86400000;
        const CONTEXT_MS = 2 * 3600000; // ventana de "tendencia previa" del resumen

        const [klRes, whaleRes, oiRes, lsRes] = await Promise.all([
            pool.query(
                `SELECT open_time, open, high, low, close, volume, close_time, taker_buy_base
                 FROM klines_1m WHERE open_time >= $1::bigint AND open_time <= $2::bigint AND exchange = $3 ORDER BY open_time ASC`,
                [desde - WARMUP_MS, hasta, exch.name]
            ),
            pool.query(
                `SELECT EXTRACT(EPOCH FROM fecha) AS ts_sec, precio, cantidad, es_venta
                 FROM ballenas WHERE fecha >= $1 AND fecha <= $2 AND exchange = $3 ORDER BY fecha ASC`,
                [new Date(desde).toISOString(), new Date(hasta).toISOString(), exch.name]
            ),
            pool.query(
                'SELECT tiempo, valor FROM open_interest WHERE tiempo >= $1 AND tiempo <= $2 AND exchange = $3 ORDER BY tiempo ASC',
                [Math.floor(desde / 1000), Math.floor(hasta / 1000), exch.name]
            ),
            pool.query(
                'SELECT tiempo, top_pos, global_acc FROM long_short_ratio WHERE tiempo >= $1 AND tiempo <= $2 ORDER BY tiempo ASC',
                [Math.floor(desde / 1000), Math.floor(hasta / 1000)]
            ),
        ]);

        const bars1m = klRes.rows.map(f => [
            Number(f.open_time), Number(f.open), Number(f.high), Number(f.low),
            Number(f.close), Number(f.volume), Number(f.close_time), 0, 0, Number(f.taker_buy_base)
        ]);
        const idx0 = bars1m.findIndex(b => b[0] >= desde); // primera vela 1m del rango
        if (idx0 < 0) {
            return res.status(404).json({ error: 'No hay velas cacheadas en ese rango (la BD cubre ~365 días hacia atrás).' });
        }

        // Indicadores sobre el array completo (warmup incluido). 5m/15m derivadas de 1m.
        const c1m = bars1m.map(b => b[4]);
        const ema50  = calcEMA(c1m, 50),  ema100 = calcEMA(c1m, 100);
        const ema200 = calcEMA(c1m, 200), ema500 = calcEMA(c1m, 500);
        const bars5m  = agregarVelas1m(bars1m, 300000);
        const bars15m = agregarVelas1m(bars1m, 900000);
        const c5m  = bars5m.map(b => b[4]);
        const c15m = bars15m.map(b => b[4]);
        const rsi15Arr = calcRSI(c15m, 14);
        const adx15Arr = calcADX(bars15m.map(b => b[2]), bars15m.map(b => b[3]), c15m);
        const { macd: macd5Arr, signal: sig5Arr } = calcMACDArr(c5m, 12, 26, 9);
        const vwap5Arr = calcVWAP(bars5m, 'daily');
        const ts5m  = bars5m.map(b => b[6]);
        const ts15m = bars15m.map(b => b[6]);
        const rsiByTs  = new Map(bars15m.map((b, i) => [b[6], rsi15Arr[i]]));
        const adxByTs  = new Map(bars15m.map((b, i) => [b[6], adx15Arr[i]]));
        const macdByTs = new Map(bars5m.map((b, i)  => [b[6], { macd: macd5Arr[i], sig: sig5Arr[i] }]));
        const vwapByTs = new Map(bars5m.map((b, i)  => [b[6], vwap5Arr[i]]));

        const iso = ms => new Date(ms).toISOString().slice(0, 16) + 'Z';
        const rnd = (v, d = 2) => v == null ? null : Math.round(v * 10 ** d) / 10 ** d;

        // Serie de velas con granularidad adaptativa para mantener el JSON manejable.
        const rangoBars  = bars1m.slice(idx0);
        const tfSeries   = (hasta - desde) <= 6 * 3600000 ? '1m' : '5m';
        const seriesBars = tfSeries === '1m' ? rangoBars : agregarVelas1m(rangoBars, 300000);

        // Para cada vela de la serie, los indicadores vistos al cierre de su última vela 1m
        // (los HTF vía lookupHTF = última vela 5m/15m CERRADA, igual que el backtest).
        let p1m = idx0;
        const velasOut = seriesBars.map(sb => {
            while (p1m + 1 < bars1m.length && bars1m[p1m + 1][6] <= sb[6]) p1m++;
            const tsC = bars1m[p1m][6];
            const macdV = lookupHTF(ts5m, macdByTs, tsC);
            return {
                ts: iso(sb[0]),
                o: sb[1], h: sb[2], l: sb[3], c: sb[4],
                vol: rnd(sb[5]), delta: sb[9] == null ? null : rnd(2 * sb[9] - sb[5]),
                ema50: rnd(ema50[p1m], 1), ema100: rnd(ema100[p1m], 1),
                ema200: rnd(ema200[p1m], 1), ema500: rnd(ema500[p1m], 1),
                rsi15m: rnd(lookupHTF(ts15m, rsiByTs, tsC), 1),
                adx15m: rnd(lookupHTF(ts15m, adxByTs, tsC), 1),
                macd5m: macdV ? rnd(macdV.macd, 1) : null,
                macdSig5m: macdV ? rnd(macdV.sig, 1) : null,
                vwap5m: rnd(lookupHTF(ts5m, vwapByTs, tsC), 1),
            };
        });

        // Series de OI y posicionamiento, submuestreadas a ≤200 puntos.
        const dsStep = n => Math.max(1, Math.ceil(n / 200));
        const oiRango = oiRes.rows.map(r => ({ ts: Number(r.tiempo) * 1000, valor: Math.round(parseFloat(r.valor)) }));
        const oiSerie = oiRango.filter((_, i) => i % dsStep(oiRango.length) === 0 || i === oiRango.length - 1)
            .map(o => ({ ts: iso(o.ts), valor: o.valor }));
        const lsRango = lsRes.rows.map(r => ({
            ts: Number(r.tiempo) * 1000,
            top:    r.top_pos    != null ? parseFloat(r.top_pos)    : null,
            retail: r.global_acc != null ? parseFloat(r.global_acc) : null,
        }));
        const lsSerie = lsRango.filter((_, i) => i % dsStep(lsRango.length) === 0 || i === lsRango.length - 1)
            .map(o => ({ ts: iso(o.ts), top: rnd(o.top, 3), retail: rnd(o.retail, 3) }));

        // ── Resumen ──
        const first = rangoBars[0], last = rangoBars[rangoBars.length - 1];
        let maxP = -Infinity, minP = Infinity, volTotal = 0, deltaAcum = 0;
        for (const b of rangoBars) {
            if (b[2] > maxP) maxP = b[2];
            if (b[3] < minP) minP = b[3];
            volTotal  += b[5];
            if (b[9] != null) deltaAcum += 2 * b[9] - b[5]; // velas sin delta (BingX) no aportan
        }
        const whales   = whaleRes.rows.map(w => ({ ts: parseFloat(w.ts_sec) * 1000, btc: parseFloat(w.cantidad), precio: parseFloat(w.precio), esVenta: w.es_venta }));
        const wCompras = whales.filter(w => !w.esVenta), wVentas = whales.filter(w => w.esVenta);
        const oiIni = oiRango[0], oiFin = oiRango[oiRango.length - 1];
        const lsIni = lsRango[0], lsFin = lsRango[lsRango.length - 1];

        // Tendencia previa: variación del cierre en las 2h anteriores al inicio del tramo.
        let i2 = idx0;
        while (i2 > 0 && bars1m[i2 - 1][0] >= desde - CONTEXT_MS) i2--;
        const tendenciaPrevia = i2 < idx0 ? rnd((first[1] - bars1m[i2][1]) / bars1m[i2][1] * 100, 2) : null;

        const resumen = {
            precio: {
                apertura: first[1], cierre: last[4], maximo: maxP, minimo: minP,
                variacionPerc: rnd((last[4] - first[1]) / first[1] * 100, 2),
                rangoPerc: rnd((maxP - minP) / minP * 100, 2),
            },
            volumen: { totalBTC: rnd(volTotal), deltaAcumuladoBTC: rnd(deltaAcum) },
            openInterest: oiIni && oiFin
                ? { inicioBTC: oiIni.valor, finBTC: oiFin.valor, cambioPerc: rnd((oiFin.valor - oiIni.valor) / oiIni.valor * 100, 2) }
                : null,
            posicionamiento: lsIni && lsFin
                ? { topRatioInicio: rnd(lsIni.top, 3), topRatioFin: rnd(lsFin.top, 3),
                    retailRatioInicio: rnd(lsIni.retail, 3), retailRatioFin: rnd(lsFin.retail, 3) }
                : null,
            ballenas: {
                compras: wCompras.length, ventas: wVentas.length,
                btcComprado: rnd(wCompras.reduce((s, w) => s + w.btc, 0), 1),
                btcVendido:  rnd(wVentas.reduce((s, w) => s + w.btc, 0), 1),
                btcNeto:     rnd(whales.reduce((s, w) => s + (w.esVenta ? -w.btc : w.btc), 0), 1),
                umbralGuardadoBTC: limiteGuardadoBD,
            },
            contexto: {
                tendenciaPrevia2hPerc: tendenciaPrevia,
                rsi15mInicio: rnd(lookupHTF(ts15m, rsiByTs, first[6]), 1),
                rsi15mFin:    rnd(lookupHTF(ts15m, rsiByTs, last[6]), 1),
                adx15mInicio: rnd(lookupHTF(ts15m, adxByTs, first[6]), 1),
                adx15mFin:    rnd(lookupHTF(ts15m, adxByTs, last[6]), 1),
                distEMA200InicioPerc: ema200[idx0] ? rnd((first[4] - ema200[idx0]) / ema200[idx0] * 100, 2) : null,
            },
        };

        // ── Eventos: ballenas (cap a las 40 más grandes) y saltos de OI (≥0.3% en ~5m) ──
        const eventos = [];
        const whalesEv = whales.length > 40
            ? [...whales].sort((a, b) => b.btc - a.btc).slice(0, 40).sort((a, b) => a.ts - b.ts)
            : whales;
        whalesEv.forEach(w => eventos.push({ ts: iso(w.ts), tipo: 'ballena', lado: w.esVenta ? 'venta' : 'compra', btc: rnd(w.btc, 1), precio: Math.round(w.precio) }));
        let lo = 0, lastOiEvTs = -Infinity;
        for (let k = 0; k < oiRango.length; k++) {
            while (oiRango[lo].ts < oiRango[k].ts - 300000) lo++;
            const past = oiRango[lo];
            if (past.ts >= oiRango[k].ts || past.valor <= 0) continue;
            const ch = (oiRango[k].valor - past.valor) / past.valor * 100;
            if (Math.abs(ch) >= 0.3 && oiRango[k].ts - lastOiEvTs >= 300000) {
                eventos.push({ ts: iso(oiRango[k].ts), tipo: 'salto_oi', cambio5mPerc: rnd(ch, 2) });
                lastOiEvTs = oiRango[k].ts;
            }
        }
        eventos.sort((a, b) => a.ts < b.ts ? -1 : 1);

        res.json({
            meta: {
                simbolo: exch.symbol, exchange: exch.name,
                desde: iso(desde), hasta: iso(hasta),
                duracionMin: Math.round((hasta - desde) / 60000),
                tfSeries, velasEnSerie: velasOut.length,
                generado: iso(Date.now()),
                notas: 'Velas 1m de la BD propia. delta = volumen taker de compra − venta (BTC). Indicadores: EMAs 50/100/200/500 sobre 1m; RSI(14) y ADX(14) sobre 15m; MACD(12,26,9) sobre 5m; VWAP sesión diaria sobre 5m; los HTF se leen de la última vela cerrada (sin look-ahead). Ratios: top = top traders por posición (long/short), retail = cuentas globales. Horarios en UTC.',
            },
            resumen,
            eventos,
            series: { velas: velasOut, openInterest: oiSerie, posicionamiento: lsSerie },
        });
    } catch (err) {
        console.error('Error snapshot:', err);
        res.status(500).json({ error: err.message || 'Error al generar el snapshot' });
    }
});


// ============================================================
// RUTAS DE PÁGINAS (deben ir ANTES de express.static para que
// tomen prioridad sobre el auto-index de index.html en "/")
// ============================================================

app.get('/', (req, res) => res.sendFile(path.join(__dirname, 'public', 'login.html')));
app.get('/terminal', (req, res) => res.sendFile(path.join(__dirname, 'public', 'index.html')));
app.get('/admin', (req, res) => res.sendFile(path.join(__dirname, 'public', 'admin.html')));
app.get('/estrategias', (req, res) => res.sendFile(path.join(__dirname, 'public', 'estrategias.html')));
// /acciones reusa la misma terminal: el front detecta la ruta y entra en "modo acciones"
// (solo gráfico + indicadores de precio, sin ballenas/OI/auto-trading de BTC).
app.get('/vendor/lightweight-charts.js', (req, res) => res.sendFile(path.join(__dirname, 'node_modules/lightweight-charts/dist/lightweight-charts.standalone.production.js')));
app.get('/footprint', (req, res) => res.sendFile(path.join(__dirname, 'public', 'footprint.html')));
app.get('/acciones', (req, res) => res.sendFile(path.join(__dirname, 'public', 'index.html')));
app.get('/acciones/backtest', (req, res) => res.sendFile(path.join(__dirname, 'public', 'acciones-backtest.html')));
app.get('/acciones/fondeo', (req, res) => res.sendFile(path.join(__dirname, 'public', 'acciones-fondeo.html')));

// index: false evita que express.static sirva index.html automáticamente para "/"
app.use(express.static(path.join(__dirname, 'public'), { index: false }));

const PORT = process.env.PORT || 3000;
app.listen(PORT, () => console.log(`¡Terminal Institucional encendida en puerto ${PORT}!`));

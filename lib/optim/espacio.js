// ============================================================
// ESPACIO DE BÚSQUEDA — qué parámetros se optimizan y en qué rangos
// ============================================================
// Este archivo es la ÚNICA parte que hay que tocar para cambiar qué se busca. El motor de
// optimización (tpe.js) y el walk-forward (walkforward.js) no saben nada de trading: reciben
// una lista de descriptores y una función de evaluación, y son agnósticos de la estrategia.
//
// Cada parámetro se describe con:
//   nombre    — clave en la config (no siempre coincide con la del backtest: ver aParamsBacktest)
//   tipo      — 'int' | 'float' | 'cat' | 'bool'
//   min/max   — rango, para int/float
//   escala    — 'lineal' (default) o 'log', para rangos que abarcan varios órdenes de magnitud
//               (p.ej. cooldown de 5 a 240 minutos: en escala lineal el muestreo casi nunca
//               probaría valores chicos, que son los que más cambian el comportamiento)
//   opciones  — lista de valores, para 'cat'
//   si        — (cfg) => bool. El parámetro solo existe si su filtro está encendido. Los
//               parámetros condicionales apagados no se muestrean ni entran al modelo del
//               optimizador, así la dimensionalidad efectiva baja sola.

const { normalizarParams } = require('../backtest-core');

// Combinaciones de EMAs de pullback/alineamiento. Buscar la lista completa (cuántas EMAs,
// qué período y qué temporalidad cada una) explota combinatoriamente y la mayoría de las
// combinaciones son basura, así que se busca sobre un catálogo de configuraciones sensatas.
// Agregar una fila acá la vuelve buscable sin tocar nada más.
const PRESETS_EMA_PULLBACK = {
    'ema 50/100/200/500 1m': [{ period: 50, tf: '1m' }, { period: 100, tf: '1m' }, { period: 200, tf: '1m' }, { period: 500, tf: '1m' }],
    'ema 20/50/200 1m':      [{ period: 20, tf: '1m' }, { period: 50, tf: '1m' }, { period: 200, tf: '1m' }],
    'ema 9/21/50 1m':        [{ period: 9,  tf: '1m' }, { period: 21, tf: '1m' }, { period: 50, tf: '1m' }],
    'ema 50/200 1m':         [{ period: 50, tf: '1m' }, { period: 200, tf: '1m' }],
    'ema 200/500 1m':        [{ period: 200, tf: '1m' }, { period: 500, tf: '1m' }],
    'ema 21/50 5m':          [{ period: 21, tf: '5m' }, { period: 50, tf: '5m' }],
    'ema 50/200 5m':         [{ period: 50, tf: '5m' }, { period: 200, tf: '5m' }],
    'ema 21/50 15m':         [{ period: 21, tf: '15m' }, { period: 50, tf: '15m' }],
    'ema 100 1m + 50 5m':    [{ period: 100, tf: '1m' }, { period: 50, tf: '5m' }],
};

// EMAs usadas como stop cuando stopType = 'Ruptura EMA' (se sale al cerrar del otro lado).
const PRESETS_EMA_STOP = {
    'stop ema 200 1m':        [{ period: 200, tf: '1m' }],
    'stop ema 500 1m':        [{ period: 500, tf: '1m' }],
    'stop ema 200+500 1m':    [{ period: 200, tf: '1m' }, { period: 500, tf: '1m' }],
    'stop ema 50 1m':         [{ period: 50, tf: '1m' }],
    'stop ema 100 1m':        [{ period: 100, tf: '1m' }],
    'stop ema 50 5m':         [{ period: 50, tf: '5m' }],
    'stop ema 200 5m':        [{ period: 200, tf: '5m' }],
};

// Catálogos HTF para Intradía / Swing corto 1x (horizontes de horas a 1–3 días).
const PRESETS_EMA_PULLBACK_SWING = {
    'ema 21/35/50 5m':   [{ period: 21, tf: '5m' },  { period: 35, tf: '5m' },  { period: 50, tf: '5m' }],
    'ema 21/50/200 5m':  [{ period: 21, tf: '5m' },  { period: 50, tf: '5m' },  { period: 200, tf: '5m' }],
    'ema 21/35/50 15m':  [{ period: 21, tf: '15m' }, { period: 35, tf: '15m' }, { period: 50, tf: '15m' }],
    'ema 21/50/200 15m': [{ period: 21, tf: '15m' }, { period: 50, tf: '15m' }, { period: 200, tf: '15m' }],
    'ema 9/21/50 1h':    [{ period: 9,  tf: '1h' },  { period: 21, tf: '1h' },  { period: 50, tf: '1h' }],
    'ema 21/50 1h':      [{ period: 21, tf: '1h' },  { period: 50, tf: '1h' }],
    'ema 21/50 4h':      [{ period: 21, tf: '4h' },  { period: 50, tf: '4h' }],
};

const PRESETS_EMA_STOP_SWING = {
    'stop ema 50 15m':  [{ period: 50, tf: '15m' }],
    'stop ema 200 15m': [{ period: 200, tf: '15m' }],
    'stop ema 21 1h':   [{ period: 21, tf: '1h' }],
    'stop ema 50 1h':   [{ period: 50, tf: '1h' }],
    'stop ema 200 1h':  [{ period: 200, tf: '1h' }],
    'stop ema 21 4h':   [{ period: 21, tf: '4h' }],
    'stop ema 50 4h':   [{ period: 50, tf: '4h' }],
};

const TF = ['1m', '5m', '15m'];
const TF_CON_1H = ['1m', '5m', '15m', '1h'];
const TF_SWING = ['15m', '1h', '4h'];
const TF_SWING_5M = ['5m', '15m', '1h', '4h'];
const TF_MACRO = ['1h', '4h', '1d'];
const TF_ORD = { '1m': 1, '5m': 5, '15m': 15, '1h': 60, '4h': 240, '1d': 1440 };

// ── Los parámetros, agrupados por bloque ────────────────────────────────────────────────
// El agrupamiento sirve para dos cosas: los presets de --bloques, y que el reporte final
// pueda decir "qué filtros usa la estrategia ganadora" sin adivinar.

const BLOQUES = {

    // Dirección y gestión de la posición. Siempre activo: es el esqueleto de cualquier estrategia.
    salidas: [
        { nombre: 'enableLongs',  tipo: 'bool' },
        { nombre: 'enableShorts', tipo: 'bool' },
        { nombre: 'tpPerc',   tipo: 'float', min: 0.15, max: 2.5, escala: 'log' },
        { nombre: 'stopType', tipo: 'cat', opciones: ['Porcentaje', 'Ruptura EMA'] },
        { nombre: 'slPerc',   tipo: 'float', min: 0.2, max: 3.0, escala: 'log', si: c => c.stopType === 'Porcentaje' },
        { nombre: 'stopEmaPreset', tipo: 'cat', opciones: Object.keys(PRESETS_EMA_STOP), si: c => c.stopType === 'Ruptura EMA' },
        { nombre: 'useBreakeven',     tipo: 'bool' },
        { nombre: 'breakevenTrigger', tipo: 'float', min: 0.15, max: 1.2, escala: 'log', si: c => c.useBreakeven },
        { nombre: 'breakevenOffset',  tipo: 'float', min: 0.02, max: 0.4, escala: 'log', si: c => c.useBreakeven },
        { nombre: 'useMaxTradeTime', tipo: 'bool' },
        { nombre: 'maxTradeMinutes', tipo: 'int', min: 5, max: 480, escala: 'log', si: c => c.useMaxTradeTime },
    ],

    // Cuándo se permite operar y cómo se acumulan posiciones.
    sesion: [
        { nombre: 'startHour', tipo: 'int', min: 0,  max: 14 },
        { nombre: 'endHour',   tipo: 'int', min: 4,  max: 24 },
        { nombre: 'operaFinDeSemana', tipo: 'bool' },
        { nombre: 'useCooldown',     tipo: 'bool' },
        { nombre: 'cooldownMinutes', tipo: 'int', min: 3, max: 240, escala: 'log', si: c => c.useCooldown },
        { nombre: 'allowMultipleEntries',  tipo: 'bool' },
        { nombre: 'blockMultipleIfLosing', tipo: 'bool', si: c => c.allowMultipleEntries },
    ],

    // Estructura de precio: alineamiento de EMAs y pullback.
    tendencia: [
        { nombre: 'useEmaAlignment',   tipo: 'bool' },
        { nombre: 'emaPullbackPreset', tipo: 'cat', opciones: Object.keys(PRESETS_EMA_PULLBACK) },
        { nombre: 'usePullbackFilter', tipo: 'bool' },
        { nombre: 'pullbackPerc',      tipo: 'float', min: 0.04, max: 0.9, escala: 'log', si: c => c.usePullbackFilter },
        { nombre: 'useEmaTrendFilter', tipo: 'bool' },
        { nombre: 'emaTrendTf',        tipo: 'cat', opciones: TF_CON_1H, si: c => c.useEmaTrendFilter },
        { nombre: 'emaTrendLen',       tipo: 'cat', opciones: [9, 21, 50, 100, 200], si: c => c.useEmaTrendFilter },
    ],

    // Osciladores clásicos.
    osciladores: [
        { nombre: 'useRsiFilter', tipo: 'bool' },
        { nombre: 'rsiTf',        tipo: 'cat', opciones: TF, si: c => c.useRsiFilter },
        { nombre: 'rsiPeriod',    tipo: 'int', min: 5, max: 30, si: c => c.useRsiFilter },
        { nombre: 'rsiLongMin',   tipo: 'int', min: 45, max: 78, si: c => c.useRsiFilter },
        { nombre: 'rsiShortMax',  tipo: 'int', min: 22, max: 55, si: c => c.useRsiFilter },
        { nombre: 'useMacdFilter', tipo: 'bool' },
        { nombre: 'macdTf',        tipo: 'cat', opciones: TF, si: c => c.useMacdFilter },
        { nombre: 'macdFast',      tipo: 'int', min: 4,  max: 20, si: c => c.useMacdFilter },
        { nombre: 'macdSlow',      tipo: 'int', min: 18, max: 45, si: c => c.useMacdFilter },
        { nombre: 'macdSignal',    tipo: 'int', min: 4,  max: 16, si: c => c.useMacdFilter },
        { nombre: 'useADXFilter',  tipo: 'bool' },
        { nombre: 'adxTf',         tipo: 'cat', opciones: TF_CON_1H, si: c => c.useADXFilter },
        { nombre: 'adxThreshold',  tipo: 'int', min: 10, max: 45, si: c => c.useADXFilter },
    ],

    // Angulación de EMA y VWAP.
    estructura: [
        { nombre: 'useEmaAngFilter',   tipo: 'bool' },
        { nombre: 'emaAngTf',          tipo: 'cat', opciones: TF, si: c => c.useEmaAngFilter },
        { nombre: 'emaAngLen',         tipo: 'cat', opciones: [50, 100, 200], si: c => c.useEmaAngFilter },
        { nombre: 'emaAngSlopeBars',   tipo: 'int', min: 3, max: 30, si: c => c.useEmaAngFilter },
        { nombre: 'emaAngMode',        tipo: 'cat', opciones: ['min', 'strong'], si: c => c.useEmaAngFilter },
        { nombre: 'emaAngMinSlope',    tipo: 'float', min: 0.03, max: 1.2, escala: 'log', si: c => c.useEmaAngFilter && c.emaAngMode === 'min' },
        { nombre: 'emaAngStrongSlope', tipo: 'float', min: 0.3,  max: 2.5, escala: 'log', si: c => c.useEmaAngFilter && c.emaAngMode === 'strong' },
        { nombre: 'useVwapFilter',    tipo: 'bool' },
        { nombre: 'vwapTf',           tipo: 'cat', opciones: TF, si: c => c.useVwapFilter },
        { nombre: 'vwapSession',      tipo: 'cat', opciones: ['daily', 'weekly', 'monthly'], si: c => c.useVwapFilter },
        { nombre: 'vwapUseDirection', tipo: 'bool', si: c => c.useVwapFilter },
        { nombre: 'vwapUsePullback',  tipo: 'bool', si: c => c.useVwapFilter },
        { nombre: 'vwapPullbackPerc', tipo: 'float', min: 0.05, max: 1.2, escala: 'log', si: c => c.useVwapFilter && c.vwapUsePullback },
    ],

    // Flujo de órdenes: delta de taker, CVD.
    flujo: [
        { nombre: 'useDeltaFilter', tipo: 'bool' },
        { nombre: 'deltaVelas',     tipo: 'int', min: 1, max: 30, escala: 'log', si: c => c.useDeltaFilter },
        { nombre: 'useCVDFilter',   tipo: 'bool' },
        { nombre: 'cvdLookback',    tipo: 'int', min: 5, max: 240, escala: 'log', si: c => c.useCVDFilter },
    ],

    // Datos auxiliares: ballenas y open interest. OJO con la cobertura histórica — ver datos.js,
    // que avisa si la ventana pedida arranca antes de que existan estos datos.
    auxiliares: [
        { nombre: 'useWhaleFilter', tipo: 'bool' },
        { nombre: 'whaleWindow',    tipo: 'int', min: 5, max: 180, escala: 'log', si: c => c.useWhaleFilter },
        { nombre: 'whaleMinBTC',    tipo: 'float', min: 1, max: 25, escala: 'log', si: c => c.useWhaleFilter },
        { nombre: 'useOIFilter',    tipo: 'bool' },
        { nombre: 'oiLookbackMin',  tipo: 'int', min: 5, max: 240, escala: 'log', si: c => c.useOIFilter },
        { nombre: 'oiThreshold',    tipo: 'float', min: -1.0, max: 2.0, si: c => c.useOIFilter },
    ],

    // Motor clásico calibrado para Intradía / Swing corto 1x (recorridos amplios que absorben comisiones).
    swing: [
        { nombre: 'enableLongs',  tipo: 'bool' },
        { nombre: 'enableShorts', tipo: 'bool' },
        { nombre: 'tpPerc',   tipo: 'float', min: 0.9, max: 7.0, escala: 'log' },
        { nombre: 'stopType', tipo: 'cat', opciones: ['Porcentaje', 'Ruptura EMA'] },
        { nombre: 'slPerc',   tipo: 'float', min: 0.6, max: 3.8, escala: 'log', si: c => c.stopType === 'Porcentaje' },
        { nombre: 'stopEmaPreset', tipo: 'cat', opciones: Object.keys(PRESETS_EMA_STOP_SWING), si: c => c.stopType === 'Ruptura EMA' },
        { nombre: 'useBreakeven',     tipo: 'bool' },
        { nombre: 'breakevenTrigger', tipo: 'float', min: 0.6, max: 3.0, escala: 'log', si: c => c.useBreakeven },
        { nombre: 'breakevenOffset',  tipo: 'float', min: 0.18, max: 0.9, escala: 'log', si: c => c.useBreakeven },
        { nombre: 'useStagedProtection', tipo: 'bool', si: c => c.stopType === 'Porcentaje' },
        { nombre: 'stagedTrig1',      tipo: 'float', min: 0.9, max: 3.5, escala: 'log', si: c => c.stopType === 'Porcentaje' && c.useStagedProtection },
        { nombre: 'stagedStop1Ratio', tipo: 'float', min: 0.25, max: 0.65, si: c => c.stopType === 'Porcentaje' && c.useStagedProtection },
        { nombre: 'stagedUse2',       tipo: 'bool', si: c => c.stopType === 'Porcentaje' && c.useStagedProtection },
        { nombre: 'useMaxTradeTime', tipo: 'bool' },
        { nombre: 'maxTradeMinutes', tipo: 'int', min: 120, max: 4320, escala: 'log', si: c => c.useMaxTradeTime },
        { nombre: 'startHour', tipo: 'int', min: 0, max: 12 },
        { nombre: 'endHour',   tipo: 'int', min: 8, max: 24 },
        { nombre: 'operaFinDeSemana', tipo: 'bool' },
        { nombre: 'useCooldown',     tipo: 'bool' },
        { nombre: 'cooldownMinutes', tipo: 'int', min: 15, max: 720, escala: 'log', si: c => c.useCooldown },
        { nombre: 'useEmaAlignment',   tipo: 'bool' },
        { nombre: 'emaPullbackPreset', tipo: 'cat', opciones: Object.keys(PRESETS_EMA_PULLBACK_SWING) },
        { nombre: 'usePullbackFilter', tipo: 'bool' },
        { nombre: 'pullbackPerc',      tipo: 'float', min: 0.12, max: 1.5, escala: 'log', si: c => c.usePullbackFilter },
        { nombre: 'useEmaTrendFilter', tipo: 'bool' },
        { nombre: 'emaTrendTf',        tipo: 'cat', opciones: TF_MACRO, si: c => c.useEmaTrendFilter },
        { nombre: 'emaTrendLen',       tipo: 'cat', opciones: [20, 50, 100, 200], si: c => c.useEmaTrendFilter },
        { nombre: 'useRsiFilter', tipo: 'bool' },
        { nombre: 'rsiTf',        tipo: 'cat', opciones: TF_SWING, si: c => c.useRsiFilter },
        { nombre: 'rsiPeriod',    tipo: 'int', min: 7, max: 25, si: c => c.useRsiFilter },
        { nombre: 'rsiLongMin',   tipo: 'int', min: 45, max: 72, si: c => c.useRsiFilter },
        { nombre: 'rsiShortMax',  tipo: 'int', min: 28, max: 55, si: c => c.useRsiFilter },
        { nombre: 'useMacdFilter', tipo: 'bool' },
        { nombre: 'macdTf',        tipo: 'cat', opciones: TF_SWING, si: c => c.useMacdFilter },
        { nombre: 'useADXFilter',  tipo: 'bool' },
        { nombre: 'adxMode',       tipo: 'cat', opciones: ['adx', 'dmi'], si: c => c.useADXFilter },
        { nombre: 'adxTf',         tipo: 'cat', opciones: TF_SWING_5M, si: c => c.useADXFilter },
        { nombre: 'adxThreshold',  tipo: 'int', min: 15, max: 40, si: c => c.useADXFilter && c.adxMode === 'adx' },
        { nombre: 'diPlusMin',     tipo: 'int', min: 18, max: 38, si: c => c.useADXFilter && c.adxMode === 'dmi' },
        { nombre: 'diMinusMin',    tipo: 'int', min: 18, max: 38, si: c => c.useADXFilter && c.adxMode === 'dmi' },
        { nombre: 'useEmaAngFilter', tipo: 'bool' },
        { nombre: 'emaAngTf',        tipo: 'cat', opciones: TF_SWING_5M, si: c => c.useEmaAngFilter },
        { nombre: 'emaAngLen',       tipo: 'cat', opciones: [50, 100, 200], si: c => c.useEmaAngFilter },
        { nombre: 'emaAngMinSlope',  tipo: 'float', min: 0.05, max: 0.8, escala: 'log', si: c => c.useEmaAngFilter },
        { nombre: 'useDeltaFilter', tipo: 'bool' },
        { nombre: 'deltaVelas',     tipo: 'int', min: 2, max: 20, escala: 'log', si: c => c.useDeltaFilter },
        { nombre: 'useCVDFilter',   tipo: 'bool' },
        { nombre: 'cvdLookback',    tipo: 'int', min: 10, max: 180, escala: 'log', si: c => c.useCVDFilter },
    ],

    // Motor TW MTF (zonas pivot HTF + rechazos / dobles confirmados + filtro de tendencia HTF).
    tw: [
        { nombre: 'twMode',           tipo: 'cat', opciones: ['rejection', 'double', 'both'] },
        { nombre: 'twPivotTf',        tipo: 'cat', opciones: ['15m', '1h', '4h'] },
        { nombre: 'twPatternTf',      tipo: 'cat', opciones: ['5m', '15m', '1h'] },
        { nombre: 'twPivotLen',       tipo: 'int', min: 3, max: 9 },
        { nombre: 'twMaxZones',       tipo: 'int', min: 4, max: 14 },
        { nombre: 'twZoneWidth',      tipo: 'float', min: 0.15, max: 0.75, escala: 'log' },
        { nombre: 'twBreakMargin',    tipo: 'float', min: 0.05, max: 0.40 },
        { nombre: 'twExtraProx',      tipo: 'bool' },
        { nombre: 'twProxPerc',       tipo: 'float', min: 0.10, max: 0.60, si: c => c.twExtraProx },
        { nombre: 'twUseEngulf',      tipo: 'bool' },
        { nombre: 'twUsePinbar',      tipo: 'bool' },
        { nombre: 'twMinEngulfBody',  tipo: 'int', min: 30, max: 65, si: c => c.twUseEngulf },
        { nombre: 'twWickRatio',      tipo: 'float', min: 1.6, max: 3.2, si: c => c.twUsePinbar },
        { nombre: 'twDoubleTol',      tipo: 'float', min: 0.25, max: 1.0, si: c => c.twMode !== 'rejection' },
        { nombre: 'twDoubleMinSep',   tipo: 'int', min: 3, max: 10, si: c => c.twMode !== 'rejection' },
        { nombre: 'twDoubleMaxSep',   tipo: 'int', min: 15, max: 80, si: c => c.twMode !== 'rejection' },
        { nombre: 'twDoubleRetrace',  tipo: 'float', min: 0.6, max: 2.5, si: c => c.twMode !== 'rejection' },
        { nombre: 'twRiskMode',       tipo: 'cat', opciones: ['structural', 'manual'] },
        { nombre: 'twRewardRisk',     tipo: 'float', min: 1.2, max: 3.5, si: c => c.twRiskMode === 'structural' },
        { nombre: 'twStopBufferPerc', tipo: 'float', min: 0.08, max: 1.6, escala: 'log', si: c => c.twRiskMode === 'structural' },
        { nombre: 'twMinStopPerc',    tipo: 'float', min: 0.4, max: 1.4, si: c => c.twRiskMode === 'structural' },
        { nombre: 'twMaxStopPerc',    tipo: 'float', min: 1.8, max: 4.5, si: c => c.twRiskMode === 'structural' },
        { nombre: 'twTakeProfitPerc', tipo: 'float', min: 1.2, max: 6.0, escala: 'log', si: c => c.twRiskMode === 'manual' },
        { nombre: 'twStopLossPerc',   tipo: 'float', min: 0.8, max: 3.5, escala: 'log', si: c => c.twRiskMode === 'manual' },
        { nombre: 'twMaxHoldMinutes', tipo: 'cat', opciones: [0, 720, 1440, 2880, 4320] },
        { nombre: 'useStagedProtection', tipo: 'bool' },
        { nombre: 'twStagedTrig1',    tipo: 'float', min: 0.8, max: 3.5, escala: 'log', si: c => c.useStagedProtection },
        { nombre: 'twStagedRatio1',   tipo: 'float', min: 0.25, max: 0.65, si: c => c.useStagedProtection },
        { nombre: 'twStagedUse2',     tipo: 'bool', si: c => c.useStagedProtection },
        { nombre: 'useLossSizing',    tipo: 'bool' },
        { nombre: 'lossSizingN',      tipo: 'int', min: 2, max: 4, si: c => c.useLossSizing },
        { nombre: 'lossSizingFactor', tipo: 'float', min: 0.4, max: 0.75, si: c => c.useLossSizing },
        { nombre: 'twUseTrendFilter', tipo: 'bool' },
        { nombre: 'twTrendMode',      tipo: 'cat', opciones: ['both', 'long_only'], si: c => c.twUseTrendFilter },
        { nombre: 'twTrendTf',        tipo: 'cat', opciones: TF_MACRO, si: c => c.twUseTrendFilter },
        { nombre: 'twTrendLen',       tipo: 'cat', opciones: [20, 50, 100, 200], si: c => c.twUseTrendFilter },
        { nombre: 'twTrendUseSlope',  tipo: 'bool', si: c => c.twUseTrendFilter },
        { nombre: 'twTrendMinSlope',  tipo: 'float', min: 0.0, max: 0.40, si: c => c.twUseTrendFilter && c.twTrendUseSlope },
    ],
};

// Conjuntos de bloques listos para usar desde la CLI (--bloques).
const PRESETS_BLOQUES = {
    completo:   ['salidas', 'sesion', 'tendencia', 'osciladores', 'estructura', 'flujo', 'auxiliares'],
    'sin-aux':  ['salidas', 'sesion', 'tendencia', 'osciladores', 'estructura', 'flujo'],
    precio:     ['salidas', 'sesion', 'tendencia', 'osciladores', 'estructura'],
    base:       ['salidas', 'sesion', 'tendencia', 'osciladores'],
    salidas:    ['salidas', 'sesion'],
    swing:      ['swing'],
    tw:         ['tw'],
};

// Construye el espacio de búsqueda a partir de los bloques elegidos.
function construirEspacio(bloques, { direccion = 'libre' } = {}) {
    const desconocidos = bloques.filter(b => !BLOQUES[b]);
    if (desconocidos.length) throw new Error(`Bloques desconocidos: ${desconocidos.join(', ')}. Disponibles: ${Object.keys(BLOQUES).join(', ')}`);
    let espacio = bloques.flatMap(b => BLOQUES[b].map(d => ({ ...d, bloque: b })));
    if (direccion === 'long' || direccion === 'short' || direccion === 'ambas') {
        const omitir = new Set(['enableLongs', 'enableShorts']);
        if (direccion === 'long') { omitir.add('rsiShortMax'); omitir.add('diMinusMin'); omitir.add('twTrendMode'); }
        if (direccion === 'short') { omitir.add('rsiLongMin'); omitir.add('diPlusMin'); omitir.add('twTrendMode'); }
        espacio = espacio.filter(d => !omitir.has(d.nombre));
    }
    return espacio;
}

// ── Reparación de combinaciones inválidas ───────────────────────────────────────────────
// El muestreo trata cada parámetro por separado, así que produce combinaciones que violan
// relaciones entre parámetros (ventana horaria invertida, MACD con rápida más lenta que la
// lenta...). Se REPARAN en vez de descartarse: descartar desperdicia el trial y sesga el
// muestreo hacia las zonas del espacio donde por casualidad no hay conflictos.
function reparar(cfg) {
    const c = { ...cfg };

    // Ventana horaria: el backtest exige startHour < endHour, si no nunca opera.
    if (c.endHour != null && c.startHour != null && c.endHour <= c.startHour) {
        c.endHour = Math.min(24, c.startHour + 1);
        if (c.endHour <= c.startHour) { c.startHour = c.endHour - 1; }
    }

    // MACD: la media rápida tiene que ser más corta que la lenta.
    if (c.macdFast != null && c.macdSlow != null && c.macdFast >= c.macdSlow) {
        const tmp = c.macdFast;
        c.macdFast = Math.max(2, Math.min(c.macdSlow - 1, tmp));
        if (c.macdFast >= c.macdSlow) c.macdSlow = c.macdFast + 1;
    }

    // Breakeven: un offset >= trigger deja el stop en o por encima del precio de disparo y la
    // posición cierra casi seguro en la vela siguiente (el server rechaza esa config con 400).
    if (c.useBreakeven && c.breakevenOffset != null && c.breakevenTrigger != null &&
        c.breakevenOffset >= c.breakevenTrigger) {
        c.breakevenOffset = +(c.breakevenTrigger * 0.6).toFixed(4);
    }

    // RSI: umbral de long por debajo del de short haría que ambos lados disparen a la vez en
    // la zona de solape, que no es lo que el filtro quiere decir.
    if (c.rsiLongMin != null && c.rsiShortMax != null && c.rsiShortMax >= c.rsiLongMin) {
        c.rsiShortMax = Math.max(1, c.rsiLongMin - 1);
    }

    // Sin ningún lado habilitado no hay estrategia. Se prenden los DOS: es la reparación
    // simétrica (elegir uno sesgaría la búsqueda hacia ese lado, porque la combinación
    // apagada-apagada sale en 1 de cada 4 sorteos) y además es determinística — un sorteo
    // acá rompería la reproducibilidad del estudio entero.
    if (c.enableLongs === false && c.enableShorts === false) {
        c.enableLongs = true;
        c.enableShorts = true;
    }

    // Reparaciones para el espacio TW MTF
    if (c.twPatternTf && c.twPivotTf && TF_ORD[c.twPatternTf] > TF_ORD[c.twPivotTf]) {
        c.twPatternTf = c.twPivotTf;
    }
    if (c.twUseEngulf === false && c.twUsePinbar === false) {
        c.twUseEngulf = true;
        c.twUsePinbar = true;
    }
    if (c.twDoubleMinSep != null && c.twDoubleMaxSep != null && c.twDoubleMaxSep < c.twDoubleMinSep + 5) {
        c.twDoubleMaxSep = c.twDoubleMinSep + 5;
    }
    if (c.twMinStopPerc != null && c.twMaxStopPerc != null && c.twMaxStopPerc < c.twMinStopPerc + 0.4) {
        c.twMaxStopPerc = +(c.twMinStopPerc + 0.4).toFixed(2);
    }

    return c;
}

// ── Traducción a los parámetros del backtest ────────────────────────────────────────────
// Convierte una config del espacio de búsqueda en el body que espera normalizarParams, y lo
// pasa por ahí. Esto último importa: garantiza que una combinación signifique EXACTAMENTE lo
// mismo por CLI que enviada desde /estrategias, defaults y acotaciones incluidos.
function aParamsBacktest(cfg, fijos) {
    const body = { ...cfg, ...fijos };

    const todosPb = { ...PRESETS_EMA_PULLBACK, ...PRESETS_EMA_PULLBACK_SWING };
    const todosStop = { ...PRESETS_EMA_STOP, ...PRESETS_EMA_STOP_SWING };
    if (cfg.emaPullbackPreset) body.pullbackEMAs = todosPb[cfg.emaPullbackPreset];
    if (cfg.stopEmaPreset)     body.stopEMAs     = todosStop[cfg.stopEmaPreset];
    delete body.emaPullbackPreset;
    delete body.stopEmaPreset;

    // Protección escalonada parametrizada para Swing clásico
    if (cfg.stagedTrig1 != null) {
        const t1 = +cfg.stagedTrig1.toFixed(3);
        const s1 = +(t1 * (cfg.stagedStop1Ratio ?? 0.45)).toFixed(3);
        const t2 = +(t1 * 1.8).toFixed(3);
        const s2 = +(t1 * 1.1).toFixed(3);
        body.stagedLevels = [
            { on: true, trig: t1, stop: s1 },
            { on: cfg.stagedUse2 === true, trig: t2, stop: s2 },
            { on: false, trig: 5, stop: 3 },
        ];
        delete body.stagedTrig1; delete body.stagedStop1Ratio; delete body.stagedUse2;
    }

    // Traducción del bloque TW MTF
    if (cfg.twMode !== undefined) {
        body.strategyType = 'tw_mtf';
        body.twValidationPct = 0;
        const pivLen = cfg.twPivotLen ?? 5;
        body.twConfig = {
            usePivotZones: true,
            pivotTimeframe: cfg.twPivotTf || '1h',
            patternTimeframe: cfg.twPatternTf || '15m',
            pivotLeft: pivLen,
            pivotRight: pivLen,
            maxActiveZones: cfg.twMaxZones ?? 8,
            zoneWidthPerc: cfg.twZoneWidth ?? 0.25,
            breakMarginPerc: cfg.twBreakMargin ?? 0.1,
            invalidateOnClose: true,
            requirePatternNearZone: true,
            useExtraProximityFilter: cfg.twExtraProx !== false,
            patternProximityPerc: cfg.twProxPerc ?? 0.2,
            oneSignalPerVisit: true,
            useBullEngulfing: cfg.twUseEngulf !== false,
            useBearEngulfing: cfg.twUseEngulf !== false,
            useHammer: cfg.twUsePinbar !== false,
            useShootingStar: cfg.twUsePinbar !== false,
            minEngulfBodyPerc: cfg.twMinEngulfBody ?? 40,
            wickBodyRatio: cfg.twWickRatio ?? 2.0,
            oppositeWickMaxRatio: 0.5,
            maxBodyRangePerc: 40,
            useDoubleTop: true,
            useDoubleBottom: true,
            doubleTolerancePerc: cfg.twDoubleTol ?? 0.5,
            doubleMinSeparation: cfg.twDoubleMinSep ?? 5,
            doubleMaxSeparation: cfg.twDoubleMaxSep ?? 50,
            doubleMinRetracePerc: cfg.twDoubleRetrace ?? 1.0,
            confirmDoubleWithNeckline: true,
            doubleInvalidationPerc: 0.5,
        };
        if (cfg.useStagedProtection && cfg.twStagedTrig1 != null) {
            const t1 = +cfg.twStagedTrig1.toFixed(3);
            const s1 = +(t1 * (cfg.twStagedRatio1 ?? 0.45)).toFixed(3);
            const t2 = +(t1 * 1.8).toFixed(3);
            const s2 = +(t1 * 1.1).toFixed(3);
            body.stagedLevels = [
                { on: true, trig: t1, stop: s1 },
                { on: cfg.twStagedUse2 === true, trig: t2, stop: s2 },
                { on: false, trig: 5, stop: 3 },
            ];
        }
        if (fijos.direccionFija === 'long') body.twTrendMode = 'long_only';
        if (fijos.direccionFija === 'short') body.twTrendMode = 'short_only';
        for (const k of ['twPivotTf','twPatternTf','twPivotLen','twMaxZones','twZoneWidth','twBreakMargin','twExtraProx','twProxPerc','twUseEngulf','twUsePinbar','twMinEngulfBody','twWickRatio','twDoubleTol','twDoubleMinSep','twDoubleMaxSep','twDoubleRetrace','twStagedTrig1','twStagedRatio1','twStagedUse2']) {
            delete body[k];
        }
    }

    // Dirección fija pedida por CLI (--direccion long|short|ambas)
    if (fijos.direccionFija === 'long') { body.enableLongs = true; body.enableShorts = false; }
    else if (fijos.direccionFija === 'short') { body.enableLongs = false; body.enableShorts = true; }
    else if (fijos.direccionFija === 'ambas') { body.enableLongs = true; body.enableShorts = true; }
    delete body.direccionFija;

    // Filtros de posicionamiento (long/short ratio de Binance): fuera del estudio salvo que se
    // pidan explícitamente. Su histórico es mucho más corto que el de las velas, así que
    // dejarlos entrar recortaría en silencio el período con el que se puede validar.
    body.useTopTraderFilter = fijos.useTopTraderFilter === true;
    body.useRetailFilter    = fijos.useRetailFilter === true;
    body.useTopSlopeFilter  = fijos.useTopSlopeFilter === true;

    return normalizarParams(body);
}

// Los parámetros que NO se buscan y quedan clavados en toda la corrida. Perfil de riesgo y
// costos: son datos de la cuenta real, no cosas que el optimizador deba "descubrir". Dejar
// que el optimizador suba la palanca es apalancar ruido, no encontrar señal.
function fijosPorDefecto() {
    return {
        posicionTipo:  'porc_capital_actual',
        posicionValor: 100,
        palancaActivo: true,
        palancaValor:  5,
        commission:    0.04,
        slippagePerc:  0.02,
        fundingPerc:   0.01,
        initialCapital: 1000,
    };
}

// Firma estable de una config, para detectar combinaciones repetidas. Solo incluye los
// parámetros ACTIVOS: dos configs que difieren en el período de un RSI apagado son la misma
// estrategia y no tiene sentido gastar un trial en volver a evaluarla.
function firma(cfg, espacio) {
    return espacio
        .filter(d => !d.si || d.si(cfg))
        .map(d => `${d.nombre}=${cfg[d.nombre]}`)
        .sort()
        .join('&');
}

module.exports = {
    BLOQUES, PRESETS_BLOQUES, PRESETS_EMA_PULLBACK, PRESETS_EMA_STOP,
    construirEspacio, reparar, aParamsBacktest, fijosPorDefecto, firma,
};

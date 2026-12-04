# Mapa de /simulacion — Funded Traders Club (Trading Algo Academy)

Relevado el 2026-12-04 operando la sección real con una cuenta de prueba (estrategia "TEST-MAPA"/"TEST-40").
Todo lo marcado **[Verificado]** se probó en vivo; **[Inferido]** se deduce de lo observado; **[No probado]** queda abierto (ver sección 9).
El archivo `ftc_sim_engine.py` es una implementación de referencia que reproduce todos los casos verificados (tests incluidos).

---

## 1. Qué es

Simulador de **carrera de fondeo con paper trading**. El usuario opera en TradingView (u otra fuente), carga cada trade con captura, y el Hub calcula balance, piso trailing, consistencia, días ganadores, retiros, gasto y ROI.

Estructura: **3 bloques** independientes. Cada bloque tiene 1 slot de **Challenge** y 1 slot de **Funded** (la funded se desbloquea solo al pasar el challenge de ese bloque).

### Rutas
| Ruta | Función |
|---|---|
| `/simulacion` | Tablero: 6 KPIs, 3 challenges, 3 funded, comparativa de estrategias, Exportar Excel, Reiniciar |
| `/simulacion/<uuid>` | Detalle de una cuenta (challenge o funded): tarjetas, trades, días, retiros |
| `/simulacion/certificados` | Lista de certificados (fondeo y payout), cada uno con link público |
| `/simulacion/cuanto-cuesta-fondearte` | Calculadora de gasto en evaluaciones/activaciones |
| `/simulacion/pass-rate` | Simulador Monte Carlo de pass rate + bankroll/ROI |
| `/api/sim/export` | Exportar Excel (no se descargó; ver sección 9) |

---

## 2. Tablero `/simulacion`

### KPIs (fórmulas verificadas)
| KPI | Fórmula |
|---|---|
| Gasto en cuentas | Σ costo de **cada intento de challenge** (la funded **no** cobra). Subtítulo: "N cuenta(s) creadas" = challenges + funded |
| Retiros | Σ **neto cobrado** (después del reparto 80/90%). Subtítulo: "de N funded" |
| Funded | cantidad de funded activadas |
| ROI | Retiros − Gasto (muestra signo, p. ej. `-$100`, `+$2,173`) |
| Quemadas | cuentas quemadas (challenge o funded) |
| Challenges pasados | cantidad de challenges aprobados |

### Tarjeta de challenge
- Vacía: botón **Empezar bloque** → abre el formulario de creación (sección 3).
- Activa: `● ACTIVA`, balance grande, `+P&L`, `Piso: $X · margen $Y`, `Objetivo: faltan $Z`, y línea `estrategia · con/sin promediadas · riesgo low/high · N día(s) · intento #K`. Click en la tarjeta abre el detalle.
- Pasada: `✓ PASADA`, mensaje "Pasado — activá la funded abajo. Podés arrancar el siguiente intento acá:" + botón **Nueva cuenta (+$costo)**. Aparece **HISTORIAL** (`✓ Intento #1 · 4 día(s) · +$3,000`).
- El bloque admite varios intentos sucesivos (intento #1, #2…), cada uno suma su costo al gasto.

### Tarjeta de funded
- Bloqueada: "Pasá el challenge del bloque N para desbloquear la funded."
- Desbloqueada: "Challenge del bloque N pasado ✓ — podés activar la funded." → **✓ Activar funded** → elegir fuente de trades → **Activar funded** / Cancelar.
- Activa: `● ACTIVA`, balance, piso, margen, **Días ganadores: n/5**, `retirado $X`.
- Quemada: `🔥 QUEMADA` y botón **🔥 Archivar y liberar bloque** ("se desbloquea pasando otro challenge").

### Otros controles
- **📊 Exportar Excel** → `GET /api/sim/export`.
- **↺ Reiniciar simulación** (borra todo; **no se usó**).
- **COMPARATIVA DE ESTRATEGIAS**: agrupa por `estrategia · promediadas/sin promediadas · riesgo` y muestra `N cuenta(s) · X 🔥 · Y ✓`.

---

## 3. Formulario "Empezar bloque" (crear challenge)

| Campo | Valor por defecto | Notas |
|---|---|---|
| Estrategia (nombre) | vacío (placeholder "ej. ORB, RTP 50, Scalping NY…") | Etiqueta de agrupación. En fuente Backtest debe coincidir con el *Name* de la estrategia en NT8 |
| Fuente de los trades | **Manual (TradingView)** | Manual / Auto (Sim de Ninja) / Replay (Playback101) / Backtest (Analizador) |
| Cuenta ($) | 50000 | Balance inicial |
| Objetivo ($) | 3000 | Ganancia requerida |
| Drawdown trailing ($) | 2000 | |
| Costo cuenta ($) | 100 | Se suma al gasto en cada intento |
| Consistencia | 50% | Opciones: 50% / 40% |
| Riesgo | Low | Low / High (solo etiqueta de agrupación) |
| Estrategia con promediadas | destildado (con el valor por defecto la tarjeta dice "sin promediadas"); al tildarlo pasó a "Promediadas" | Solo etiqueta |

Botones: **Crear cuenta** (muestra "Creando…") / **Cancelar**.

### Fuentes de trades [Verificado: textos de la UI]
| Fuente | Comportamiento |
|---|---|
| Manual (TradingView) | Se cargan a mano con captura. Genera certificados |
| Auto (Sim de Ninja) | Los trades de esa cuenta Sim entran solos vía **TAA Hub Agent**, solo los posteriores a la creación. **Carga manual deshabilitada** |
| Replay (Playback101) | Entran solos vía TAA Hub Agent aunque tengan fechas históricas (cuentan los grabados desde ahora). **Sin certificados** |
| Backtest (Analizador) | Nombre debe coincidir con el de NT8. **Solo entra la PRIMERA corrida** del Analizador; para otra variante reemplazar la cuenta o usar otro bloque. **Sin certificados** |

---

## 4. Detalle de cuenta `/simulacion/<uuid>`

Encabezado: `SIMULACIÓN · CHALLENGE|FUNDED · BLOQUE N` · `$balance0 · estrategia · Promediadas/Sin promediadas · riesgo X` · línea de reglas (`Objetivo $3,000 · consistencia 50% · trailing $2,000`, o en funded `Trailing $2,000 · retiro (máx. 4) con 5 días en verde`). Botón ✕ cierra.

### Tarjetas (challenge)
BALANCE (`+P&L`) · PISO TRAILING (`Margen`) · OBJETIVO (`Faltan $X` / `Alcanzado ✓`) · CONSISTENCIA n% (`mejor día ÷ ganancia total`, texto "Tu mejor DÍA aporta $X del total", o "OK · ningún día supera la regla" si cumple).

### Tarjetas (funded)
BALANCE · PISO TRAILING · RETIRADO (`n/5 días ganadores · k/4 retiros`) · DÍAS OPERADOS (`Mejor día $X`).

### Formulario "+ Cargar trade"
| Campo | Detalle |
|---|---|
| Fecha | date, por defecto hoy |
| Hora (tu zona) | time, por defecto ahora |
| Instrumento | texto, por defecto **MNQ** |
| Dirección | Long / Short |
| Resultado | TP / SL / Manual / BE (etiqueta; el efecto lo define el P&L) |
| P&L (USD, +/−) | número con signo (placeholder "-150 o 300") |
| **Captura TradingView \*** | **obligatoria**; acepta png/jpeg/webp. Sin captura: error "La captura de TradingView es obligatoria" |
| Nota (opcional) | texto |

Botones: **Guardar trade** / Cancelar. Tabla de trades: `FECHA · INSTRUMENTO · DIR · RESULTADO · P&L · CAPTURA (📷 Ver) · NOTA` con ✎ editar y ✕ borrar. Tabla "Días": `fecha · +P&L del día · cierre $X`.
La pantalla actualiza con ~1–3 s de retraso tras guardar.

### Retiros (solo funded)
Cuando se cumplen las condiciones aparece **💵 Retirar $N**. Al clickear se abre un panel:
- `Retiro bruto (50% de la ganancia no retirada): $X`
- `Reparto: [80%] [90%]` → `Cobrás $Y`
- Fecha (por defecto **hoy**) · **Confirmar retiro** / Cancelar
- Tabla "Retiros": `fecha · bruto · reparto · cobrado · 📜 Cert · ✕` (borrar pide "¿Borrar retiro? Sí / No").
- El botón recuerda el último reparto elegido.

---

## 5. Reglas del motor (núcleo para replicar)

El motor **reproduce todos los eventos (trades y retiros) en orden cronológico** (fecha, luego hora) cada vez que se carga/edita/borra algo. Por eso la fecha de un retiro importa (ver 5.7).

### 5.1 Balance y piso trailing [Verificado]
- `balance = balance0 + Σ P&L − Σ retiros brutos`
- **El piso se calcula sobre el CIERRE DIARIO**, no sobre el pico intradía:
  `piso = min( balance0 , max(cierres diarios ∪ {balance0}) − DD )`
- Ejemplos: balance0 50.000/DD 2.000 → inicio piso 48.000. Día 1: +500 −300 → cierre 50.200 → piso **48.200** (con solo el +500 mostraba 48.500, así que el piso del día se recalcula sobre el cierre parcial). Cierres 50.600 → 48.600. Cierre 52.100 → **50.000** (tope = balance inicial; sin tope habría sido 50.100). Misma lógica en funded.
- El **día** es el día calendario en la zona horaria del usuario.

### 5.2 Quiebre / "Quemada" [Verificado]
- La cuenta se quema **en el momento** en que un trade deja el balance por debajo del piso (evaluación **trade a trade**, no al cierre del día): con piso 50.000 y balance 53.026, un trade de −3.100 (balance 49.926) la quemó aunque después hubiera un +3.200 el mismo día.
- El trade causante queda marcado **"quemó la cuenta"** (rojo) y aparece "🔥 Quemada — creá una cuenta nueva desde el bloque".
- Se evalúa contra el piso de los cierres **previos** [Inferido: el piso del propio día no se probó intradía].
- Los retiros ya cobrados siguen contando en el KPI Retiros tras quemar.

### 5.3 Pase del challenge [Verificado]
Pasa cuando se cumplen **ambas**:
1. `ganancia total ≥ objetivo`
2. `mejor día ≤ consistencia × ganancia total` (**borde inclusivo**: 50,0% con regla 50% pasó; 40,0% con regla 40% pasó)

- Si se alcanza el objetivo pero no la consistencia: mensaje "🎯 Objetivo alcanzado, pero la consistencia del 40% todavía no se cumple. La regla es por DÍA: ningún día puede aportar más del 40% del beneficio total… con un beneficio total de $5,000 el challenge pasa solo". → ganancia mínima = `mejor día ÷ consistencia`. Se puede seguir cargando trades.
- Al pasar: estado "✓ Pasada — activá la funded desde el bloque", **se bloquean más trades** (desaparece "+ Cargar trade"), aparece botón **🏆 Certificado de fondeo**.
- Consistencia mostrada: `mejor día ÷ ganancia total` (100% con un solo día; "—" sin trades).
- Mínimo de días: **no se detectó** (se pasó en 4 días).

### 5.4 Funded [Verificado]
- Arranca con balance0, piso `balance0 − DD`, contador **Días ganadores 0/5**; hereda DD del challenge. No cobra costo.
- **Día ganador = P&L neto del día > 0** (+$1 cuenta). Días en 0 o negativos **no suman ni restan**.
- **Retiro disponible** cuando `días ganadores desde el último retiro ≥ 5` **y** `retiros < 4`.
- La consistencia **no bloquea el retiro** en funded (un mejor día de $3.000 sobre $5.051 = 59% > 50% igual permitió cobrar) [Verificado en ese caso].

### 5.5 Fórmula del retiro [Verificado con 7 casos]
```
bruto  = 0.50 × (ganancia_total_acumulada − Σ brutos ya retirados)      # sin redondear
cobrás = bruto × reparto            # reparto ∈ {0.80, 0.90}
```
- La UI **redondea solo al mostrar**; internamente (certificado) guarda decimales: bruto 2.525,5 × 0,9 = **$2.272,95** (se ve "$2,273").
- Al retirar: `balance −= bruto`, `contador de días ganadores = 0`, `retiros += 1`. El piso **no baja**.
- Ejemplos: ganancia 5.051 → bruto 2.525,5 → cobrás 2.272,95 (90%) / 2.020,4 (80%). Ciclos de 5 días de +100: 225 → 338 (337,5) → 394 (393,75) → 422.
- **Tope: 4 retiros**. Tras el 4º no vuelve a aparecer el botón aunque haya 5/5 días ganadores; la cuenta sigue operable.

### 5.6 Costos y ROI [Verificado]
- Costo por intento de challenge = campo "Costo cuenta". Activar funded = $0.
- `ROI = Σ cobrado − Σ costos`. Una funded quemada no revierte lo cobrado.

### 5.7 Trampa de fechas en retiros [Verificado]
El retiro toma por defecto la **fecha de hoy**. Si es anterior a los trades, el replay cronológico aplica el descuento bruto al inicio (50.000 − 2.526 = 47.474 < piso 48.000) y la cuenta **queda quemada** en el primer trade. Borrar el retiro (✕ → Sí) la restaura. Regla: fecha de retiro ≥ fecha del último trade.

### 5.8 Certificados [Verificado]
- Tipos: 🏆 **Cuenta fondeada · $balance0** (fecha = día del último trade que pasó el challenge) y 💵 **Payout · $monto** (fecha del retiro, monto con decimales).
- IDs correlativos globales `FTC-AAAA-NNNNN` (ej. `FTC-2026-00025`, `FTC-2026-00027`), cada uno con link público.
- Solo fuente **Manual** garantiza certificados (Replay y Backtest: "Sin certificados"; Auto no lo aclara).

---

## 6. Calculadora "¿Cuánto cuesta fondearte?" (`/simulacion/cuanto-cuesta-fondearte`)

Pasos: 01 Empresa y cuenta → 02 Lo que pagás → 03 Tus números → 04 Comparar con cuenta sin fee → 05 Lo que gastarías → 06 Con vs sin activación → 07 Cupones.

- Empresas: Apex Trader Funding, Lucid Trading, Tradeify, Topstep, My Funded Futures, FundedNext Futures, Blue Guardian Futures, Bulenox, Earn2Trade, NYS Markets. Cada una con su catálogo de cuentas (Apex: 25K/50K/100K/150K Intradía y EOD, y EOD sin fee de activación). Los datos de ejemplo (Apex 25K Intradía): objetivo $1.500, DD $1.000, activación $89, lista $167, cupón SAVENOW −90% → $16,70. Precios "leídos de la web de cada empresa el 8 nov 2026".
- Entradas: precio de lista, % descuento, fee de activación, **N evaluaciones** (1–200), **% que aprobás** (presets 10/20/35/50/70).
- Fórmulas **[Verificado con el ejemplo: 10 evals, 20%]**:
  - `fondeadas = round(N × p)`
  - `gasto = N × precio_con_descuento + fondeadas × activación` → 10×16,70 + 2×89 = **$345**
  - `costo por funded = gasto ÷ fondeadas` → $172,50
  - `P(ninguna) = (1 − p)^N` → 10,7%
  - Comparación contra cuenta sin fee: `punto de equilibrio p* = (precio_sin_fee − precio_con_fee) ÷ activación` → (50,40 − 16,70)/89 = **37,9%**; si p < p* conviene la cuenta con activación.
- Sección de cupones TAA (ej. Blue Guardian `2BL2`, NYS Markets `TAA`).

---

## 7. Simulador "Pass rate y bankroll" (`/simulacion/pass-rate`)

### 01 Simulador de pass rate (Monte Carlo, 20.000 cuentas)
Controles (rangos): Win Rate 20–90% (def. 55) · Riesgo:Beneficio 0,5–4 (def. 1,0) · Riesgo por operación 0,1–4% (def. 0,50% = $250 en 50K) · Objetivo 2–15% (def. 6% = $3.000) · Max Drawdown 1–12% (def. 4% = $2.000) · Cantidad de cuentas 1–20 (def. 10) · Trailing sí/no.
- Salidas: **% de cuentas que ganarías** (def. 58%) / perderías (42%), gráfico de 10 trayectorias, y "una cuenta fondeada cobra su primer payout el 77% de las veces (objetivo de payout = la mitad del de evaluación, 3%)".
- Matriz (filas riesgo por operación, columnas win rate; RR=1):

| Riesgo \ WR | 40% | 50% | 60% | 70% |
|---|---|---|---|---|
| 0,35% | 0 | 23 | 95 | 100 |
| 0,50% | 0 | 24 | 85 | 99 |
| 1% | 5 | 25 | 62 | 89 |
| 2% | 15 | 30 | 51 | 72 |
| 4% | 17 | 24 | 36 | 51 |

- **Replicación [Verificado]**: simular trades i.i.d. (gana con prob. WR sumando `riesgo×RR`, pierde `riesgo`), piso trailing **= pico − DD sin tope** evaluado por trade, sin límite de operaciones, pasa al llegar al objetivo. Calza 58/24/85/99; ±2 pts en el resto (`pass_rate_mc` en el .py).

### 02 Fase 2: bankroll y ROI [Verificado exacto]
Entradas (defaults): Pass rate evaluación 55% · Coste por evaluación $60 · Tasa de payout fondeada 74% · Payouts medios por cuenta 2 · Payout medio $800 · Bankroll $600. Botón "Usar los valores de mi simulador".
```
EV por intento   = pass × tasaPayout × payoutsPorCuenta × payoutMedio − coste     = 0.55×0.74×2×800 − 60 = $591,2
intentos         = floor(bankroll / coste)                                         = 10
con tu bankroll ganarías = EV × intentos                                           = $5.912
ROI por $        = EV / coste                                                      = +985%
coste real por funded = coste / pass                                               = $109
P(≥1 funded)     = 1 − (1 − pass)^intentos ;  P(fundir bankroll) = (1 − pass)^intentos
```

---

## 8. Flujo completo observado (caso de prueba)

1. Empezar bloque 1 (50K/3000/2000/100, 50%) → cuenta creada, gasto $100.
2. Trades: +500 y −300 (4 dic), +400 (5 dic), +1.500 (6 dic), +900 (7 dic) → balance 53.000, consistencia 50,0% → **PASADA**, certificado de fondeo.
3. Activar funded → 8 trades (incluye +1, 0 y −50) → 5/5 días ganadores con $951 de ganancia → "Retirar $428" (50%×951×0,9).
4. Retiro con fecha de hoy → quemó la cuenta (5.7) → se borró y se repitió con fecha 17 dic → cobrado $2.273, certificado de payout.
5. Segundo retiro: 5 días de +100 → $1.361.
6. Trade de −3.100 → balance 49.926 < piso 50.000 → **quemada**.
7. Bloque 2 (40%, riesgo High, promediadas): +2.000, +1.000 → objetivo alcanzado sin consistencia; +1.000, +1.000 → ganancia 5.000, 40,0% → pasada. Funded → 4 ciclos de 5 días de +100 → retiros 225/338/394/422 (= $1.378) y 5º retiro no disponible.
8. Tablero final: gasto $200 · retiros $3.651 · funded 2 · ROI +$3.451 · quemadas 1 · challenges pasados 2.

---

## 9. Lo que NO se probó (para validar antes de dar por cerrado el clon)

- Si el quiebre usa `<` o `≤` (balance exactamente igual al piso).
- Quiebre intradía con el piso del **mismo día** (¿usa cierres previos o el cierre parcial?).
- Mínimo de días operados en challenge; máximo de días; límite de tiempo.
- Si hay **piso mínimo de balance** o monto mínimo/máximo para retirar.
- Reglas de consistencia en funded más allá de lo observado (no bloqueó el retiro).
- Qué pasa con el challenge quemado (se probó solo la funded): botón "Nueva cuenta", intento #2.
- Contenido real del Excel `/api/sim/export` (no se descargó para no bajar archivos sin tu OK).
- Fuentes Auto/Replay/Backtest en acción (requieren el TAA Hub Agent / NinjaTrader).
- Edición de trades (✎) y efecto de borrar trades en cadena sobre retiros ya hechos.
- Límite de 3 bloques y comportamiento al archivar una funded quemada.
- Si el bruto del retiro puede ser ≤ 0 o si el botón se oculta en ese caso.

## 10. Datos de prueba que quedaron en tu cuenta

Creé en tu simulación: challenges bloque 1 y 2 (pasados), funded bloque 1 (quemada) y bloque 2 (activa con 4 retiros), más ~45 trades con capturas de prueba (imágenes dummy) y los certificados de fondeo y de payout que se generaron. **No usé "Reiniciar simulación"**; si querés dejar el tablero en cero ese botón lo hace.

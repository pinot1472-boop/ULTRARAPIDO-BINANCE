# Binance Volume Alerts (personal) · v2 en tiempo real

Escanea todos los pares spot de Binance contra USDT y te envía una alerta **a tu Telegram personal** cuando un par empieza a subir con volumen anormal.

No compra ni vende. No publica nada en ningún canal. Tú decides si haces algo.

## Qué cambió respecto a la v1 (y por qué llegabas tarde)

La v1 miraba velas de 1 minuto y **solo avisaba cuando la vela cerraba**, y además exigía que la vela completa ya hubiera subido ≥2 %. El aviso llegaba hasta ~60 s tarde y con buena parte del movimiento ya hecho.

La v2:

- Usa un único stream de Binance, `!miniTicker@arr` (todos los pares, 1 actualización por segundo), y analiza **ventanas móviles de segundos**. Avisa mientras la subida ocurre.
- Calienta en 60–150 s tras arrancar (la v1 necesitaba 20 minutos de historial tras cada reinicio).
- Manda los avisos por una cola: el escáner nunca espera a Telegram, y la conexión con Telegram se mantiene caliente.
- Tiene dos niveles de aviso y mide qué pasó con el precio después de cada uno.
- **Ya no escribe tu token de Telegram en los logs.** La v1 lo hacía sin querer en cada envío (`httpx` registra la URL completa, y la de Telegram lleva el token). Si compartiste esos logs con alguien, regenera el token en @BotFather (`/revoke`).

## Los dos niveles de aviso

| Nivel | Cuándo salta | Para qué sirve |
|---|---|---|
| 🚀 **PUMP** | El precio sube ≥ `PUMP_MOVE` desde el mínimo de los últimos `PUMP_WINDOW` s, con volumen ≥ `PUMP_VOL_X` veces lo normal y ≥ `PUMP_MIN_USDT` negociados, y sigue en máximos | Ir a mirar **ya**, a los pocos segundos de empezar |
| 👀 **VIGILANCIA** | Volumen anormal que se acumula y se acelera durante `PRE_WINDOW` s y el precio sube de forma neta ≥ `PRE_MIN_MOVE` | Señal temprana, más débil y más ruidosa. Si el par explota después, el aviso 🚀 te dice cuánto antes te avisó la vigilancia |

"Lo normal" es el ritmo medio de volumen de las últimas 24 h de ese par. Cada aviso incluye el cambio de las últimas 24 h, para que veas si llegas a una moneda que acaba de despertar o a una que ya subió un 80 %.

## Lo que NO hace

**No predice qué moneda va a explotar dentro de 2 minutos.** Nadie puede hacerlo de forma fiable. En los pumps organizados, las anomalías detectables aparecen muy poco antes de que empiece el movimiento (quien compra antes es quien lo organiza), y lo que funciona en la práctica, según la literatura académica sobre detección de pumps, es detectarlos a los pocos segundos de empezar. Eso es lo que hace este bot.

La 👀 VIGILANCIA es una heurística: cuando un movimiento se construye despacio, puede avisar con antelación; cuando es instantáneo, no hay nada que ver antes.

## Medir si te sirve (importante)

El bot sigue el precio 1, 5 y 15 minutos después de cada aviso y cada `SUMMARY_HOURS` horas te manda un resumen por Telegram: cuántos avisos hubo, qué porcentaje estaba en positivo, el máximo y el mínimo medios en 15 minutos y, para las vigilancias, cuántas acabaron en 🚀 PUMP y con cuánta antelación media.

Las cifras son brutas (sin comisiones ni deslizamiento) y las estadísticas se reinician cuando el servicio se reinicia. Con pocos avisos no son concluyentes: espera a tener decenas antes de tocar umbrales o de poner dinero real detrás. Cada línea `ALERTA` y `RESULTADO` también queda en los logs de Railway.

## Puesta en marcha

1. Crea el bot con @BotFather en Telegram y guarda el token.
2. Escribe a tu bot una vez y obtén tu chat ID (por ejemplo con @userinfobot).
3. Sube esta carpeta a un repositorio de GitHub (sin `.env`).
4. En Railway: New Project → Deploy from GitHub repo.
5. En Variables, añade `TELEGRAM_TOKEN` y `TELEGRAM_CHAT_ID` (el resto es opcional, ver `.env.example`).
6. Railway detecta el `Procfile` y ejecuta `worker: python bot.py`. Revisa los logs: cada minuto verás una línea `♥` con el número de pares, las actualizaciones por minuto y el retraso del feed.

Si actualizas desde la v1, las variables `INTERVAL`, `WINDOW`, `VOL_RATIO`, `MIN_MOVE`, `MIN_QUOTE_VOL` y `STREAMS_PER_CONN` ya no se usan (puedes borrarlas). `COOLDOWN` sí se mantiene.

## Variables

| Variable | Por defecto | Qué hace |
|---|---|---|
| `PUMP_WINDOW` | 60 | Segundos que mira hacia atrás el aviso 🚀 |
| `PUMP_MOVE` | 0.015 | Subida mínima (0.015 = 1.5 %) |
| `PUMP_VOL_X` | 5 | Volumen de la ventana vs. lo normal |
| `PUMP_MIN_USDT` | 20000 | USDT mínimos negociados dentro de la ventana |
| `COOLDOWN` | 600 | Segundos entre dos avisos 🚀 del mismo par |
| `PRE_ENABLED` | 1 | `0` desactiva la 👀 VIGILANCIA |
| `PRE_WINDOW` | 150 | Segundos que mira la vigilancia |
| `PRE_VOL_X` | 8 | Volumen vs. lo normal |
| `PRE_MIN_MOVE` | 0.004 | Subida neta mínima (0.4 %) |
| `PRE_MIN_USDT` | 25000 | USDT mínimos en la ventana |
| `PRE_COOLDOWN` | 900 | Segundos entre dos vigilancias del mismo par |
| `PRE_MAX_PER_HOUR` | 12 | Tope de vigilancias por hora |
| `MIN_24H_USDT` | 100000 | Ignora pares con menos volumen de 24 h |
| `MAX_ALERTS_PER_MIN` | 8 | Tope global de avisos por minuto (evita inundarte cuando se mueve todo el mercado) |
| `SUMMARY_HOURS` | 6 | Cada cuántas horas llega el resumen (`0` = nunca) |
| `EXCLUDE` | (vacío) | Monedas base a ignorar, separadas por comas (`USDC,FDUSD`) |
| `QUOTE_ASSET` | USDT | Moneda de cotización a escanear |

Avanzadas: `BINANCE_WS` (por defecto `wss://stream.binance.com:9443`; también existe `wss://stream.binance.com:443`) y `STALL_TIMEOUT` (segundos sin datos antes de reconectar).

## Ajustes típicos

- **Recibes demasiados avisos:** sube `PUMP_VOL_X` (8–10), `PUMP_MIN_USDT` (40000) o `PUMP_MOVE` (0.02). Pon `PRE_ENABLED=0` si la vigilancia te distrae.
- **Te siguen llegando tarde o te pierdes pumps pequeños:** baja `PUMP_MOVE` (0.01) y `PUMP_MIN_USDT` (10000). Avisará antes y con más ruido; mira el resumen para ver si compensa.
- **Moneda recién listada:** salta como cualquier otra en cuanto cumple las condiciones; el bot calcula "lo normal" con su volumen de 24 h.

## Notas

- Si ves errores 451 o 403 de Binance, es la comprobación regional de Binance sobre la IP del servidor. Prueba otra región del servicio en Railway.
- Telegram permite en un chat privado en torno a 1 mensaje por segundo (con ráfagas cortas); el bot gestiona los límites 429 esperando lo que Telegram pida.
- El volumen "normal" es la media de 24 h, porque es lo que da el stream. No distingue horas del día, y un pico enorme de hace exactamente 24 h puede tapar parcialmente el volumen nuevo del mismo par (en ese caso el aviso puede llegar algo más tarde, nunca habrá avisos falsos por eso).
- Tras una reconexión (Binance corta la conexión cada 24 h) el bot descarta el hueco y vuelve a calentar 60–150 s.
- Para operar, usa tu propia plataforma manualmente. Este proyecto no contiene lógica de trading.
- Las alertas no son recomendaciones de inversión. Muchos picos de volumen son falsos o llegan tarde, y entrar en un pump ya empezado es especialmente arriesgado en monedas pequeñas. Usa tamaños que puedas perder y revisa el resumen antes de confiar en las señales.

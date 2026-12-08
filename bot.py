"""
Escáner personal de pumps en Binance (spot) con alertas a tu Telegram.
NO ejecuta órdenes. Solo te avisa para que decidas tú manualmente.

v2 · tiempo real
  Antes: miraba velas de 1 minuto y solo avisaba cuando la vela CERRABA
         (hasta 60 s tarde y con la subida ya hecha).
  Ahora: una única conexión a !miniTicker@arr (todos los pares, 1 actualización
         por segundo) y ventanas móviles de segundos. Avisa MIENTRAS sube.

  👀 VIGILANCIA  volumen anormal acumulándose + el precio empieza a subir.
                 Señal temprana y débil: muchas veces no pasa nada.
  🚀 PUMP        subida en curso con volumen anormal.

  Además mide qué hizo el precio 1, 5 y 15 min después de cada aviso y te manda
  un resumen, para ajustar los umbrales con datos reales y no a ojo.

Nota: nadie puede predecir con fiabilidad qué moneda explotará dentro de 2 minutos.
Lo que sí se puede es reducir el retraso: avisar a los pocos segundos de empezar.
"""
import asyncio
import collections
import json
import logging
import os
import time

import httpx
import websockets
from websockets.exceptions import ConnectionClosedOK

# ───────────────────────────── Configuración ─────────────────────────────
TELEGRAM_TOKEN = os.environ["TELEGRAM_TOKEN"]
CHAT_ID = os.environ["TELEGRAM_CHAT_ID"]
QUOTE = os.environ.get("QUOTE_ASSET", "USDT").upper()
EXCLUDE = {x.strip().upper() for x in os.environ.get("EXCLUDE", "").split(",") if x.strip()}


def num(name, default):
    return float(os.environ.get(name, default))


# 🚀 PUMP: subida en curso
PUMP_WINDOW = num("PUMP_WINDOW", 60)          # segundos que mira hacia atrás
PUMP_MOVE = num("PUMP_MOVE", 0.015)           # subida mínima desde el mínimo de la ventana (0.015 = 1.5%)
PUMP_VOL_X = num("PUMP_VOL_X", 5)             # volumen de la ventana vs. su ritmo normal (media de 24 h)
PUMP_MIN_USDT = num("PUMP_MIN_USDT", 20000)   # volumen mínimo negociado dentro de la ventana
COOLDOWN = num("COOLDOWN", 600)               # segundos entre dos avisos PUMP del mismo par

# 👀 VIGILANCIA: volumen anormal + el precio empieza a subir
PRE_ENABLED = os.environ.get("PRE_ENABLED", "1") == "1"
PRE_WINDOW = num("PRE_WINDOW", 150)
PRE_VOL_X = num("PRE_VOL_X", 8)
PRE_MIN_MOVE = num("PRE_MIN_MOVE", 0.004)     # subida mínima (0.004 = 0.4%)
PRE_MIN_USDT = num("PRE_MIN_USDT", 25000)
PRE_COOLDOWN = num("PRE_COOLDOWN", 900)
PRE_MAX_PER_HOUR = int(num("PRE_MAX_PER_HOUR", 12))

# Filtros y frenos generales
MIN_24H_USDT = num("MIN_24H_USDT", 100000)    # ignora pares con menos volumen en 24 h
MAX_ALERTS_PER_MIN = int(num("MAX_ALERTS_PER_MIN", 8))
SUMMARY_HOURS = num("SUMMARY_HOURS", 6)       # 0 = sin resumen

# Técnicos (normalmente no hace falta tocarlos)
TELEGRAM_API = os.environ.get("TELEGRAM_API", "https://api.telegram.org").rstrip("/")
BINANCE_WS = os.environ.get("BINANCE_WS", "wss://stream.binance.com:9443").rstrip("/")
STALL_TIMEOUT = num("STALL_TIMEOUT", 20)      # segundos sin datos -> reconectar
STALE_SEC = num("STALE_SEC", 120)             # un aviso que lleva más tiempo en cola ya no sirve
TRACK_POLL = num("TRACK_POLL", 5)

RECENT = 30         # ventana corta (s) para comprobar que el volumen se está acelerando
PRE_ACCEL = 0.3     # la vigilancia exige que >=30% del volumen sea de los últimos RECENT s
NEAR_HIGH = 0.997   # el precio debe estar a <0.3% del máximo de la ventana (sigue subiendo)
HORIZONS = (60, 300, 900)                      # segundos a los que se mide el resultado
KEEP = max(PUMP_WINDOW, PRE_WINDOW, RECENT) + 30

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
# httpx escribe en INFO la URL completa de cada petición, y la de Telegram lleva tu token. Se silencia.
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("httpcore").setLevel(logging.WARNING)
log = logging.getLogger("bot")


# ───────────────────────────── Utilidades ─────────────────────────────
def scrub(e):
    """Quita el token de Telegram de los mensajes de error antes de loguearlos."""
    return str(e).replace(TELEGRAM_TOKEN, "***")


def fmt_price(p):
    if p >= 1000:
        return f"{p:,.2f}"
    if p >= 1:
        return f"{p:.4f}".rstrip("0").rstrip(".")
    return f"{p:.8f}".rstrip("0").rstrip(".") or "0"


def fmt_usd(x):
    if x >= 1e6:
        return f"{x / 1e6:.1f}M"
    if x >= 1e3:
        return f"{x / 1e3:.0f}K"
    return f"{x:.0f}"


def fmt_dur(sec):
    sec = int(sec)
    if sec < 60:
        return f"{sec} s"
    m, s = divmod(sec, 60)
    if m < 60:
        return f"{m} min {s} s"
    h, m = divmod(m, 60)
    return f"{h} h {m} min"


class Sym:
    __slots__ = ("hist", "last_q", "price", "open24", "q24", "pre_ts", "pump_ts")

    def __init__(self):
        self.hist = collections.deque()   # (ts, precio, flujo en USDT de esa actualización)
        self.last_q = None                # volumen de 24 h anterior (para sacar el flujo nuevo)
        self.price = self.open24 = self.q24 = 0.0
        self.pre_ts = self.pump_ts = float("-inf")


def window_stats(hist, now, w):
    """Recorre la historia hacia atrás. Devuelve:
    (USDT negociados en la ventana, mínimo, instante del mínimo, máximo, precio de partida)."""
    cutoff = now - w
    flow = 0.0
    lo = hi = start = hist[-1][1]
    lo_t = hist[-1][0]
    for t, p, f in reversed(hist):
        if t < cutoff:
            start = p                     # último precio conocido antes de la ventana
            if p < lo:
                lo, lo_t = p, cutoff
            if p > hi:
                hi = p
            break
        flow += f
        start = p                         # (si no hay nada anterior, parte del dato más antiguo)
        if p < lo:
            lo, lo_t = p, t
        if p > hi:
            hi = p
    return flow, lo, lo_t, hi, start


# ───────────────────────────── Telegram ─────────────────────────────
class Notifier:
    """Cola de envío: el escáner nunca espera a Telegram, y la conexión se mantiene caliente."""

    def __init__(self, client):
        self.client = client
        self.queue = asyncio.Queue()
        self.send_url = f"{TELEGRAM_API}/bot{TELEGRAM_TOKEN}/sendMessage"
        self.ping_url = f"{TELEGRAM_API}/bot{TELEGRAM_TOKEN}/getMe"

    def send(self, text):
        self.queue.put_nowait((time.time(), text))

    async def worker(self):
        while True:
            queued_at, text = await self.queue.get()
            waited = time.time() - queued_at
            if waited > STALE_SEC:
                log.warning("Aviso descartado: llevaba %.0f s en cola", waited)
                continue
            for attempt in range(4):
                try:
                    r = await self.client.post(
                        self.send_url,
                        json={"chat_id": CHAT_ID, "text": text, "disable_web_page_preview": True},
                        timeout=10,
                    )
                    if r.status_code == 429:
                        try:
                            wait = float(r.json().get("parameters", {}).get("retry_after", 2))
                        except Exception:
                            wait = 2.0
                        log.warning("Telegram pide esperar %.0f s", wait)
                        await asyncio.sleep(wait + 0.2)
                        continue
                    r.raise_for_status()
                    break
                except Exception as e:
                    log.error("Error enviando a Telegram: %s", scrub(e))
                    await asyncio.sleep(1 + attempt)

    async def keepalive(self):
        """Evita que se cierre la conexión TLS con Telegram (ahorra cientos de ms en cada aviso)."""
        while True:
            await asyncio.sleep(25)
            try:
                await self.client.get(self.ping_url, timeout=10)
            except Exception as e:
                log.debug("keepalive Telegram: %s", scrub(e))


# ───────────────────────────── Escáner ─────────────────────────────
def new_stats():
    return {"n": 0, "done": 0, "ret": {h: [] for h in HORIZONS}, "up": [], "dn": [], "hit": 0, "lead": []}


class Scanner:
    def __init__(self, notifier):
        self.notifier = notifier
        self.syms = {}
        self.conn_ts = None                   # reloj de Binance del primer dato de la conexión actual
        self.first_ts = None
        self.now = 0.0                        # último instante visto (reloj de Binance)
        self.sent = collections.deque()       # instantes de avisos enviados (tope por minuto)
        self.pre_sent = collections.deque()   # instantes de vigilancias enviadas (tope por hora)
        self.open = collections.defaultdict(list)   # seguimientos abiertos por par
        self.stats = {"PUMP": new_stats(), "PRE": new_stats()}
        self.n_updates = 0
        self.last_lag = 0.0
        self.announced = False
        self.omitted = 0                      # avisos omitidos por los topes
        self.last_omit_log = float("-inf")

    # ── conexión ──
    def on_connect(self):
        """Tras (re)conectar, olvida la historia: hubo un hueco y no debe contarse como volumen."""
        self.conn_ts = None
        for st in self.syms.values():
            st.hist.clear()
            st.last_q = None

    def on_batch(self, items):
        wall = time.time()
        last_ts = None
        for d in items:
            s = d.get("s", "")
            if not s.endswith(QUOTE) or s[: -len(QUOTE)] in EXCLUDE:
                continue
            try:
                ts, c, o, q = d["E"] / 1000.0, float(d["c"]), float(d["o"]), float(d["q"])
            except (KeyError, ValueError, TypeError):
                continue                              # dato incompleto: se ignora
            try:
                self.on_tick(s, ts, c, o, q)
                last_ts = ts
            except Exception:
                log.exception("Error procesando %s", s)
        if last_ts is not None:
            self.last_lag = max(0.0, wall - last_ts)
        if not self.announced:
            self.announced = True
            n = sum(1 for d in items if str(d.get("s", "")).endswith(QUOTE))
            self.notifier.send(
                f"✅ Bot en marcha (tiempo real). Vigilo unos {n} pares {QUOTE}; "
                f"calentando {PRE_WINDOW:.0f} s antes del primer aviso.\n"
                f"🚀 PUMP: +{PUMP_MOVE * 100:.1f}% en {PUMP_WINDOW:.0f} s con {PUMP_VOL_X:g}x el volumen normal\n"
                f"👀 VIGILANCIA: {'activa' if PRE_ENABLED else 'desactivada'}"
            )

    # ── detección ──
    def on_tick(self, s, ts, c, o, q):
        if c <= 0:
            return
        if self.conn_ts is None:
            self.conn_ts = ts
            if self.first_ts is None:
                self.first_ts = ts
        if ts > self.now:
            self.now = ts
        self.n_updates += 1

        st = self.syms.get(s)
        if st is None:
            st = self.syms[s] = Sym()
        h = st.hist
        if h and ts < h[-1][0]:
            return                                    # dato atrasado: se ignora
        # El volumen de 24 h es una ventana móvil: lo que sube entre dos lecturas es volumen nuevo.
        # Lo que baja es volumen antiguo saliendo de la ventana: se ignora (nunca crea falsas alertas).
        flow = 0.0 if st.last_q is None else max(0.0, q - st.last_q)
        st.last_q = q
        st.price, st.open24, st.q24 = c, o, q
        h.append((ts, c, flow))
        while len(h) > 1 and ts - h[1][0] >= KEEP:
            h.popleft()
        for tr in self.open.get(s, ()):
            if c > tr["hi"]:
                tr["hi"] = c
            if c < tr["lo"]:
                tr["lo"] = c

        up = ts - self.conn_ts                        # segundos de datos desde que (re)conectó
        if up < PUMP_WINDOW or q < max(MIN_24H_USDT, 1.0):
            return
        base = q / 86400.0                            # USDT por segundo en un día normal

        # 🚀 PUMP
        flow_w, lo, lo_t, hi, start = window_stats(h, ts, PUMP_WINDOW)
        rise = c / lo - 1.0
        ratio = flow_w / (base * PUMP_WINDOW)
        if (rise >= PUMP_MOVE and flow_w >= PUMP_MIN_USDT and ratio >= PUMP_VOL_X
                and c >= hi * NEAR_HIGH and c >= start):
            if ts - st.pump_ts >= COOLDOWN:
                self.fire("PUMP", s, st, ts, rise, max(ts - lo_t, 1.0), flow_w, ratio, PUMP_WINDOW)
            return                                    # ya es pump: no tiene sentido evaluar vigilancia

        # 👀 VIGILANCIA (subida NETA en la ventana: el rebote desde un mínimo en un mercado ruidoso no vale)
        if (not PRE_ENABLED or up < PRE_WINDOW
                or ts - st.pre_ts < PRE_COOLDOWN or ts - st.pump_ts < COOLDOWN):
            return
        flow_w, lo, lo_t, hi, start = window_stats(h, ts, PRE_WINDOW)
        net = c / start - 1.0
        if net < PRE_MIN_MOVE or flow_w < PRE_MIN_USDT or c < hi * NEAR_HIGH:
            return
        ratio = flow_w / (base * PRE_WINDOW)
        if ratio < PRE_VOL_X:
            return
        if window_stats(h, ts, RECENT)[0] < PRE_ACCEL * flow_w:
            return                                    # el volumen es viejo, ya no se acelera
        self.fire("PRE", s, st, ts, net, PRE_WINDOW, flow_w, ratio, PRE_WINDOW)

    # ── avisos ──
    def fire(self, kind, s, st, ts, rise, age, flow, ratio, window):
        while self.sent and ts - self.sent[0] > 60:
            self.sent.popleft()
        if len(self.sent) >= MAX_ALERTS_PER_MIN:
            self.omitted += 1
            if ts - self.last_omit_log > 60:
                self.last_omit_log = ts
                log.info("Tope de avisos por minuto (%d): omito %s %s (y los que sigan)", MAX_ALERTS_PER_MIN, kind, s)
            return False
        if kind == "PRE":
            while self.pre_sent and ts - self.pre_sent[0] > 3600:
                self.pre_sent.popleft()
            if len(self.pre_sent) >= PRE_MAX_PER_HOUR:
                self.omitted += 1
                return False
            self.pre_sent.append(ts)
        self.sent.append(ts)

        lead = None
        if kind == "PUMP":
            if ts - st.pre_ts <= 1200:
                lead = ts - st.pre_ts
            st.pump_ts = ts
        else:
            st.pre_ts = ts

        base = s[: -len(QUOTE)]
        chg = (st.price / st.open24 - 1.0) * 100 if st.open24 > 0 else 0.0
        ctx = f"24 h: {chg:+.1f}% · {fmt_usd(st.q24)} {QUOTE} negociados"
        link = f"https://www.binance.com/en/trade/{base}_{QUOTE}"
        if kind == "PUMP":
            lines = [
                f"🚀 PUMP EN CURSO · {base}/{QUOTE}",
                f"Precio {fmt_price(st.price)} · +{rise * 100:.1f}% en {age:.0f} s",
                f"Volumen {ratio:.0f}x lo normal · {flow:,.0f} {QUOTE} en {window:.0f} s",
                ctx,
            ]
            if lead is not None:
                lines.append(f"👀 Ya te avisé en VIGILANCIA hace {fmt_dur(lead)}")
            lines += [link, "", "Solo es un aviso, no una recomendación. Puede llegar tarde o ser falso: revisa el gráfico."]
        else:
            lines = [
                f"👀 VIGILANCIA · {base}/{QUOTE}",
                f"Volumen {ratio:.0f}x lo normal en {window:.0f} s ({flow:,.0f} {QUOTE}) y el precio sube +{rise * 100:.1f}%",
                f"Precio {fmt_price(st.price)}",
                ctx,
                "Señal débil: muchas veces no pasa nada. Si se acelera, te llegará el aviso 🚀.",
                link,
            ]
        self.notifier.send("\n".join(lines))
        self.track(kind, s, st.price, ts)
        log.info("ALERTA %s %s t=%.1f precio=%s subida=%.2f%% edad=%.0fs volumen=%.1fx flujo=%.0f lag=%.2fs",
                 kind, s, ts, fmt_price(st.price), rise * 100, age, ratio, flow, self.last_lag)
        return True

    # ── seguimiento de resultados ──
    def track(self, kind, s, price, ts):
        self.stats[kind]["n"] += 1
        self.open[s].append({"kind": kind, "t0": ts, "p0": price, "hi": price, "lo": price, "done": set()})

    def check_trackers(self):
        now = self.now
        for s in list(self.open):
            st = self.syms.get(s)
            for tr in list(self.open[s]):
                el = now - tr["t0"]
                if st is not None:
                    for hz in HORIZONS:
                        if hz not in tr["done"] and el >= hz:
                            ret = st.price / tr["p0"] - 1.0
                            tr["done"].add(hz)
                            self.stats[tr["kind"]]["ret"][hz].append(ret)
                            log.info("RESULTADO %s %s a %d s: %+.2f%%", tr["kind"], s, hz, ret * 100)
                if len(tr["done"]) == len(HORIZONS):
                    sd = self.stats[tr["kind"]]
                    sd["done"] += 1
                    sd["up"].append(tr["hi"] / tr["p0"] - 1.0)
                    sd["dn"].append(tr["lo"] / tr["p0"] - 1.0)
                    if tr["kind"] == "PRE" and st is not None and tr["t0"] < st.pump_ts <= tr["t0"] + HORIZONS[-1]:
                        sd["hit"] += 1
                        sd["lead"].append(st.pump_ts - tr["t0"])
                    self.open[s].remove(tr)
            if not self.open[s]:
                del self.open[s]

    def summary(self):
        up = (self.now - self.first_ts) if self.first_ts else 0
        lines = [f"📊 Resumen desde el arranque ({fmt_dur(up)} de datos)"]
        for kind, label in (("PUMP", "🚀 PUMP"), ("PRE", "👀 VIGILANCIA")):
            sd = self.stats[kind]
            if sd["n"] == 0:
                lines.append(f"{label}: 0 avisos")
                continue
            lines.append(f"{label}: {sd['n']} avisos ({sd['done']} con 15 min ya medidos)")
            for hz in HORIZONS:
                r = self.stats[kind]["ret"][hz]
                if r:
                    pos = 100 * sum(1 for x in r if x > 0) / len(r)
                    lines.append(f"  a {hz // 60} min: {pos:.0f}% en positivo · media {100 * sum(r) / len(r):+.2f}%")
            if sd["up"]:
                lines.append(
                    f"  en 15 min: punto más alto medio {100 * sum(sd['up']) / len(sd['up']):+.2f}% "
                    f"· más bajo medio {100 * sum(sd['dn']) / len(sd['dn']):+.2f}%")
            if kind == "PRE" and sd["done"]:
                extra = f" (adelanto medio {fmt_dur(sum(sd['lead']) / len(sd['lead']))})" if sd["lead"] else ""
                lines.append(f"  acabaron en 🚀 PUMP: {sd['hit']} de {sd['done']}{extra}")
        lines.append("Cifras brutas, sin comisiones ni deslizamiento. Con pocos avisos no son concluyentes.")
        return "\n".join(lines)

    async def track_loop(self):
        while True:
            await asyncio.sleep(TRACK_POLL)
            try:
                self.check_trackers()
            except Exception:
                log.exception("Error en el seguimiento de resultados")

    async def summary_loop(self):
        if SUMMARY_HOURS <= 0:
            return
        while True:
            await asyncio.sleep(SUMMARY_HOURS * 3600)
            self.notifier.send(self.summary())

    async def heartbeat_loop(self):
        last = 0
        while True:
            await asyncio.sleep(60)
            n = self.n_updates
            log.info("♥ %d pares · %d actualizaciones/min · retraso del feed %.1f s · avisos: %d PUMP, %d VIGILANCIA · omitidos por tope: %d",
                     len(self.syms), n - last, self.last_lag, self.stats["PUMP"]["n"], self.stats["PRE"]["n"], self.omitted)
            last = n


# ───────────────────────────── Conexión a Binance ─────────────────────────────
async def stream(scanner):
    url = f"{BINANCE_WS}/ws/!miniTicker@arr"
    backoff = 5
    while True:
        try:
            async with websockets.connect(
                url, ping_interval=20, ping_timeout=20, max_size=2**23, compression=None
            ) as ws:
                log.info("Conectado a %s", url)
                scanner.on_connect()
                backoff = 5
                while True:
                    raw = await asyncio.wait_for(ws.recv(), timeout=STALL_TIMEOUT)
                    msg = json.loads(raw)
                    items = msg.get("data", msg) if isinstance(msg, dict) else msg
                    if isinstance(items, list):
                        scanner.on_batch(items)
        except ConnectionClosedOK:
            log.info("Binance cerró la conexión (ocurre cada 24 h). Reconecto.")
            await asyncio.sleep(1)
        except Exception as e:
            if "451" in str(e) or "403" in str(e):
                log.error("Binance rechaza esta región (451/403). Cambia la región del servicio en Railway.")
            log.warning("Conexión caída (%s). Reintento en %ds", e, backoff)
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 60)


async def main():
    limits = httpx.Limits(max_keepalive_connections=2, keepalive_expiry=120)
    async with httpx.AsyncClient(limits=limits) as client:
        notifier = Notifier(client)
        scanner = Scanner(notifier)
        await asyncio.gather(
            notifier.worker(),
            notifier.keepalive(),
            stream(scanner),
            scanner.track_loop(),
            scanner.summary_loop(),
            scanner.heartbeat_loop(),
        )


if __name__ == "__main__":
    asyncio.run(main())

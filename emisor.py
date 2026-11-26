"""Emisor del nodo: envía a la central por MQTT lo que CamDetector guarda en su base.

- Lee cada 0,05 s las filas con ``enviado IS NULL`` de las tablas de CamDetector.
- Por cada fila nueva o cambiada publica primero los **eventos** que se derivan
  del cambio (inicio de alarma, veredicto, persona entró/salió...; prioridad
  alta) y después la **fila completa** (prioridad normal).
- Marca ``enviado`` solo cuando el broker confirma la fila (QoS 1, PUBACK) y la
  fila no cambió mientras viajaba (se compara su huella).
- Sin conexión no publica: las filas siguen pendientes en la base, que es la
  cola durable. Al reconectar se envían; la central descarta duplicados.
- Publica su estado cada 10 s; el broker publica «caido» (testamento) si la
  conexión se pierde sin aviso.
- Publica la conciliación (conteo y huella por tabla) cada 5 min y al vaciar la cola.

Es un proceso aparte de CamDetector: si el emisor falla, la detección sigue.
La configuración está en ``emisor.toml`` (ver ``emisor.example.toml``).
"""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import logging.handlers
import queue
import signal
import sqlite3
import ssl
import sys
import threading
import time
import tomllib
import uuid
from datetime import datetime, timezone
from pathlib import Path

log = logging.getLogger("emisor")
BASE_DIR = Path(__file__).resolve().parent
CONFIG_FILE = BASE_DIR / "emisor.toml"
CONTRACT = 1
EVENT_NS = uuid.UUID("6f2b9a54-6a52-4c1e-9d8e-2b3f7e0c1a10")
# Orden de lectura: lo urgente primero.
TABLES = ("alarma", "persona_track", "evento_sistema", "config_camara", "sesion_analisis",
          "rostro_intento")
# Lo único que el emisor agrega a la base de CamDetector (no destructivo): dos
# tablas propias y un índice de pendientes por tabla.
SYNC_SCHEMA = """
CREATE TABLE IF NOT EXISTS sync_enviado (       -- última versión confirmada por la central
    tabla TEXT NOT NULL, id TEXT NOT NULL, hash TEXT NOT NULL, fila TEXT NOT NULL,
    PRIMARY KEY (tabla, id));
CREATE TABLE IF NOT EXISTS sync_identidad (     -- instancia de esta base (ver open_db)
    clave TEXT PRIMARY KEY, valor TEXT NOT NULL);
"""
# Una base que ya enviaba antes de existir la instancia conserva sus IDs de evento.
LEGACY_INSTANCE = "legado"
# Valores por defecto; emisor.toml y la línea de comandos los cambian.
DEFAULTS = {
    "nodo": {"id": "", "base": "../CamDetector/data/camdetector.db"},
    "central": {"broker": "datosseguridad.stpingenieria.com.pe", "puerto": 8883},
    "certificados": {"ca": "certs/ca.crt", "nodo": "certs/nodo.crt", "clave": "certs/nodo.key"},
    "envio": {"intervalo_s": 0.05, "latido_s": 10.0, "keepalive_s": 10, "lote": 200},
    "registro": {"archivo": "logs/emisor.log", "espera_hora_s": 120},
}


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def row_hash(row: dict) -> str:
    data = {k: v for k, v in row.items() if k != "enviado"}
    canonical = json.dumps(data, sort_keys=True, ensure_ascii=False, default=str)
    return hashlib.sha256(canonical.encode()).hexdigest()[:32]


def derive_events(table: str, row: dict, before: dict | None) -> list[tuple[str, str, dict]]:
    """Eventos (tipo, momento, datos) que produce el cambio de ``before`` a ``row``."""
    events: list[tuple[str, str, dict]] = []
    if table == "alarma":
        base = {"alarma_id": row["id"], "camara": row["camara"], "tipo": row["tipo"]}
        if before is None:
            events.append(("alarma_inicio", row["inicio"], base))
        if row["veredicto"] and (before is None or before.get("veredicto") != row["veredicto"]):
            events.append(("veredicto", row["actualizado"], {
                **base, "veredicto": row["veredicto"],
                "anterior": before.get("veredicto") if before else None,
                "max_personas": row["max_personas"], "confianza": row["confianza"],
                "primera_persona_s": row["primera_persona_s"], "inicio": row["inicio"]}))
        if row["fin"] and (before is None or not before.get("fin")):
            events.append(("alarma_fin", row["fin"], {**base, "duracion_s": row["duracion_s"],
                                                      "nota": row["nota"]}))
    elif table == "persona_track":
        base = {"persona_id": row["id"], "codigo": row["codigo"], "camara": row["camara"],
                "alarma_id": row["alarma_id"], "etiqueta": row.get("etiqueta")}
        if before is None:
            events.append(("persona_entro", row["entrada"], {**base,
                           "motivo": row["motivo_deteccion"], "confianza": row["max_confianza"]}))
        face = row.get("estado_rostro")
        if face in ("identificada", "desconocida") and (before is None or before.get("estado_rostro") != face):
            events.append(("rostro", row["actualizado"], {
                **base, "estado": face, "identidad": row.get("identidad"),
                "similitud": row.get("similitud_rostro"), "intentos": row.get("intentos_rostro")}))
        if row["salida"] and (before is None or not before.get("salida")):
            events.append(("persona_salio", row["salida"], {**base,
                           "segundos_visible": row["segundos_visible"], "nota": row["nota"]}))
    elif table == "evento_sistema" and before is None:
        events.append(("sistema", row["momento"], {"camara": row["camara"], "tipo": row["tipo"],
                                                   "mensaje": row["mensaje"]}))
    elif table == "config_camara" and before is None:
        events.append(("config_cambio", row["vigente_desde"], {
            "camara": row["camara"], "config_id": row["id"], "modelo": row["modelo"],
            "human_activo": row["human_activo"], "motion_activo": row["motion_activo"],
            "motion_sensibilidad": row["motion_sensibilidad"]}))
    return events


class Emitter:
    def __init__(self, args) -> None:
        import paho.mqtt.client as mqtt
        from paho.mqtt.enums import CallbackAPIVersion

        self.args = args
        self.node = args.nodo
        self.started = time.monotonic()
        self.connected = threading.Event()
        self.stopping = threading.Event()
        self.announce = threading.Event()
        self.acks: queue.Queue = queue.Queue()
        self.in_flight: dict[int, tuple[str, str, str, dict]] = {}   # mid -> fila publicada
        self.flying: dict[tuple[str, str], str] = {}                  # (tabla, id) -> hash
        self.lock = threading.Lock()
        self.seq = 0
        self.sent = {"eventos": 0, "filas": 0}
        self.db: sqlite3.Connection | None = None
        self.tables: tuple[str, ...] = ()          # las de TABLES que existen en esta base
        self.instance = ""                          # ID de esta base: distingue reinstalaciones
        self.waiting_db_logged = False

        self.client = mqtt.Client(CallbackAPIVersion.VERSION2, client_id=self.node,
                                  protocol=mqtt.MQTTv5)
        self.client.tls_set(ca_certs=str(args.ca), certfile=str(args.cert), keyfile=str(args.key),
                            cert_reqs=ssl.CERT_REQUIRED, tls_version=ssl.PROTOCOL_TLS_CLIENT)
        self.client.will_set(self.topic("estado"), self.state_payload("caido"), qos=1, retain=True)
        self.client.reconnect_delay_set(min_delay=1, max_delay=15)
        self.client.max_inflight_messages_set(50)
        self.client.on_connect = self.on_connect
        self.client.on_disconnect = self.on_disconnect
        self.client.on_publish = self.on_publish

    # --- MQTT -----------------------------------------------------------------

    def topic(self, *parts: str) -> str:
        return "/".join(("noc", f"v{CONTRACT}", self.node, *parts))

    def state_payload(self, state: str, **extra) -> bytes:
        return json.dumps({"v": CONTRACT, "nodo": self.node, "instancia": self.instance or None,
                           "estado": state, "enviado_en": utc_now(), **extra}).encode()

    def on_connect(self, client, userdata, flags, reason_code, properties) -> None:
        if reason_code.is_failure:
            log.warning("conexión rechazada por el broker: %s", reason_code)
            return
        log.info("conectado a %s:%s", self.args.broker, self.args.puerto)
        self.connected.set()
        self.announce.set()             # el estado se publica desde el hilo principal (SQLite)

    def on_disconnect(self, client, userdata, flags, reason_code, properties) -> None:
        if self.connected.is_set():
            log.warning("desconectado (%s); las filas quedan pendientes en la base", reason_code)
        self.connected.clear()
        with self.lock:                  # lo que estaba en vuelo se vuelve a leer y enviar
            self.in_flight.clear()
            self.flying.clear()

    def on_publish(self, client, userdata, mid, reason_code, properties) -> None:
        with self.lock:
            item = self.in_flight.pop(mid, None)
        if item is None:
            return
        if reason_code.is_failure:
            log.error("el broker rechazó %s/%s: %s", item[0], item[1], reason_code)
            with self.lock:
                self.flying.pop((item[0], item[1]), None)
            return
        self.acks.put(item)

    def publish(self, topic: str, payload: dict, qos: int = 1, retain: bool = False):
        return self.client.publish(topic, json.dumps(payload, ensure_ascii=False, default=str),
                                   qos=qos, retain=retain)

    def publish_state(self, state: str) -> None:
        extra = {"uptime_s": round(time.monotonic() - self.started),
                 "pendientes": self.pending_counts(), "enviados": dict(self.sent)}
        self.client.publish(self.topic("estado"), self.state_payload(state, **extra),
                            qos=1, retain=True)

    # --- base local ---------------------------------------------------------------

    def open_db(self) -> bool:
        if self.db is not None:
            return True
        path = Path(self.args.db)
        if not path.exists():
            if not self.waiting_db_logged:
                log.warning("esperando la base de CamDetector en %s", path)
                self.waiting_db_logged = True
            return False
        db = sqlite3.connect(str(path), timeout=5, isolation_level=None)
        db.row_factory = sqlite3.Row
        try:
            if db.execute("SELECT count(*) FROM sqlite_master WHERE name='sesion_analisis'"
                          ).fetchone()[0] == 0:
                db.close()
                return False                        # CamDetector aún no creó el esquema
            existing = {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            db.executescript(SYNC_SCHEMA)
            for table in TABLES:
                if table in existing:
                    db.execute(f"CREATE INDEX IF NOT EXISTS ix_{table}_pendiente "
                               f"ON {table}(enviado) WHERE enviado IS NULL")
        except sqlite3.OperationalError:
            db.close()
            return False
        # Si la base se recrea (reinstalación), sus IDs enteros vuelven a 1: la central
        # distingue cada "vida" de la base por este ID, generado una sola vez.
        found = db.execute("SELECT valor FROM sync_identidad WHERE clave='instancia'").fetchone()
        if found is None:
            already_sent = db.execute("SELECT count(*) FROM sync_enviado").fetchone()[0] > 0
            db.execute("INSERT INTO sync_identidad (clave, valor) VALUES ('instancia', ?)",
                       (LEGACY_INSTANCE if already_sent else str(uuid.uuid4()),))
            found = db.execute("SELECT valor FROM sync_identidad WHERE clave='instancia'").fetchone()
        self.instance = found[0]
        self.db = db
        self.tables = tuple(t for t in TABLES if t in existing)
        version = db.execute("PRAGMA user_version").fetchone()[0]
        log.info("base de CamDetector: %s (esquema v%s; instancia %s; tablas: %s)", path, version,
                 self.instance, ", ".join(self.tables))
        return True

    def pending_counts(self) -> dict[str, int]:
        if self.db is None:
            return {}
        try:
            return {t: self.db.execute(f"SELECT count(*) FROM {t} WHERE enviado IS NULL"
                                       ).fetchone()[0] for t in self.tables}
        except sqlite3.Error:
            return {}

    def previous(self, table: str, row_id: str) -> dict | None:
        found = self.db.execute("SELECT fila FROM sync_enviado WHERE tabla=? AND id=?",
                                (table, row_id)).fetchone()
        return json.loads(found[0]) if found else None

    def confirm(self, table: str, row_id: str, sent_hash: str, row: dict) -> None:
        """Marca ``enviado`` si la fila no cambió desde que se publicó."""
        db = self.db
        db.execute("BEGIN IMMEDIATE")
        try:
            current = db.execute(f"SELECT * FROM {table} WHERE id=?", (row_id,)).fetchone()
            if current is not None and row_hash(dict(current)) == sent_hash:
                db.execute(f"UPDATE {table} SET enviado=? WHERE id=?", (utc_now(), row_id))
            db.execute("INSERT OR REPLACE INTO sync_enviado (tabla, id, hash, fila) VALUES (?,?,?,?)",
                       (table, row_id, sent_hash, json.dumps(row, default=str)))
            db.execute("COMMIT")
        except Exception:
            db.execute("ROLLBACK")
            raise
        with self.lock:
            if self.flying.get((table, row_id)) == sent_hash:
                del self.flying[(table, row_id)]

    # --- ciclo ------------------------------------------------------------------

    def send_pending(self) -> int:
        """Publica lo pendiente; devuelve cuántas filas publicó."""
        published = 0
        for table in self.tables:
            rows = self.db.execute(
                f"SELECT * FROM {table} WHERE enviado IS NULL LIMIT ?", (self.args.lote,)).fetchall()
            for raw in rows:
                if not self.connected.is_set():
                    return published
                row = dict(raw)
                row_id, digest = str(row["id"]), row_hash(row)
                with self.lock:
                    if self.flying.get((table, row_id)) == digest:
                        continue
                    self.flying[(table, row_id)] = digest
                sent_at = utc_now()
                for kind, moment, data in derive_events(table, row, self.previous(table, row_id)):
                    origin = (self.node if self.instance == LEGACY_INSTANCE
                              else f"{self.node}:{self.instance}")
                    event_id = str(uuid.uuid5(EVENT_NS, f"{origin}:{table}:{row_id}:{kind}:"
                                                        f"{data.get('veredicto', '')}{data.get('estado', '')}"))
                    self.publish(self.topic("evento", kind), {
                        "v": CONTRACT, "nodo": self.node, "instancia": self.instance,
                        "id": event_id, "tipo": kind,
                        "ocurrido_en": moment, "enviado_en": sent_at, "datos": data})
                    self.sent["eventos"] += 1
                self.seq += 1
                info = self.publish(self.topic("fila", table), {
                    "v": CONTRACT, "nodo": self.node, "instancia": self.instance,
                    "tabla": table, "id": row_id,
                    "hash": digest, "seq": self.seq, "enviado_en": sent_at, "fila": row})
                with self.lock:
                    self.in_flight[info.mid] = (table, row_id, digest, row)
                self.sent["filas"] += 1
                published += 1
        return published

    def reconciliation(self) -> None:
        """Conteo y huella de cada tabla: la central los compara con lo recibido."""
        tables = {}
        for table in self.tables:
            pairs = sorted(f"{r['id']}:{row_hash(dict(r))}"
                           for r in self.db.execute(f"SELECT * FROM {table}"))
            tables[table] = {"filas": len(pairs),
                             "huella": hashlib.sha256("\n".join(pairs).encode()).hexdigest()[:32]}
        self.publish(self.topic("conciliacion"), {"v": CONTRACT, "nodo": self.node,
                                                   "instancia": self.instance,
                                                   "enviado_en": utc_now(), "tablas": tables},
                     retain=True)

    def run(self) -> None:
        self.client.connect_async(self.args.broker, self.args.puerto, keepalive=self.args.keepalive,
                                  clean_start=False, properties=self.connect_properties())
        self.client.loop_start()
        last_state = last_recon = 0.0
        sent_since_recon = False
        try:
            while not self.stopping.is_set():
                if not self.open_db():
                    self.stopping.wait(0.5)
                    continue
                while not self.acks.empty():
                    self.confirm(*self.acks.get())
                if self.connected.is_set():
                    sent_now = self.send_pending()
                    sent_since_recon |= sent_now > 0
                    now = time.monotonic()
                    if self.announce.is_set() or now - last_state >= self.args.latido:
                        self.announce.clear()
                        self.publish_state("en_linea")
                        last_state = now
                    # La conciliación recorre toda la base: cada 5 min, o una vez al vaciar la
                    # cola. Nunca en cada vuelta, para no retrasar una alarma nueva.
                    with self.lock:
                        idle = not self.in_flight
                    drained = sent_since_recon and sent_now == 0 and idle
                    if now - last_recon >= 300 or (drained and now - last_recon >= 10):
                        self.reconciliation()
                        last_recon, sent_since_recon = now, False
                self.stopping.wait(self.args.intervalo)
        finally:
            if self.connected.is_set():
                info = self.client.publish(self.topic("estado"), self.state_payload("detenido"),
                                           qos=1, retain=True)
                info.wait_for_publish(timeout=3)
                self.client.disconnect()
            self.client.loop_stop()

    @staticmethod
    def connect_properties():
        from paho.mqtt.packettypes import PacketTypes
        from paho.mqtt.properties import Properties

        props = Properties(PacketTypes.CONNECT)
        props.SessionExpiryInterval = 7 * 24 * 3600
        return props


# --- configuración y arranque -------------------------------------------------------

def load_config(path: Path) -> dict:
    """``DEFAULTS`` combinados con ``emisor.toml`` (si existe)."""
    config = {section: dict(values) for section, values in DEFAULTS.items()}
    if path.exists():
        for section, values in tomllib.loads(path.read_text(encoding="utf-8")).items():
            if section not in config:
                raise ValueError(f"{path.name}: sección desconocida [{section}]")
            unknown = set(values) - set(config[section])
            if unknown:
                raise ValueError(f"{path.name}: claves desconocidas en [{section}]: "
                                 f"{', '.join(sorted(unknown))}")
            config[section].update(values)
    return config


def resolve(path: str | Path) -> Path:
    """Rutas relativas a la carpeta del emisor, no a la carpeta desde la que se ejecuta."""
    path = Path(path).expanduser()
    return path if path.is_absolute() else (BASE_DIR / path).resolve()


def build_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--config", type=Path, default=CONFIG_FILE)
    parser.add_argument("--nodo", help="ID del nodo: igual al nombre (CN) de su certificado")
    parser.add_argument("--broker")
    parser.add_argument("--puerto", type=int)
    parser.add_argument("--db", help="base de CamDetector")
    parser.add_argument("--ca")
    parser.add_argument("--cert")
    parser.add_argument("--key")
    parser.add_argument("--log-file", help="'-' para no escribir archivo")
    parser.add_argument("--comprobar", action="store_true",
                        help="Revisa configuración, certificados y base, y sale")
    args = parser.parse_args(argv)
    config = load_config(resolve(args.config))
    pick = lambda value, default: default if value is None else value
    args.nodo = pick(args.nodo, config["nodo"]["id"])
    args.db = resolve(pick(args.db, config["nodo"]["base"]))
    args.broker = pick(args.broker, config["central"]["broker"])
    args.puerto = int(pick(args.puerto, config["central"]["puerto"]))
    args.ca = resolve(pick(args.ca, config["certificados"]["ca"]))
    args.cert = resolve(pick(args.cert, config["certificados"]["nodo"]))
    args.key = resolve(pick(args.key, config["certificados"]["clave"]))
    args.intervalo = float(config["envio"]["intervalo_s"])
    args.latido = float(config["envio"]["latido_s"])
    args.keepalive = int(config["envio"]["keepalive_s"])
    args.lote = int(config["envio"]["lote"])
    log_file = pick(args.log_file, config["registro"]["archivo"])
    args.log_file = None if log_file in ("", "-") else resolve(log_file)
    args.espera_hora = float(config["registro"]["espera_hora_s"])
    return args


def certificate_name(cert: Path) -> str | None:
    """CN del certificado del nodo (el broker usa ese nombre para los permisos)."""
    try:
        info = ssl._ssl._test_decode_cert(str(cert))      # sin dependencias extra
    except Exception:
        return None
    for rdn in info.get("subject", ()):
        for key, value in rdn:
            if key == "commonName":
                return value
    return None


def check(args) -> list[str]:
    """Problemas que impiden enviar; lista vacía si todo está bien."""
    problems = []
    if not args.nodo or args.nodo == "CAMBIAR":
        problems.append("falta el ID del nodo ([nodo] id en emisor.toml)")
    for label, path in (("CA", args.ca), ("certificado", args.cert), ("clave", args.key)):
        if not path.is_file():
            problems.append(f"no existe el archivo de {label}: {path}")
    if args.cert.is_file() and args.nodo:
        name = certificate_name(args.cert)
        if name is not None and name != args.nodo:      # None: no se pudo leer; lo dirá TLS
            problems.append(f"el certificado es de '{name}' pero el nodo se llama '{args.nodo}': "
                            "el broker rechazaría lo enviado")
    if not args.db.exists():
        problems.append(f"todavía no existe la base de CamDetector ({args.db}); "
                        "el emisor la espera, pero revisa la ruta")
    return problems


def wait_for_clock(limit_s: float) -> None:
    """En Linux con systemd-timesyncd, espera a que la hora esté sincronizada.

    La Pi no tiene pila de reloj: al encender sin hora correcta, TLS rechaza el
    certificado («aún no válido») y las horas enviadas saldrían mal.
    """
    timesync = Path("/run/systemd/timesync")
    if not timesync.is_dir() or limit_s <= 0:
        return
    deadline = time.monotonic() + limit_s
    if not (timesync / "synchronized").exists():
        log.info("esperando a que la hora se sincronice (máx. %.0f s)", limit_s)
    while not (timesync / "synchronized").exists():
        if time.monotonic() >= deadline:
            log.warning("la hora no se sincronizó en %.0f s; se continúa con la del equipo", limit_s)
            return
        time.sleep(2)


def setup_logging(log_file: Path | None) -> None:
    handlers: list[logging.Handler] = [logging.StreamHandler()]
    if log_file is not None:
        log_file.parent.mkdir(parents=True, exist_ok=True)
        handlers.append(logging.handlers.RotatingFileHandler(
            log_file, maxBytes=5 * 1024 * 1024, backupCount=4, encoding="utf-8"))
    logging.basicConfig(level=logging.INFO, handlers=handlers,
                        format="%(asctime)s emisor %(levelname)s %(message)s",
                        datefmt="%Y-%m-%d %H:%M:%S")


def main(argv: list[str] | None = None) -> int:
    try:
        args = build_args(argv)
    except (ValueError, tomllib.TOMLDecodeError) as error:
        print(f"Error en la configuración: {error}", file=sys.stderr)
        return 2
    if args.comprobar:
        problems = check(args)
        blocking = [p for p in problems if "todavía no existe la base" not in p]
        for problem in problems:
            print(f"{'PROBLEMA' if problem in blocking else 'AVISO'}: {problem}")
        if not blocking:
            print(f"OK: nodo '{args.nodo}' -> {args.broker}:{args.puerto}")
        return 1 if blocking else 0

    setup_logging(args.log_file)
    problems = [p for p in check(args) if "todavía no existe la base" not in p]
    if problems:
        for problem in problems:
            log.error(problem)
        return 1
    wait_for_clock(args.espera_hora)
    log.info("nodo %s -> %s:%s", args.nodo, args.broker, args.puerto)
    emitter = Emitter(args)
    signal.signal(signal.SIGTERM, lambda *_: emitter.stopping.set())
    signal.signal(signal.SIGINT, lambda *_: emitter.stopping.set())
    emitter.run()
    log.info("detenido")
    return 0


if __name__ == "__main__":
    sys.exit(main())

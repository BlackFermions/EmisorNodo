"""Pruebas del emisor sin red: eventos, configuración y un ciclo de envío con broker simulado."""

import json
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import emisor  # noqa: E402

# Esquema mínimo con las columnas que lee el emisor (el real es el de CamDetector).
SCHEMA = """
CREATE TABLE alarma (id TEXT PRIMARY KEY, camara TEXT, tipo TEXT, inicio TEXT, fin TEXT,
    duracion_s REAL, veredicto TEXT, max_personas INTEGER, confianza REAL,
    primera_persona_s REAL, nota TEXT, actualizado TEXT, enviado TEXT);
CREATE TABLE persona_track (id TEXT PRIMARY KEY, codigo TEXT, camara TEXT, alarma_id TEXT,
    etiqueta TEXT, entrada TEXT, salida TEXT, motivo_deteccion TEXT, max_confianza REAL,
    segundos_visible REAL, estado_rostro TEXT, identidad TEXT, similitud_rostro REAL,
    intentos_rostro INTEGER, nota TEXT, actualizado TEXT, enviado TEXT);
CREATE TABLE evento_sistema (id TEXT PRIMARY KEY, momento TEXT, camara TEXT, tipo TEXT,
    mensaje TEXT, enviado TEXT);
CREATE TABLE sesion_analisis (id TEXT PRIMARY KEY, camara TEXT, enviado TEXT);
"""


def alarm(**changes):
    row = {"id": "a1", "camara": "192.168.100.109", "tipo": "humano", "inicio": "t0",
           "fin": None, "duracion_s": None, "veredicto": None, "max_personas": 0,
           "confianza": None, "primera_persona_s": None, "nota": None, "actualizado": "t0",
           "enviado": None}
    row.update(changes)
    return row


def person(**changes):
    row = {"id": "p1", "codigo": "P-1", "camara": "192.168.100.109", "alarma_id": "a1",
           "etiqueta": None, "entrada": "t1", "salida": None, "motivo_deteccion": "yolo",
           "max_confianza": 0.8, "segundos_visible": None, "estado_rostro": None,
           "identidad": None, "similitud_rostro": None, "intentos_rostro": 0, "nota": None,
           "actualizado": "t1", "enviado": None}
    row.update(changes)
    return row


class DeriveEventsTests(unittest.TestCase):
    def kinds(self, table, row, before=None):
        return [kind for kind, _, _ in emisor.derive_events(table, row, before)]

    def test_alarm_lifecycle(self):
        self.assertEqual(self.kinds("alarma", alarm()), ["alarma_inicio"])
        confirmed = alarm(veredicto="persona", max_personas=1, actualizado="t2")
        self.assertEqual(self.kinds("alarma", confirmed, alarm()), ["veredicto"])
        self.assertEqual(self.kinds("alarma", confirmed, confirmed), [])
        ended = alarm(veredicto="persona", fin="t3", duracion_s=5.0)
        self.assertEqual(self.kinds("alarma", ended, confirmed), ["alarma_fin"])

    def test_person_and_face(self):
        self.assertEqual(self.kinds("persona_track", person()), ["persona_entro"])
        known = person(estado_rostro="identificada", identidad="Ana")
        events = emisor.derive_events("persona_track", known, person())
        self.assertEqual([e[0] for e in events], ["rostro"])
        self.assertEqual(events[0][2]["identidad"], "Ana")
        self.assertEqual(self.kinds("persona_track", person(estado_rostro="pendiente"), person()), [])
        left = person(salida="t4", segundos_visible=3.0)
        self.assertEqual(self.kinds("persona_track", left, person()), ["persona_salio"])

    def test_system_event_only_once(self):
        row = {"id": "e1", "momento": "t", "camara": "c", "tipo": "conexion", "mensaje": "ok"}
        self.assertEqual(self.kinds("evento_sistema", row), ["sistema"])
        self.assertEqual(self.kinds("evento_sistema", row, row), [])

    def test_hash_ignores_sent_column(self):
        self.assertEqual(emisor.row_hash(alarm()), emisor.row_hash(alarm(enviado="ayer")))
        self.assertNotEqual(emisor.row_hash(alarm()), emisor.row_hash(alarm(nota="x")))


class ConfigTests(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tmp, ignore_errors=True)

    def write(self, text):
        path = self.tmp / "emisor.toml"
        path.write_text(text, encoding="utf-8")
        return path

    def test_example_is_valid(self):
        example = Path(emisor.__file__).with_name("emisor.example.toml")
        config = emisor.load_config(example)
        self.assertEqual(config["nodo"]["id"], "CAMBIAR")
        self.assertEqual(config["central"]["puerto"], 8883)

    def test_unknown_key_is_an_error(self):
        with self.assertRaises(ValueError):
            emisor.load_config(self.write('[nodo]\nidd = "x"\n'))
        with self.assertRaises(ValueError):
            emisor.load_config(self.write('[noc]\nbroker = "x"\n'))

    def test_paths_relative_to_project_and_cli_wins(self):
        path = self.write('[nodo]\nid = "piloto-02"\n')
        args = emisor.build_args(["--config", str(path), "--puerto", "1883"])
        self.assertEqual(args.nodo, "piloto-02")
        self.assertEqual(args.puerto, 1883)
        self.assertEqual(args.db, (emisor.BASE_DIR / "../CamDetector/data/camdetector.db").resolve())
        self.assertEqual(args.ca, emisor.BASE_DIR / "certs" / "ca.crt")

    def test_check_reports_missing_id_and_certificates(self):
        args = emisor.build_args(["--config", str(self.write("")), "--db", str(self.tmp / "x.db")])
        problems = " | ".join(emisor.check(args))
        self.assertIn("falta el ID", problems)
        self.assertIn("certificado", problems)

    @unittest.skipUnless(shutil.which("openssl"), "openssl no disponible")
    def test_check_detects_certificate_of_another_node(self):
        cert, key = self.tmp / "nodo.crt", self.tmp / "nodo.key"
        subprocess.run(["openssl", "req", "-x509", "-newkey", "ec", "-pkeyopt",
                        "ec_paramgen_curve:P-256", "-nodes", "-days", "1",
                        "-keyout", str(key), "-out", str(cert), "-subj", "/CN=piloto-01"],
                       check=True, capture_output=True,
                       env={**os.environ, "MSYS_NO_PATHCONV": "1"})   # openssl de Git en Windows
        self.assertEqual(emisor.certificate_name(cert), "piloto-01")
        db = self.tmp / "c.db"
        db.touch()
        base = ["--config", str(self.write("")), "--ca", str(cert), "--cert", str(cert),
                "--key", str(key), "--db", str(db)]
        self.assertTrue(any("piloto-01" in p for p in emisor.check(
            emisor.build_args(base + ["--nodo", "piloto-02"]))))
        self.assertEqual(emisor.check(emisor.build_args(base + ["--nodo", "piloto-01"])), [])


class FakeClient:
    """Broker simulado: guarda lo publicado y confirma (PUBACK) cuando se le pide."""

    def __init__(self):
        self.published = []
        self.mid = 0

    def publish(self, topic, payload, qos=0, retain=False):
        self.mid += 1
        self.published.append((topic, json.loads(payload), self.mid))
        return SimpleNamespace(mid=self.mid)


class SendCycleTests(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tmp, ignore_errors=True)
        self.db_path = self.tmp / "camdetector.db"
        db = sqlite3.connect(self.db_path)
        db.executescript(SCHEMA)
        db.execute("INSERT INTO alarma VALUES (:id,:camara,:tipo,:inicio,:fin,:duracion_s,"
                   ":veredicto,:max_personas,:confianza,:primera_persona_s,:nota,:actualizado,"
                   ":enviado)", alarm())
        db.commit()
        db.close()
        args = SimpleNamespace(nodo="piloto-02", db=self.db_path, lote=200, broker="x",
                               puerto=8883, ca="ca", cert="c", key="k")
        with mock.patch("paho.mqtt.client.Client.tls_set"):
            self.emitter = emisor.Emitter(args)
        self.fake = FakeClient()
        self.emitter.client = self.fake
        self.emitter.connected.set()
        self.assertTrue(self.emitter.open_db())

    def ack_all(self):
        for _, _, mid in self.fake.published:
            self.emitter.on_publish(None, None, mid, SimpleNamespace(is_failure=False), None)
        while not self.emitter.acks.empty():
            self.emitter.confirm(*self.emitter.acks.get())
        self.fake.published.clear()

    def pending(self):
        return self.emitter.pending_counts()["alarma"]

    def test_event_then_row_and_marked_only_after_ack(self):
        self.assertEqual(self.emitter.send_pending(), 1)
        topics = [t for t, _, _ in self.fake.published]
        self.assertEqual(topics, ["noc/v1/piloto-02/evento/alarma_inicio",
                                  "noc/v1/piloto-02/fila/alarma"])
        row_msg = self.fake.published[1][1]
        self.assertEqual(row_msg["instancia"], self.emitter.instance)
        self.assertEqual(self.pending(), 1)                 # sin confirmar sigue pendiente
        self.assertEqual(self.emitter.send_pending(), 0)    # y no se publica dos veces
        self.ack_all()
        self.assertEqual(self.pending(), 0)

    def test_change_after_send_produces_only_new_event(self):
        self.emitter.send_pending()
        self.ack_all()
        db = sqlite3.connect(self.db_path)
        db.execute("UPDATE alarma SET veredicto='persona', actualizado='t2', enviado=NULL")
        db.commit()
        db.close()
        self.emitter.send_pending()
        kinds = [t.rsplit("/", 1)[1] for t, _, _ in self.fake.published]
        self.assertEqual(kinds, ["veredicto", "alarma"])

    def test_disconnect_keeps_rows_pending_and_resends(self):
        self.emitter.send_pending()
        self.emitter.on_disconnect(None, None, None, "corte", None)
        self.assertEqual(self.emitter.send_pending(), 0)    # sin conexión no publica
        self.emitter.connected.set()
        self.fake.published.clear()
        self.assertEqual(self.emitter.send_pending(), 1)
        self.ack_all()
        self.assertEqual(self.pending(), 0)

    def test_instance_is_stable(self):
        first = self.emitter.instance
        self.emitter.db.close()
        self.emitter.db = None
        self.assertTrue(self.emitter.open_db())
        self.assertEqual(self.emitter.instance, first)


if __name__ == "__main__":
    unittest.main()

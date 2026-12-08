"""Tests de la integración bidireccional con Telegram (sin red real)."""

import json
import os
import queue
import sys
import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

RAIZ = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, RAIZ)

_cwd = os.getcwd()
os.chdir(tempfile.mkdtemp(prefix="tg_test_"))
try:
    import simulador_iot_v2 as sim  # noqa: E402
    import subscriber_firebase as sf  # noqa: E402
finally:
    os.chdir(_cwd)

import logging  # noqa: E402
logging.getLogger().setLevel(logging.CRITICAL)

from telegram_bot import TelegramBot  # noqa: E402


class FakeMQTT:
    def __init__(self):
        self.publicados = []

    def publish(self, topic, payload=None, qos=0, retain=False):
        self.publicados.append((topic, json.loads(payload), qos, retain))


def crear_gestor():
    g = sim.GestorMQTT(sim.CFG, queue.Queue(maxsize=20))
    g._client = FakeMQTT()
    g.conectado.set()
    return g


class FakeResponse:
    def __init__(self, status_code=200, payload=None):
        self.status_code = status_code
        self._payload = payload or {"ok": True, "result": []}
        self.content = json.dumps(self._payload).encode("utf-8")
        self.text = json.dumps(self._payload)

    def json(self):
        return self._payload


class TestTelegramDeshabilitado(unittest.TestCase):
    def test_deshabilitado_sin_credenciales(self):
        bot = TelegramBot("", "")
        self.assertFalse(bot.habilitado)
        bot.iniciar()
        self.assertIsNone(bot._hilo_polling)
        self.assertIsNone(bot._hilo_envio)
        self.assertFalse(bot.notificar_alerta({"casa_id": "CASA_03", "medicion": {"consumo_w": 5000}}, [
            {"tipo": "PICO_CONSUMO", "severidad": "ALTA", "descripcion": "Alto"}
        ]))
        self.assertFalse(bot.enviar_mensaje("hola"))


class TestTelegramAlertas(unittest.TestCase):
    def setUp(self):
        self.t = 1000.0
        self.session = MagicMock()
        self.session.post.return_value = FakeResponse(200, {"ok": True, "result": {"message_id": 1}})
        self.bot = TelegramBot(
            "TOKEN_FAKE",
            "123456",
            cooldown_s=60.0,
            reloj=lambda: self.t,
            session=self.session,
        )

    def _lectura(self, casa_id="CASA_03", nombre="Local comercial", consumo_w=4650, tension_v=192.4, limite_w=3000):
        return {
            "casa_id": casa_id,
            "nombre": nombre,
            "medicion": {
                "consumo_w": consumo_w,
                "tension_v": tension_v,
                "limite_w": limite_w,
                "electrodomesticos": [
                    {"id": "aire", "nombre": "Aire acondicionado", "encendido": True, "consumo_activo_w": 1400},
                    {"id": "heladera", "nombre": "Heladera", "encendido": True, "consumo_activo_w": 150, "critica": True},
                    {"id": "horno", "nombre": "Horno eléctrico", "encendido": True, "consumo_activo_w": 3100},
                    {"id": "iluminacion", "nombre": "Iluminación del local", "encendido": False, "consumo_activo_w": 0},
                ],
            },
        }

    def test_formato_mensaje_alerta_y_cooldown_por_casa(self):
        lectura = self._lectura()
        alertas = [{"tipo": "PICO_CONSUMO", "severidad": "ALTA", "descripcion": "Consumo 4650W sobre máximo (4500W)"}]

        enviado = self.bot.notificar_alerta(lectura, alertas)
        self.assertTrue(enviado)
        self.assertEqual(self.bot.ultima_casa_alerta, "CASA_03")

        texto = self.bot._cola_envio.get_nowait()
        self.assertIn("CASA_03 — Local comercial", texto)
        self.assertIn("4650 W (4.65 kW)", texto)
        self.assertIn("192.4 V", texto)
        self.assertIn("Horno eléctrico: 3100 W", texto)
        self.assertIn("Aire acondicionado: 1400 W", texto)
        self.assertIn("Heladera: 150 W", texto)
        self.assertNotIn("Iluminación del local", texto)
        self.assertIn("apagar", texto)
        self.assertIn("apagar todo", texto)
        self.assertIn("/apagar CASA_03", texto)

        # Cooldown activo para CASA_03 dentro de 60s
        self.t += 30.0
        self.assertFalse(self.bot.notificar_alerta(lectura, alertas))

        # Otra casa sí puede notificar sin esperar cooldown de CASA_03
        self.assertTrue(self.bot.notificar_alerta(self._lectura("CASA_04", "Casa solar"), alertas))
        self.assertEqual(self.bot.ultima_casa_alerta, "CASA_04")
        self.bot._cola_envio.get_nowait()

        # Tras superar cooldown de 60s, CASA_03 vuelve a notificar
        self.t += 31.0
        self.assertTrue(self.bot.notificar_alerta(lectura, alertas))

    def test_notifica_por_limite_casa_superado_sin_anomalia_global(self):
        lectura = self._lectura(consumo_w=3400, limite_w=3000)
        self.assertTrue(self.bot.notificar_alerta(lectura, []))
        texto = self.bot._cola_envio.get_nowait()
        self.assertIn("LIMITE_SUPERADO", texto)

    def test_ignora_factor_potencia_bajo_aislado(self):
        lectura = self._lectura(consumo_w=1500, limite_w=3000)
        alertas = [{"tipo": "FACTOR_POTENCIA_BAJO", "severidad": "BAJA", "descripcion": "FP 0.6 bajo mínimo"}]
        self.assertFalse(self.bot.notificar_alerta(lectura, alertas))


class TestTelegramPollingYComandos(unittest.TestCase):
    def setUp(self):
        self.dir = self.enterContext(tempfile.TemporaryDirectory())
        self.ruta_db = os.path.join(self.dir, "cargas.sqlite3")
        self.gestor = crear_gestor()
        self.casas = {}
        self.enterContext(patch.dict(sim.LINEAS_SIMULADAS, {
            3: (1.5, 195),
            4: (1.5, 195),
        }, clear=True))

        for cid in (3, 4):
            control = sim.inicializar_control(cid, self.ruta_db)
            casa = sim.SimuladorCasa(
                cid, sim.PERFILES[cid - 1], self.gestor, control=control, control_auto=True
            )
            casa.automatico.arrancar()
            with patch.object(sim.RED, "lectura", return_value=(0, 0, "")):
                lectura, _ = sim.generar_medicion(cid, sim.PERFILES[cid - 1], 0, solo_entrada=True)
            casa.automatico.muestra(lectura)
            self.assertEqual(casa.comando_control({"limite_w": 10000})[0], 200)
            self.casas[casa.casa_key] = casa

        # Encender horno en CASA_03 para tener un equipo de alto consumo encendido
        self.assertEqual(self.casas["CASA_03"].comando_control({"equipo_id": "horno", "encendido": True})[0], 200)

        self.session = MagicMock()
        self.bot = TelegramBot("TOKEN_FAKE", "999888", self.casas, session=self.session)
        for casa in self.casas.values():
            casa.telegram = self.bot

    def test_descarta_mensajes_previos_y_valida_chat_id(self):
        self.session.get.return_value = FakeResponse(200, {
            "ok": True,
            "result": [
                {"update_id": 50, "message": {"chat": {"id": 999888}, "text": "/estado"}},
                {"update_id": 51, "message": {"chat": {"id": 999888}, "text": "apagar"}},
            ],
        })
        self.bot._descartar_mensajes_previos()
        self.assertEqual(self.bot._offset, 52)
        self.assertTrue(self.bot._cola_envio.empty())

        # Mensaje de otro chat_id debe ignorarse
        self.bot._procesar_update({"update_id": 52, "message": {"chat": {"id": 111222}, "text": "/estado"}})
        self.assertTrue(self.bot._cola_envio.empty())

        # Mensaje del chat autorizado sí se procesa
        self.bot._procesar_update({"update_id": 53, "message": {"chat": {"id": 999888}, "text": "/ESTADO"}})
        resp = self.bot._cola_envio.get_nowait()
        self.assertIn("CASA_03", resp)
        self.assertIn("CASA_04", resp)

    def test_comando_apagar_apaga_el_de_mayor_consumo_de_ultima_alerta(self):
        with self.bot._lock:
            self.bot._ultima_casa_alerta = "CASA_03"

        resp = self.bot.procesar_texto("APAGAR")
        self.assertIn("Apagado confirmado en CASA_03", resp)
        self.assertIn("Horno eléctrico", resp)

        estado_casa = self.casas["CASA_03"].estado_control()["lectura"]["medicion"]
        equipos = {e["id"]: e for e in estado_casa["electrodomesticos"]}
        self.assertFalse(equipos["horno"]["encendido"])
        self.assertTrue(equipos["aire"]["encendido"])
        self.assertTrue(equipos["heladera"]["encendido"])

        # Verifica persistencia en SQLite y publicación MQTT con accion_remota
        recargado = sim.inicializar_control(3, self.ruta_db)
        self.assertFalse(recargado.estados["horno"])
        ultimo_mqtt = [p[1] for p in self.gestor._client.publicados if p[0] == "iot/casas/CASA_03/telemetria"][-1]
        self.assertEqual(ultimo_mqtt["accion_remota"]["origen"], "telegram")
        self.assertIn("Horno eléctrico", ultimo_mqtt["accion_remota"]["equipos"])

    def test_comando_apagar_todo_apaga_solo_no_esenciales(self):
        with self.bot._lock:
            self.bot._ultima_casa_alerta = "CASA_03"

        resp = self.bot.procesar_texto("apagar todo")
        self.assertIn("Apagado confirmado en CASA_03", resp)
        self.assertIn("Horno eléctrico", resp)
        self.assertIn("Aire acondicionado", resp)
        self.assertIn("Iluminación del local", resp)
        self.assertNotIn("Heladera", resp)

        equipos = {
            e["id"]: e
            for e in self.casas["CASA_03"].estado_control()["lectura"]["medicion"]["electrodomesticos"]
        }
        self.assertFalse(equipos["horno"]["encendido"])
        self.assertFalse(equipos["aire"]["encendido"])
        self.assertFalse(equipos["iluminacion"]["encendido"])
        self.assertTrue(equipos["heladera"]["encendido"])

    def test_comando_apagar_especifico_por_casa_y_nombre_parcial(self):
        resp = self.bot.procesar_texto("/apagar casa_03 aire")
        self.assertIn("Apagado confirmado en CASA_03", resp)
        self.assertIn("Aire acondicionado", resp)

        equipos = {
            e["id"]: e
            for e in self.casas["CASA_03"].estado_control()["lectura"]["medicion"]["electrodomesticos"]
        }
        self.assertFalse(equipos["aire"]["encendido"])
        self.assertTrue(equipos["horno"]["encendido"])

    def test_comando_casas_muestra_resumen(self):
        resp = self.bot.procesar_texto("/casas")
        self.assertIn("CASA_03", resp)
        self.assertIn("CASA_04", resp)
        self.assertIn("encendidos", resp)
        self.assertIn("/encender", resp)

    def test_comando_encender_menor_consumo_y_accion_remota(self):
        # Apagar aire (1400W) y horno (3200W) en CASA_03; luego encender debe elegir aire
        self.assertEqual(self.casas["CASA_03"].comando_control({"equipo_id": "aire", "encendido": False})[0], 200)
        self.assertEqual(self.casas["CASA_03"].comando_control({"equipo_id": "horno", "encendido": False})[0], 200)
        with self.bot._lock:
            self.bot._ultima_casa_alerta = "CASA_03"

        resp = self.bot.procesar_texto("ENCENDER")
        self.assertIn("Encendido confirmado en CASA_03", resp)
        self.assertIn("Aire acondicionado", resp)
        self.assertIn("Nuevo consumo estimado:", resp)

        equipos = {
            e["id"]: e
            for e in self.casas["CASA_03"].estado_control()["lectura"]["medicion"]["electrodomesticos"]
        }
        self.assertTrue(equipos["aire"]["encendido"])
        self.assertFalse(equipos["horno"]["encendido"])

        recargado = sim.inicializar_control(3, self.ruta_db)
        self.assertTrue(recargado.estados["aire"])
        ultimo_mqtt = [p[1] for p in self.gestor._client.publicados if p[0] == "iot/casas/CASA_03/telemetria"][-1]
        self.assertEqual(ultimo_mqtt["accion_remota"]["origen"], "telegram")
        self.assertEqual(ultimo_mqtt["accion_remota"]["accion"], "encender")
        self.assertIn("Aire acondicionado", ultimo_mqtt["accion_remota"]["equipos"])

    def test_comando_encender_sin_alerta_previa_usa_casa_con_apagados(self):
        # CASA_03 tiene todos encendidos; CASA_04 tiene equipos apagados por defecto
        with self.bot._lock:
            self.bot._ultima_casa_alerta = None

        resp = self.bot.procesar_texto("/encender")
        self.assertIn("Encendido confirmado en CASA_04", resp)
        self.assertIn("Iluminación LED", resp)  # menor potencia nominal (65W)

    def test_comando_encender_especifico_y_ya_encendido(self):
        resp = self.bot.procesar_texto("/encender CASA_04 iluminacion")
        self.assertIn("Encendido confirmado en CASA_04", resp)
        self.assertIn("Iluminación LED", resp)

        resp_repetido = self.bot.procesar_texto("/encender CASA_04 iluminacion")
        self.assertIn("ya estaba encendido", resp_repetido)

    def test_comando_encender_todo_y_todos_encendidos(self):
        with self.bot._lock:
            self.bot._ultima_casa_alerta = "CASA_04"

        resp = self.bot.procesar_texto("encender todo")
        self.assertIn("Encendido confirmado en CASA_04", resp)
        equipos = self.casas["CASA_04"].estado_control()["lectura"]["medicion"]["electrodomesticos"]
        self.assertTrue(all(e["encendido"] for e in equipos))

        resp_todos_on = self.bot.procesar_texto("/encender_todo CASA_04")
        self.assertIn("ya están encendidos", resp_todos_on)

    def test_comando_encender_rechazado_por_limite_de_potencia(self):
        self.assertEqual(self.casas["CASA_04"].comando_control({"limite_w": 150})[0], 200)
        resp = self.bot.procesar_texto("/encender CASA_04 termotanque")
        self.assertIn("No se pudo encender", resp)
        self.assertIn("límite", resp)


class TestPuenteAccionRemota(unittest.TestCase):
    def test_registro_propaga_accion_remota_sin_throttle(self):
        from tests.test_puente import FakeDB, FakeFirestoreModule, Reloj, operaciones

        reloj = Reloj(sf.parse_iso_ms("2026-12-08T15:00:00+00:00") / 1000)
        cfg = sf.Config()
        cfg.firestore_habilitado = True
        cfg.registro_throttle_s = 60
        puente = sf.Puente(cfg, FakeDB(), FakeFirestoreModule, reloj=reloj)
        payload = {
            "casa_id": "CASA_03",
            "nombre": "Local comercial",
            "timestamp": "2026-12-08T15:00:00+00:00",
            "medicion": {"tension_v": 215.0, "consumo_w": 1500.0},
            "seq": 1,
            "intervalo_s": 5,
        }
        puente.procesar("iot/casas/CASA_03/telemetria", payload, reloj.t * 1000)
        operaciones(puente)

        reloj.t += 2
        payload_remoto = {
            **payload,
            "seq": 2,
            "medicion": {"tension_v": 219.0, "consumo_w": 250.0},
            "accion_remota": {"origen": "telegram", "equipos": ["Horno eléctrico"], "timestamp": "2026-12-08T15:00:02+00:00"},
        }
        puente.procesar("iot/casas/CASA_03/telemetria", payload_remoto, reloj.t * 1000)
        ops = operaciones(puente)
        registros = [op[2] for op in ops if op[1] == "dispositivos/CASA_03"]
        self.assertEqual(len(registros), 1)
        self.assertEqual(registros[0]["accion_remota"]["origen"], "telegram")
        snap = puente.snapshot_local()
        casa = next(c for c in snap["registro"] if c["casa_id"] == "CASA_03")
        self.assertEqual(casa["accion_remota"]["origen"], "telegram")
        self.assertEqual(casa["ultima_medicion"]["consumo_w"], 250.0)

    def test_apagar_en_modo_manual_sin_control_automatico(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            ruta = os.path.join(tmpdir, "manual.sqlite3")
            gestor = crear_gestor()
            with patch.dict(sim.LINEAS_SIMULADAS, {3: (1.5, 195)}, clear=True):
                control = sim.inicializar_control(3, ruta)
                casa = sim.SimuladorCasa(3, sim.PERFILES[2], gestor, control=control, control_auto=False)
                with patch.object(sim.RED, "lectura", return_value=(0, 0, "")), \
                        patch.object(sim.random, "random", return_value=1.0), \
                        patch.object(sim.random, "gauss", return_value=0.0):
                    lectura, _ = sim.generar_medicion(3, sim.PERFILES[2], 0, control)
                casa._publicar_medicion(lectura)
                bot = TelegramBot("TOKEN", "123", {"CASA_03": casa})
                casa.telegram = bot
                with bot._lock:
                    bot._ultima_casa_alerta = "CASA_03"
                resp = bot.procesar_texto("apagar")
                self.assertIn("Apagado confirmado en CASA_03", resp)
                self.assertIn("Aire acondicionado", resp)
                self.assertFalse(casa.control.estados["aire"])

    def test_casa_sin_control_responde_aviso_amigable(self):
        gestor = crear_gestor()
        casa1 = sim.SimuladorCasa(1, sim.PERFILES[0], gestor, control=None, control_auto=False)
        bot = TelegramBot("TOKEN", "123", {"CASA_01": casa1})
        with bot._lock:
            bot._ultima_casa_alerta = "CASA_01"
        resp = bot.procesar_texto("apagar")
        self.assertIn("no tiene electrodomésticos controlables", resp)


if __name__ == "__main__":
    unittest.main()

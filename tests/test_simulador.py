"""Tests del simulador (metadatos de latencia y fallas simuladas)."""

import json
import os
import sys
import tempfile
import threading
import unittest
from datetime import datetime, timezone
from unittest.mock import patch
from urllib.error import HTTPError
from urllib.request import Request, urlopen

RAIZ = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, RAIZ)

# El simulador abre simulador_iot.log en el directorio actual al importarse:
# lo importamos desde un directorio temporal para no ensuciar el log real.
_cwd = os.getcwd()
os.chdir(tempfile.mkdtemp(prefix="sim_test_"))
try:
    import simulador_iot_v2 as sim  # noqa: E402
finally:
    os.chdir(_cwd)

import logging  # noqa: E402
logging.getLogger().setLevel(logging.CRITICAL)


class FakeClient:
    def __init__(self):
        self.publicados = []

    def publish(self, topic, payload=None, qos=0, retain=False):
        self.publicados.append((topic, json.loads(payload), qos, retain))


def gestor_con_fake():
    g = sim.GestorMQTT(sim.CFG, sim.queue.Queue(maxsize=10))
    g._client = FakeClient()
    return g


class TestPublicacion(unittest.TestCase):
    def test_envio_directo_estampa_enviado_ts(self):
        g = gestor_con_fake()
        g.conectado.set()
        g.publicar("t", {"timestamp": "x", "v": 1})
        _, payload, _, _ = g._client.publicados[0]
        self.assertIn("enviado_ts", payload)
        self.assertNotIn("reenviado_offline", payload)
        self.assertEqual(payload["v"], 1)

    def test_mensaje_encolado_se_marca_al_reenviar(self):
        g = gestor_con_fake()
        original = {"timestamp": "x"}
        g.publicar("t", original)                  # sin conexión → cola
        self.assertEqual(g._client.publicados, [])
        g._vaciar_cola_offline()
        _, payload, _, _ = g._client.publicados[0]
        self.assertTrue(payload["reenviado_offline"])
        self.assertNotIn("enviado_ts", original)    # no muta el dict original


class TestFallas(unittest.TestCase):
    def setUp(self):
        self._prob = sim.CFG.prob_falla
        self.casa = sim.SimuladorCasa(3, sim.PERFILES[2], gestor=None)

    def tearDown(self):
        sim.CFG.prob_falla = self._prob
        sim.FALLAS.marcar("CASA_03", False)

    def test_sin_probabilidad_nunca_falla(self):
        sim.CFG.prob_falla = 0
        self.assertFalse(any(self.casa._en_falla() for _ in range(200)))

    def test_entra_en_falla_y_se_recupera(self):
        sim.CFG.prob_falla = 1.0
        self.assertTrue(self.casa._en_falla())
        self.assertIn("CASA_03", sim.FALLAS.lista())
        self.assertTrue(self.casa._en_falla())      # sigue caída mientras dure
        sim.CFG.prob_falla = 0
        self.casa._falla_hasta = sim.time.time() - 1
        self.assertFalse(self.casa._en_falla())
        self.assertNotIn("CASA_03", sim.FALLAS.lista())


class TestMedicion(unittest.TestCase):
    def test_estructura(self):
        m, consumo = sim.generar_medicion(1, sim.PERFILES[0], 1800.0)
        self.assertEqual(m["casa_id"], "CASA_01")
        for campo in ("tension_v", "consumo_w", "corriente_a", "factor_potencia", "frecuencia_hz"):
            self.assertIn(campo, m["medicion"])
        self.assertEqual(consumo, m["medicion"]["consumo_w"])
        self.assertEqual(m["fuente"], "simulador_python")
        self.assertNotIn("electrodomesticos", m["medicion"])
        self.assertNotIn("modelo_tension", m["medicion"])

    def test_parametros_de_linea_independientes_sin_fuentes_externas(self):
        entorno = {
            "CASA_03_RESISTENCIA_OHM": "0.75",
            "CASA_05_TENSION_BAJA_V": "205",
            "CASA_06_RESISTENCIA_OHM": "3",
            "CASA_01_RESISTENCIA_OHM": "sin modelo",
        }
        with patch.dict(os.environ, entorno, clear=True), \
                patch.object(sim.CFG, "casas_excluidas", frozenset({1, 2, 6})):
            lineas = sim.configurar_lineas()
        self.assertEqual(lineas, {
            3: (0.75, 195), 4: (1.5, 195), 5: (1.5, 205), 7: (1.5, 195),
            8: (1.5, 195), 9: (1.5, 195), 10: (1.5, 195),
        })

    def test_casas_python_publican_inventarios_distintos_y_totales_coherentes(self):
        gestor = gestor_con_fake()
        gestor.conectado.set()
        inventarios = set()
        for casa_id in range(3, 11):
            casa = f"CASA_{casa_id:02d}"
            with self.subTest(casa=casa), patch.object(sim.random, "random", return_value=1.0):
                lectura, _ = sim.generar_medicion(casa_id, sim.PERFILES[casa_id - 1], 9000)
                gestor.publicar(f"iot/casas/{casa}/telemetria", lectura)
                topic, payload, _, _ = gestor._client.publicados[-1]
                medicion = payload["medicion"]
                equipos = medicion["electrodomesticos"]

                self.assertEqual(topic, f"iot/casas/{casa}/telemetria")
                self.assertTrue(equipos)
                inventarios.add(tuple(e["nombre"] for e in equipos))
                for equipo in equipos:
                    activo = equipo["consumo_activo_w"]
                    if equipo["encendido"]:
                        self.assertGreater(activo, 0)
                    else:
                        self.assertEqual(activo, 0)
                total = sum(e["consumo_activo_w"] for e in equipos)
                self.assertEqual(medicion["consumo_w"], total)
                self.assertEqual(
                    medicion["potencia_aparente_va"],
                    round(total / medicion["factor_potencia"], 1),
                )
        self.assertEqual(len(inventarios), 8)

    def test_tension_de_red_modifica_consumos_segun_el_tipo_de_equipo(self):
        with patch.object(sim, "datetime") as reloj, \
                patch.object(sim.random, "gauss", return_value=0), \
                patch.object(sim.random, "random", return_value=0), \
                patch.object(sim.random, "choice", return_value="pico_consumo"), \
                patch.dict(sim.LINEAS_SIMULADAS, {3: (0, 195)}):
            reloj.now.return_value = datetime(2026, 12, 8, 12, tzinfo=timezone.utc)
            mediciones = []
            for delta, evento in [(-32, "baja_tension"), (0, ""), (34, "sobretension")]:
                with patch.object(sim.RED, "lectura", return_value=(delta, 0, evento)):
                    lectura, _ = sim.generar_medicion(3, sim.PERFILES[2], 0)
                self.assertEqual(lectura["evento_red"], evento or None)
                self.assertEqual(lectura["medicion"]["tension_v"], 220 + delta)
                mediciones.append({e["id"]: e for e in lectura["medicion"]["electrodomesticos"]})

        for id_equipo in ("aire", "heladera", "horno"):
            self.assertEqual(len({m[id_equipo]["potencia_nominal_w"] for m in mediciones}), 1)
            baja, normal, alta = (m[id_equipo]["consumo_activo_w"] for m in mediciones)
            self.assertLess(baja, normal)
            self.assertLess(normal, alta)
        self.assertEqual({m["iluminacion"]["consumo_activo_w"] for m in mediciones}, {100})

    def test_pico_de_casa_03_se_refleja_en_el_desglose_y_las_alertas(self):
        with patch.object(sim.random, "random", return_value=0.0), \
                patch.object(sim.random, "choice", return_value="pico_consumo"), \
                patch.object(sim.random, "gauss", return_value=0), \
                patch.dict(sim.LINEAS_SIMULADAS, {3: (0, 195)}):
            lectura, total = sim.generar_medicion(3, sim.PERFILES[2], 0)
        equipos = lectura["medicion"]["electrodomesticos"]
        self.assertTrue(next(e for e in equipos if e["id"] == "horno")["encendido"])
        self.assertEqual(total, sum(e["consumo_activo_w"] for e in equipos))
        self.assertIn("PICO_CONSUMO", {a["tipo"] for a in sim.detectar_anomalias(lectura)})

    def test_demo_cicla_tension_normal_baja_y_alta(self):
        red = sim.EstadoRed()
        with patch.object(sim.CFG, "demo_tension", True):
            for segundos, esperado in [
                (0, (0, 0, "")),
                (30, (-32, 0, "baja_tension")),
                (60, (34, 0, "sobretension")),
                (90, (0, 0, "")),
            ]:
                with patch.object(sim.time, "monotonic", return_value=red._inicio_demo + segundos):
                    red.tick()
                self.assertEqual(red.lectura(), esperado)

    def test_puede_reservar_casas_para_fuentes_externas(self):
        originales = sim.CFG.casas_excluidas
        try:
            sim.CFG.casas_excluidas = frozenset({1, 2})
            self.assertEqual([i for i, _ in sim.casas_habilitadas()], list(range(3, 11)))
        finally:
            sim.CFG.casas_excluidas = originales


class TestControlCargas(unittest.TestCase):
    def setUp(self):
        carpeta = self.enterContext(tempfile.TemporaryDirectory())
        self.ruta = os.path.join(carpeta, "cargas.sqlite3")
        self.enterContext(patch.dict(sim.LINEAS_SIMULADAS, {
            casa_id: (1.5, 210 if casa_id == 3 else 195) for casa_id in range(3, 11)
        }, clear=True))
        self.gestor = gestor_con_fake()
        self.gestor.conectado.set()
        self.casa = self.preparar_casa(3)
        self.control = self.casa.control
        self.inicial = self.control.estados.copy()

    def preparar_casa(self, casa_id):
        control = sim.inicializar_control(casa_id, self.ruta)
        perfil = sim.PERFILES[casa_id - 1]
        casa = sim.SimuladorCasa(casa_id, perfil, self.gestor, control=control, control_auto=False)
        with patch.object(sim.random, "random", return_value=1), \
                patch.object(sim.random, "gauss", return_value=0), \
                patch.object(sim.RED, "lectura", return_value=(0, 0, "")):
            lectura, _ = sim.generar_medicion(casa_id, perfil, 0, control)
        casa._publicar_medicion(lectura)
        return casa

    def test_rechaza_el_encendido_sin_cambiar_estado_ni_publicar(self):
        antes = self.casa.lectura_control()
        mensajes = len(self.gestor._client.publicados)
        status, respuesta = self.casa.comando_control({"equipo_id": "horno", "encendido": True})
        self.assertEqual(status, 409)
        self.assertEqual(respuesta["limite_w"], 3000)
        m = antes["medicion"]
        horno_w = round(3200 * (m["tension_v"] / 220) ** 2)
        # Evaluar a tensión fija sobreestimaría el total. La carga adicional
        # reduce la tensión con la que se alimentan el horno y los otros equipos.
        self.assertLess(respuesta["potencia_proyectada_w"], m["consumo_w"] + horno_w)
        self.assertEqual(self.casa.lectura_control(), antes)
        self.assertEqual(len(self.gestor._client.publicados), mensajes)
        self.assertFalse(sim.EstadoCargas(self.ruta, "CASA_03", self.inicial).estados["horno"])

    def test_limite_exacto_acepta_y_bajar_limite_no_apaga_cargas(self):
        orden = {"equipo_id": "horno", "encendido": True}
        _, rechazada = self.casa.comando_control(orden)
        limite = int(rechazada["potencia_proyectada_w"])
        self.casa.comando_control({"limite_w": limite})
        status, confirmacion = self.casa.comando_control(orden)
        self.assertEqual(status, 200)
        nueva = confirmacion["lectura"]["medicion"]
        self.assertEqual(nueva["consumo_w"], limite)
        mqtt_medicion = [p[1]["medicion"] for p in self.gestor._client.publicados if p[0] == self.casa.topic_t][-1]
        self.assertEqual(mqtt_medicion, confirmacion["lectura"]["medicion"])
        self.casa.comando_control({"limite_w": 2000})
        self.assertTrue(self.control.estados["horno"])
        self.assertEqual(self.casa.lectura_control()["medicion"]["consumo_w"], limite)
        status, _ = self.casa.comando_control({"equipo_id": "horno", "encendido": False})
        self.assertEqual(status, 200)
        recargado = sim.EstadoCargas(self.ruta, "CASA_03", self.inicial)
        self.assertEqual(recargado.limite_w, 2000)
        self.assertFalse(recargado.estados["horno"])

    def test_encendido_y_apagado_recalculan_tension_y_alerta(self):
        self.casa.comando_control({"limite_w": 10000})
        antes = self.casa.lectura_control()["medicion"]
        _, respuesta = self.casa.comando_control({"equipo_id": "horno", "encendido": True})
        despues = respuesta["lectura"]["medicion"]
        self.assertEqual(antes["modelo_tension"]["fuente_v"], 220)
        self.assertEqual(despues["modelo_tension"]["fuente_v"], 220)
        self.assertGreater(despues["consumo_w"], antes["consumo_w"])
        self.assertGreater(despues["corriente_a"], antes["corriente_a"])
        self.assertLess(despues["tension_v"], antes["tension_v"])
        self.assertLess(despues["tension_v"], 210)
        self.assertAlmostEqual(despues["modelo_tension"]["caida_v"], 1.5 * despues["corriente_a"], delta=0.01)
        self.assertAlmostEqual(
            despues["consumo_w"],
            despues["tension_v"] * despues["corriente_a"] * despues["factor_potencia"],
            delta=2,
        )
        self.assertEqual(despues["consumo_w"], sum(e["consumo_activo_w"] for e in despues["electrodomesticos"]))
        alertas = [p[1]["alerta"] for p in self.gestor._client.publicados if p[0] == self.casa.topic_a]
        self.assertTrue(any(a["tipo"] == "BAJA_TENSION" and "210" in a["descripcion"] for a in alertas))
        _, apagado = self.casa.comando_control({"equipo_id": "horno", "encendido": False})
        self.assertEqual(apagado["lectura"]["medicion"], antes)

        for equipo in self.inicial:
            self.casa.comando_control({"equipo_id": equipo, "encendido": False})
        sin_carga = self.casa.lectura_control()["medicion"]
        self.assertEqual(sin_carga["consumo_w"], 0)
        self.assertEqual(sin_carga["corriente_a"], 0)
        self.assertEqual(sin_carga["tension_v"], 220)
        self.assertEqual(sin_carga["modelo_tension"]["caida_v"], 0)

    def test_http_controla_los_inventarios_python_y_aisla_casas(self):
        casas = [self.casa, *(self.preparar_casa(i) for i in range(4, 11))]
        servidor = sim.crear_servidor_control(0, {c.casa_key: c for c in casas}, {"http://localhost:3000"})
        hilo = threading.Thread(target=servidor.serve_forever, daemon=True)
        hilo.start()
        try:
            base = f"http://127.0.0.1:{servidor.server_port}/api/casas/"

            def consultar(casa, datos=None, origen="http://localhost:3000"):
                cuerpo = json.dumps(datos).encode() if datos is not None else None
                req = Request(f"{base}{casa}/cargas", data=cuerpo, headers={
                    "Content-Type": "application/json", "Origin": origen,
                })
                with urlopen(req, timeout=3) as respuesta:
                    return json.load(respuesta)["lectura"]["medicion"]

            for casa in casas:
                with self.subTest(casa=casa.casa_key):
                    medicion = consultar(casa.casa_key)
                    self.assertEqual(medicion["limite_w"], 3000)
                    modelo = medicion["modelo_tension"]
                    self.assertEqual(modelo["fuente_v"], 220)
                    self.assertAlmostEqual(modelo["caida_v"], modelo["resistencia_ohm"] * medicion["corriente_a"], delta=0.01)
                    self.assertEqual(
                        [e["id"] for e in medicion["electrodomesticos"]],
                        [e.id for e in sim.EQUIPOS_POR_CASA[casa.casa_id]],
                    )
                    self.assertEqual(
                        medicion["consumo_w"],
                        sum(e["consumo_activo_w"] for e in medicion["electrodomesticos"]),
                    )

            for casa, origen, esperado in [
                ("CASA_01", "http://localhost:3000", 404),
                ("CASA_02", "http://localhost:3000", 404),
                ("CASA_03", "http://otro-sitio.test", 403),
            ]:
                with self.assertRaises(HTTPError) as error:
                    consultar(casa, {"limite_w": 2500}, origen)
                self.assertEqual(error.exception.code, esperado)
                error.exception.close()

            # Ambas ubicaciones tienen un equipo llamado "heladera".
            antes = consultar("CASA_03")
            consultar("CASA_04", {"limite_w": 70})
            apagada = consultar("CASA_04", {"equipo_id": "heladera", "encendido": False})
            self.assertEqual(apagada["consumo_w"], 0)
            with self.assertRaises(HTTPError) as error:
                consultar("CASA_04", {"equipo_id": "heladera", "encendido": True})
            self.assertEqual(error.exception.code, 409)
            error.exception.close()
            self.assertEqual(consultar("CASA_03"), antes)
            self.assertEqual(consultar("CASA_04"), apagada)
            recargado = sim.inicializar_control(4, self.ruta)
            self.assertEqual(recargado.limite_w, 70)
            self.assertFalse(recargado.estados["heladera"])
        finally:
            servidor.shutdown()
            servidor.server_close()
            hilo.join()

    def test_encender_un_equipo_en_cada_casa_modifica_solo_su_linea(self):
        original = self.casa.lectura_control()["medicion"]
        for casa_id in range(4, 11):
            with self.subTest(casa=casa_id):
                casa = self.preparar_casa(casa_id)
                casa.comando_control({"limite_w": 10000})
                antes = casa.lectura_control()["medicion"]
                equipo = next(e["id"] for e in antes["electrodomesticos"] if not e["encendido"])
                codigo, respuesta = casa.comando_control({"equipo_id": equipo, "encendido": True})
                self.assertEqual(codigo, 200)
                despues = respuesta["lectura"]["medicion"]
                self.assertGreater(despues["corriente_a"], antes["corriente_a"])
                self.assertGreater(despues["modelo_tension"]["caida_v"], antes["modelo_tension"]["caida_v"])
                self.assertLess(despues["tension_v"], antes["tension_v"])
                self.assertEqual(self.casa.lectura_control()["medicion"], original)

    def test_no_inicializa_control_para_fuentes_externas(self):
        with patch.object(sim.CFG, "casas_excluidas", frozenset({1, 2, 4})):
            for casa_id in (1, 2, 4):
                self.assertIsNone(sim.inicializar_control(casa_id, self.ruta))

    def test_control_automatico_por_http_y_mqtt_en_todas_las_casas_python(self):
        casas = {}
        for casa_id in range(1, 11):
            perfil = sim.PERFILES[casa_id - 1]
            control = sim.inicializar_control(casa_id, self.ruta)
            casa = sim.SimuladorCasa(casa_id, perfil, self.gestor, control=control)
            if casa_id < 3:
                self.assertIsNone(casa.automatico)
                continue
            casa.automatico.arrancar()
            with patch.object(sim.RED, "lectura", return_value=(0, 0, "")):
                lectura, _ = sim.generar_medicion(casa_id, perfil, 0, solo_entrada=True)
            casa.automatico.muestra(lectura)
            # La cola procesa la primera muestra antes de confirmar el comando.
            self.assertEqual(casa.comando_control({"limite_w": 10000})[0], 200)
            casas[casa.casa_key] = casa

        with self.subTest(canal="HTTP y MQTT"):
            servidor = self.enterContext(sim.crear_servidor_control(0, casas, {"http://localhost:3000"}))
            hilo = threading.Thread(target=servidor.serve_forever, daemon=True)
            hilo.start()
            self.addCleanup(hilo.join)
            self.addCleanup(servidor.shutdown)

            def consultar(casa, datos=None):
                cuerpo = json.dumps(datos).encode() if datos is not None else None
                req = Request(f"http://127.0.0.1:{servidor.server_port}/api/casas/{casa}/cargas",
                              data=cuerpo, headers={"Content-Type": "application/json"})
                with urlopen(req, timeout=3) as respuesta:
                    return json.load(respuesta)

            for externa in ("CASA_01", "CASA_02"):
                with self.assertRaises(HTTPError) as error:
                    consultar(externa, {"modo": "automatico"})
                self.assertEqual(error.exception.code, 404)
                error.exception.close()

            for clave, casa in casas.items():
                with self.subTest(casa=clave):
                    otra = "CASA_04" if clave == "CASA_03" else "CASA_03"
                    vecino = consultar(otra)
                    lectura = consultar(clave)["lectura"]
                    self.assertEqual(lectura["casa_id"], clave)
                    self.assertEqual(lectura["medicion"]["control_automatico"]["modo"], "manual")
                    equipos = lectura["medicion"]["electrodomesticos"]
                    criticas = [e["id"] for e in equipos if e["critica"]]
                    self.assertTrue(criticas)
                    elegibles = sorted((e for e in equipos if not e["critica"]),
                                       key=lambda e: (e["prioridad"], e["id"]))
                    # El modo manual admite bajar el límite aun con las cargas encendidas.
                    carga = elegibles[0]["id"]
                    consultar(clave, {"equipo_id": carga, "encendido": True})
                    consultar(clave, {"limite_w": 1})

                    publicado = threading.Event()
                    publicar_original = casa.automatico.publicar

                    def publicar(lectura, inmediata):
                        publicar_original(lectura, inmediata)
                        if lectura["medicion"]["control_automatico"]["modo"] == "automatico":
                            publicado.set()

                    with patch.object(casa.automatico, "publicar", side_effect=publicar):
                        respuesta = consultar(clave, {"modo": "automatico"})
                        self.assertTrue(publicado.wait(2))

                    medicion = respuesta["lectura"]["medicion"]
                    actuales = {e["id"]: e for e in medicion["electrodomesticos"]}
                    self.assertFalse(actuales[carga]["encendido"])
                    self.assertTrue(actuales[carga]["deseado"])
                    self.assertTrue(all(actuales[e]["encendido"] for e in criticas))
                    self.assertEqual(medicion["control_automatico"]["imposibles"], ["cargas_protegidas"])
                    self.assertEqual(respuesta["eventos"][0]["acciones"][0]["equipo_id"], carga)
                    self.assertEqual(consultar(otra), vecino)
                    guardado = sim.inicializar_control(casa.casa_id, self.ruta)
                    self.assertEqual(guardado.limite_w, 1)
                    self.assertEqual(guardado.preferencias["modo"], "automatico")
                    self.assertTrue(guardado.preferencias["deseados"][carga])
                    self.assertIn(medicion, [p[1]["medicion"] for p in self.gestor._client.publicados
                                             if p[0] == casa.topic_t])


if __name__ == "__main__":
    unittest.main()

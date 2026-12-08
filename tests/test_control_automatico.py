import sqlite3
import tempfile
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path

from control_automatico import ControlAutomatico, evaluar_cargas
from control_cargas import EstadoCargas


INICIAL = {"horno": True, "aire": True, "iluminacion": True, "heladera": True}
POTENCIAS = {"horno": 1800, "aire": 1000, "iluminacion": 100, "heladera": 200}
PRIORIDADES = {"horno": (1, False), "aire": (2, False), "iluminacion": (3, False), "heladera": (4, True)}


def calcular(m, _instante, estados, limite):
    potencia = sum(POTENCIAS[e] for e in estados if estados[e])
    fuente = m["fuente"]
    return {
        "consumo_w": potencia, "limite_w": limite, "tension_v": fuente - potencia / 100,
        "modelo_tension": {"fuente_v": fuente, "umbral_bajo_v": 195},
        "electrodomesticos": [{"id": e, "encendido": activo} for e, activo in estados.items()],
    }


def muestra(fuente=230):
    return {"timestamp": "2026-12-08T15:00:00+00:00", "medicion": {"fuente": fuente}}


class TestGreedy(unittest.TestCase):
    def test_ordena_por_prioridad_y_recalcula_hasta_cumplir(self):
        estados, m, acciones, imposibles = evaluar_cargas(
            INICIAL, INICIAL, {}, lambda e: calcular({"fuente": 220}, None, e, 1200), 0, 0, False,
            prioridades=PRIORIDADES,
        )
        self.assertEqual([a["equipo_id"] for a in acciones], ["horno", "aire"])
        self.assertEqual(acciones[0]["motivos"], ["potencia", "tension"])
        self.assertEqual(m["consumo_w"], 300)
        self.assertTrue(estados["heladera"])
        self.assertFalse(imposibles)

    def test_tension_baja_actua_aunque_la_potencia_este_dentro_del_limite(self):
        _, m, acciones, imposibles = evaluar_cargas(
            INICIAL, INICIAL, {}, lambda e: calcular({"fuente": 220}, None, e, 5000), 0, 0, False,
            prioridades=PRIORIDADES,
        )
        self.assertEqual([(a["equipo_id"], a["motivos"]) for a in acciones], [("horno", ["tension"])])
        self.assertGreaterEqual(m["tension_v"], 195)
        self.assertFalse(imposibles)

    def test_fuente_insuficiente_evitando_cortes_inutiles_y_criticas_protegidas(self):
        estados, _, acciones, imposibles = evaluar_cargas(
            INICIAL, INICIAL, {}, lambda e: calcular({"fuente": 190}, None, e, 5000), 0, 0, False,
            prioridades=PRIORIDADES,
        )
        self.assertEqual(estados, INICIAL)
        self.assertFalse(acciones)
        self.assertEqual(imposibles, ["fuente_insuficiente"])
        estados, _, _, imposibles = evaluar_cargas(
            INICIAL, INICIAL, {}, lambda e: calcular({"fuente": 230}, None, e, 100), 0, 0, False,
            prioridades=PRIORIDADES,
        )
        self.assertEqual([e for e, activo in estados.items() if activo], ["heladera"])
        self.assertEqual(imposibles, ["cargas_protegidas"])


class TestWorker(unittest.TestCase):
    def setUp(self):
        carpeta = self.enterContext(tempfile.TemporaryDirectory())
        self.ruta = Path(carpeta) / "control.sqlite3"
        self.estado = EstadoCargas(self.ruta, "CASA_03", INICIAL)
        self.t = 0
        self.worker = ControlAutomatico(
            self.estado, calcular, lambda *args: None, prioridades=PRIORIDADES, reloj=lambda: self.t,
        )

    def procesar(self, lectura=None, datos=None):
        status, res = self.worker._procesar(self.t, lectura, datos)
        self.assertEqual(status, 200)
        return res

    def test_espera_margen_reposicion_escalonada_y_cancelacion(self):
        self.procesar(muestra())
        self.procesar(datos={"modo": "automatico"})
        self.procesar(datos={"limite_w": 1000})
        self.procesar(datos={"limite_w": 3200})
        self.t = 14
        self.procesar(muestra())
        self.assertFalse(self.estado.estados["aire"])
        self.t = 15
        resultado = self.procesar(muestra())
        self.assertTrue(self.estado.estados["aire"])
        self.assertFalse(self.estado.estados["horno"])
        self.assertEqual(resultado["eventos"][0]["acciones"][0]["accion"], "reponer")
        self.t = 20
        self.procesar(muestra())
        self.assertFalse(self.estado.estados["horno"])  # 3100 W excede el margen de 3040 W.
        self.procesar(datos={"limite_w": 4000})
        self.procesar(datos={"equipo_id": "horno", "encendido": False})
        self.procesar(muestra())
        self.assertFalse(self.estado.estados["horno"])
        guardado = EstadoCargas(self.ruta, "CASA_03", INICIAL)
        self.assertEqual(guardado.preferencias["modo"], "automatico")
        self.assertFalse(guardado.preferencias["deseados"]["horno"])

    def test_reposicion_espaciada_en_el_tiempo(self):
        self.procesar(muestra())
        self.procesar(datos={"modo": "automatico"})
        self.procesar(datos={"limite_w": 400})
        self.procesar(datos={"limite_w": 5000})
        self.t = 15
        self.procesar(muestra())
        self.assertTrue(self.estado.estados["aire"])
        self.t = 19
        self.procesar(muestra())
        self.assertFalse(self.estado.estados["horno"])
        self.t = 20
        self.procesar(muestra())
        self.assertTrue(self.estado.estados["horno"])

    def test_worker_serializa_comandos_sin_esperar_mqtt(self):
        publicando, liberar = threading.Event(), threading.Event()

        def publicador(*_):
            publicando.set()
            liberar.wait(3)

        self.worker.publicar = publicador
        self.worker.arrancar()
        self.addCleanup(liberar.set)
        self.worker.muestra(muestra())
        self.assertTrue(publicando.wait(2))
        self.assertEqual(self.worker.comando({"modo": "automatico"})[0], 200)
        with ThreadPoolExecutor(max_workers=2) as executor:
            uno = executor.submit(self.worker.comando, {"limite_w": 1200})
            dos = executor.submit(self.worker.comando, {"equipo_id": "iluminacion", "encendido": False})
            self.assertEqual(uno.result(timeout=2)[0], 200)
            self.assertEqual(dos.result(timeout=2)[0], 200)
        self.assertEqual(self.estado.limite_w, 1200)
        self.assertFalse(self.estado.estados["iluminacion"])
        self.assertTrue(self.estado.estados["heladera"])
        evento = self.worker.snapshot()["eventos"][0]
        self.assertGreaterEqual(evento["respuesta_ms"], evento["evaluacion_ms"] + evento["aplicacion_ms"])

    def test_mqtt_sigue_publicando_con_el_ultimo_estado_mientras_se_evalua(self):
        evaluando, liberar, publicada = threading.Event(), threading.Event(), threading.Event()

        def calcular_con_demora(*args):
            if threading.current_thread().name == "Control-CASA_03":
                evaluando.set()
                liberar.wait(3)
            return calcular(*args)

        self.worker.calcular = calcular_con_demora
        self.worker.publicar = lambda *_: publicada.set()
        self.worker.arrancar()
        self.addCleanup(liberar.set)
        self.worker.muestra(muestra())
        self.assertTrue(evaluando.wait(2))
        self.assertTrue(publicada.wait(2))
        self.assertIsNone(self.worker.snapshot()["lectura"])
        liberar.set()
        self.assertEqual(self.worker.comando({"modo": "manual"})[0], 200)

    def test_estado_anterior_de_sqlite_se_conserva_al_migrar(self):
        ruta = self.ruta.with_name("anterior.sqlite3")
        with closing(sqlite3.connect(ruta)) as db, db:
            db.execute("CREATE TABLE control_cargas (casa_id TEXT PRIMARY KEY, limite_w INTEGER, estados TEXT)")
            db.execute("INSERT INTO control_cargas VALUES (?, ?, ?)", ("CASA_03", 1800, '{"horno": false}'))
        estado = EstadoCargas(ruta, "CASA_03", INICIAL)
        self.assertEqual(estado.limite_w, 1800)
        self.assertFalse(estado.estados["horno"])
        self.assertEqual(estado.preferencias, {})

"""Control automático por vivienda. Cada worker posee el estado de sus cargas."""

import logging
import queue
import threading
import time
from collections import deque
from concurrent.futures import Future, TimeoutError
from datetime import datetime, timezone

log = logging.getLogger(__name__)

ESPERA_REPOSICION_S = 15
ENTRE_REPOSICIONES_S = 5
MARGEN_POTENCIA = 0.05
MARGEN_TENSION_V = 3
DEADLINE_OBJETIVO_MS = 250


def infracciones(medicion):
    return [
        motivo for motivo, condicion in (
            ("potencia", medicion["consumo_w"] > medicion["limite_w"]),
            ("tension", medicion["tension_v"] < medicion["modelo_tension"]["umbral_bajo_v"]),
        ) if condicion
    ]


def evaluar_cargas(aplicados, deseados, bloqueos, calcular, ahora, proxima_reposicion, reponer, *, prioridades):
    """Evalúa un estado estable de entrada. No toca hilos, persistencia ni MQTT."""
    estados = aplicados.copy()
    acciones = []
    m = calcular(estados)
    fuente_insuficiente = (m["modelo_tension"]["fuente_v"] < m["modelo_tension"]["umbral_bajo_v"])
    candidatos = sorted((e for e in estados if estados[e] and not prioridades[e][1]),
                        key=lambda e: (prioridades[e][0], e))
    for equipo in candidatos:
        motivos = infracciones(m)
        if fuente_insuficiente:
            motivos = [motivo for motivo in motivos if motivo != "tension"]
        if not motivos:
            break
        estados[equipo] = False
        m = calcular(estados)
        acciones.append({"equipo_id": equipo, "accion": "desconectar", "motivos": motivos})

    if not acciones and not infracciones(m) and reponer and ahora >= proxima_reposicion:
        pendientes = sorted((e for e in estados if deseados[e] and not estados[e]),
                            key=lambda e: (-prioridades[e][0], e))
        for equipo in pendientes:
            if ahora < bloqueos.get(equipo, 0):
                continue
            propuesto = {**estados, equipo: True}
            prueba = calcular(propuesto)
            if (prueba["consumo_w"] <= prueba["limite_w"] * (1 - MARGEN_POTENCIA)
                    and prueba["tension_v"] >= prueba["modelo_tension"]["umbral_bajo_v"] + MARGEN_TENSION_V):
                estados, m = propuesto, prueba
                acciones.append({"equipo_id": equipo, "accion": "reponer", "motivos": ["margen_disponible"]})
                break

    pendientes = infracciones(m)
    imposibles = []
    if "tension" in pendientes and fuente_insuficiente:
        imposibles.append("fuente_insuficiente")
    if any(motivo != "tension" or not fuente_insuficiente for motivo in pendientes):
        imposibles.append("cargas_protegidas")
    return estados, m, acciones, imposibles


class ControlAutomatico:
    """Cola de entradas al controlador y cola independiente para publicar."""

    def __init__(self, control, calcular, publicar, *, prioridades, reloj=time.monotonic):
        self.control, self.calcular, self.publicar, self.reloj = control, calcular, publicar, reloj
        self.casa_id = control.casa_id
        self.prioridades = prioridades
        self.entradas = queue.Queue(maxsize=64)
        self.salidas = queue.Queue(maxsize=64)
        self._snapshot = {"lectura": None, "eventos": ()}
        self._eventos = deque(maxlen=30)
        self._entrada = None
        self._instante = None
        self._modo = control.preferencias.get("modo", "manual")
        self._deseados = {e: control.preferencias.get("deseados", {}).get(e, activo)
                          for e, activo in control.estados.items()}
        self._bloqueos = {e: reloj() + ESPERA_REPOSICION_S for e, deseado in self._deseados.items()
                          if deseado and not control.estados[e]}
        self._proxima_reposicion = 0
        self._imposibles = []
        self._estado_confirmado = (control.estados, control.limite_w, self._modo, self._deseados, self._bloqueos, [])

    def arrancar(self):
        threading.Thread(target=self._worker, name=f"Control-{self.casa_id}", daemon=True).start()
        threading.Thread(target=self._publicador, name=f"Publicador-{self.casa_id}", daemon=True).start()

    def snapshot(self):
        return self._snapshot

    def muestra(self, lectura):
        # El muestreo periódico también alimenta a MQTT directamente. Si el
        # control tarda, la publicación usa el último estado aplicado.
        self._encolar_publicacion(lectura, False)
        try:
            self.entradas.put_nowait((self.reloj(), lectura, None, None))
        except queue.Full:
            log.warning("%s: cola de control llena. Se omitió una muestra.", self.casa_id)

    def comando(self, datos):
        futuro = Future()
        try:
            self.entradas.put_nowait((self.reloj(), None, datos, futuro))
        except queue.Full:
            return 503, {"error": "Cola de control ocupada. Intentá nuevamente."}
        try:
            return futuro.result(timeout=4)
        except TimeoutError:
            futuro.cancel()
            return 503, {"error": "Confirmación demorada. Consultá el estado antes de reintentar."}

    def _worker(self):
        while True:
            inicio, muestra, datos, respuesta = self.entradas.get()
            if respuesta is not None and not respuesta.set_running_or_notify_cancel():
                continue
            try:
                resultado = self._procesar(inicio, muestra, datos)
            except Exception:
                log.exception("%s: error al procesar control", self.casa_id)
                resultado = (503, {"error": "El controlador no pudo confirmar el cambio."})
            if respuesta is not None:
                respuesta.set_result(resultado)

    def _publicador(self):
        while True:
            try:
                lectura, inmediata = self.salidas.get()
                if not inmediata:
                    aplicados, limite, modo, deseados, bloqueos, motivos = self._estado_confirmado
                    instante = datetime.fromisoformat(lectura["timestamp"])
                    m = self.calcular(lectura["medicion"], instante, aplicados, limite)
                    self._decorar(m, modo, deseados, bloqueos, motivos, self.reloj())
                    lectura = {**lectura, "medicion": m}
                self.publicar(lectura, inmediata)
            except Exception:
                log.exception("%s: error al publicar lectura de control", self.casa_id)

    def _encolar_publicacion(self, lectura, inmediata):
        try:
            self.salidas.put_nowait((lectura, inmediata))
        except queue.Full:
            log.warning("%s: cola de publicación llena. Se omitió una lectura MQTT.", self.casa_id)

    def _decorar(self, m, modo, deseados, bloqueos, imposibles, ahora):
        m["control_automatico"] = {
            "modo": modo, "imposibles": imposibles, "deadline_objetivo_ms": DEADLINE_OBJETIVO_MS,
            "espera_reposicion_s": ESPERA_REPOSICION_S,
        }
        for carga in m["electrodomesticos"]:
            id_equipo = carga["id"]
            carga["deseado"] = deseados[id_equipo]
            carga["prioridad"], carga["critica"] = self.prioridades[id_equipo]
            if carga["deseado"] and not carga["encendido"]:
                carga["espera_s"] = round(max(0, bloqueos.get(id_equipo, 0) - ahora), 1)

    def _procesar(self, inicio, muestra, datos):
        evaluacion = self.reloj()
        configuracion = datos is not None
        if muestra is not None:
            self._entrada = muestra
            self._instante = datetime.fromisoformat(muestra["timestamp"])
        if self._entrada is None:
            return 503, {"error": "Esperando la primera lectura de la vivienda."}

        anterior = self.control.estados
        modo, limite = self._modo, self.control.limite_w
        estados, deseados, bloqueos = anterior.copy(), self._deseados.copy(), self._bloqueos.copy()
        equipo = None
        if configuracion:
            if set(datos) == {"modo"} and datos["modo"] in ("manual", "automatico"):
                modo = datos["modo"]
                if modo == "manual" and modo != self._modo:
                    deseados = estados.copy()
                    bloqueos.clear()
            elif set(datos) == {"limite_w"} and type(datos["limite_w"]) is int and 1 <= datos["limite_w"] <= 100000:
                limite = datos["limite_w"]
            elif (set(datos) == {"equipo_id", "encendido"} and isinstance(datos["equipo_id"], str)
                  and datos["equipo_id"] in estados and type(datos["encendido"]) is bool):
                equipo = datos["equipo_id"]
                deseados[equipo] = datos["encendido"]
                if modo == "manual" or not deseados[equipo] or self.prioridades[equipo][1]:
                    estados[equipo] = deseados[equipo]
                    if modo == "manual":
                        bloqueos.pop(equipo, None)
                elif not estados[equipo] and not self._deseados[equipo]:
                    # Primera solicitud. Si hubo un corte reciente, conserva su espera.
                    estados[equipo] = evaluacion >= bloqueos.get(equipo, 0)
            else:
                return 400, {"error": "Comando de carga, límite o modo inválido."}

        def calcular(cargas):
            return self.calcular(self._entrada["medicion"], self._instante, cargas, limite)

        previo = calcular(estados)
        if (modo == "manual" and equipo is not None and estados[equipo] and not anterior[equipo]
                and previo["consumo_w"] > limite):
            return 409, {**self._snapshot, "error": "El encendido superaría el límite de potencia.",
                         "potencia_proyectada_w": previo["consumo_w"], "limite_w": limite}

        acciones, imposibles = [], []
        m = previo
        if modo == "automatico":
            estados, m, acciones, imposibles = evaluar_cargas(
                estados, deseados, bloqueos, calcular, evaluacion, self._proxima_reposicion,
                reponer=muestra is not None, prioridades=self.prioridades,
            )
            if equipo is not None and self.prioridades[equipo][1] and estados[equipo] and not anterior[equipo] and imposibles:
                return 409, {**self._snapshot, "error": "No se puede encender la carga crítica con las restricciones actuales."}
        aplicado = self.reloj()
        proxima_reposicion = self._proxima_reposicion
        for accion in acciones:
            id_equipo = accion["equipo_id"]
            if accion["accion"] == "desconectar":
                bloqueos[id_equipo] = aplicado + ESPERA_REPOSICION_S
                if not anterior[id_equipo]:
                    accion["accion"] = "posponer"
            else:
                bloqueos.pop(id_equipo, None)
                proxima_reposicion = aplicado + ENTRE_REPOSICIONES_S
        self.control.confirmar(limite, estados, {"modo": modo, "deseados": deseados})
        self._modo, self._deseados, self._bloqueos = modo, deseados, bloqueos
        cambio_imposibles = imposibles != self._imposibles
        self._proxima_reposicion, self._imposibles = proxima_reposicion, imposibles
        self._estado_confirmado = (estados, limite, modo, deseados, bloqueos, imposibles)
        fin = self.reloj()
        self._decorar(m, modo, deseados, bloqueos, imposibles, fin)
        lectura = {**self._entrada, "medicion": m}
        if configuracion or acciones or cambio_imposibles:
            lectura["timestamp"] = datetime.now(timezone.utc).isoformat()
        if acciones or cambio_imposibles or configuracion:
            evento = {
                "timestamp": datetime.now(timezone.utc).isoformat(), "origen": "comando" if configuracion else "muestra",
                "modo": modo, "acciones": acciones, "imposibles": imposibles,
                "solicitud": datos,
                "antes_w": previo["consumo_w"], "despues_w": m["consumo_w"],
                "antes_v": previo["tension_v"], "despues_v": m["tension_v"],
                "limite_w": limite,
                "evaluacion_ms": round((aplicado - evaluacion) * 1000, 3),
                "aplicacion_ms": round((fin - aplicado) * 1000, 3),
                "respuesta_ms": round((self.reloj() - inicio) * 1000, 3),
            }
            self._eventos.appendleft(evento)
        self._snapshot = {"lectura": lectura, "eventos": tuple(self._eventos)}
        if configuracion or acciones or cambio_imposibles:
            self._encolar_publicacion(lectura, True)
            log.info("%s decisión de control: %s", self.casa_id, evento)
        return 200, self._snapshot

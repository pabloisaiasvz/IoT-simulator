"""Puente entre los puertos serie virtuales de Proteus y MQTT.

El firmware de los Arduinos entrega una línea JSON por serie. Este proceso:

1. lee COM9 y COM11 (configurables),
2. reemplaza el ID genérico por CASA_01/CASA_02,
3. completa el esquema usado por el dashboard,
4. limita los envíos a un intervalo configurable, y
5. publica telemetría y alertas en MQTT.

Firestore sigue siendo responsabilidad de ``subscriber_firebase.py``.
"""

from __future__ import annotations

import json
import logging
import math
import os
import random
import ssl
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone

import paho.mqtt.client as mqtt
import serial
from dotenv import load_dotenv

load_dotenv()

VERSION = "proteus-bridge-1.0"


def iso_now() -> str:
    return datetime.now(timezone.utc).isoformat()


@dataclass(frozen=True)
class DispositivoSerie:
    puerto: str
    casa_id: str
    nombre: str


def parsear_dispositivos(valor: str) -> tuple[DispositivoSerie, ...]:
    """Interpreta ``COM9:CASA_01:Nombre,COM11:CASA_02:Nombre``."""
    dispositivos: list[DispositivoSerie] = []
    puertos: set[str] = set()
    ids: set[str] = set()

    for entrada in valor.split(","):
        entrada = entrada.strip()
        if not entrada:
            continue
        partes = [parte.strip() for parte in entrada.split(":", 2)]
        if len(partes) != 3 or not all(partes):
            raise ValueError(
                "PROTEUS_DISPOSITIVOS debe usar PUERTO:CASA_ID:NOMBRE separados por coma"
            )
        puerto, casa_id, nombre = partes
        casa_id = casa_id.upper()
        if puerto.upper() in puertos:
            raise ValueError(f"Puerto duplicado en PROTEUS_DISPOSITIVOS: {puerto}")
        if casa_id in ids:
            raise ValueError(f"Casa duplicada en PROTEUS_DISPOSITIVOS: {casa_id}")
        puertos.add(puerto.upper())
        ids.add(casa_id)
        dispositivos.append(DispositivoSerie(puerto, casa_id, nombre))

    if not dispositivos:
        raise ValueError("PROTEUS_DISPOSITIVOS no contiene ningún dispositivo")
    return tuple(dispositivos)


@dataclass
class Config:
    host: str = os.getenv(
        "MQTT_HOST", "aec31a90bbda48f3b180689b08b9e33b.s1.eu.hivemq.cloud"
    )
    port: int = int(os.getenv("MQTT_PORT", "8883"))
    user: str = os.getenv("MQTT_USER", "pablo")
    password: str = os.getenv("MQTT_PASSWORD", "Test1234")
    tls: bool = os.getenv("MQTT_TLS", "True").lower() == "true"
    ca_cert: str = os.getenv("MQTT_CA_CERT", "")
    client_cert: str = os.getenv("MQTT_CLIENT_CERT", "")
    client_key: str = os.getenv("MQTT_CLIENT_KEY", "")

    baud: int = int(os.getenv("PROTEUS_BAUD", "9600"))
    intervalo_s: float = float(os.getenv("PROTEUS_INTERVALO_S", "5"))
    alerta_repetir_s: float = float(os.getenv("PROTEUS_ALERTA_REPETIR_S", "60"))
    reintento_s: float = float(os.getenv("PROTEUS_REINTENTO_S", "3"))
    dispositivos: tuple[DispositivoSerie, ...] = field(
        default_factory=lambda: parsear_dispositivos(
            os.getenv(
                "PROTEUS_DISPOSITIVOS",
                "COM9:CASA_01:Casa Proteus 1,COM11:CASA_02:Casa Proteus 2",
            )
        )
    )


CFG = Config()

logging.basicConfig(
    level=getattr(logging, os.getenv("LOG_LEVEL", "INFO").upper(), logging.INFO),
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("bridge_proteus")


def _numero(valor, campo: str) -> float:
    if isinstance(valor, bool) or not isinstance(valor, (int, float)):
        raise ValueError(f"medicion.{campo} debe ser numérico")
    numero = float(valor)
    if not math.isfinite(numero):
        raise ValueError(f"medicion.{campo} no es finito")
    return numero


def normalizar_payload(
    original: dict,
    dispositivo: DispositivoSerie,
    seq: int,
    intervalo_s: float,
    timestamp: str | None = None,
) -> dict:
    """Convierte el JSON mínimo del Arduino al esquema común del sistema."""
    if not isinstance(original, dict) or not isinstance(original.get("medicion"), dict):
        raise ValueError("el JSON debe contener un objeto medicion")

    entrada = original["medicion"]
    tension = _numero(entrada.get("tension_v"), "tension_v")
    corriente = _numero(entrada.get("corriente_a"), "corriente_a")
    consumo = _numero(entrada.get("consumo_w"), "consumo_w")
    fp = _numero(entrada.get("factor_potencia"), "factor_potencia")

    medicion = {
        "tension_v": round(tension, 2),
        "corriente_a": round(corriente, 3),
        "consumo_w": round(consumo, 2),
        "factor_potencia": round(fp, 3),
    }
    if fp > 0:
        aparente = consumo / fp
        medicion["potencia_aparente_va"] = round(aparente, 2)
        medicion["potencia_reactiva_var"] = round(
            math.sqrt(max(0.0, aparente * aparente - consumo * consumo)), 2
        )
    if "frecuencia_hz" in entrada:
        medicion["frecuencia_hz"] = round(
            _numero(entrada["frecuencia_hz"], "frecuencia_hz"), 2
        )

    return {
        "casa_id": dispositivo.casa_id,
        "nombre": dispositivo.nombre,
        "timestamp": timestamp or iso_now(),
        "seq": seq,
        "intervalo_s": intervalo_s,
        "version": VERSION,
        "fuente": "proteus_serial",
        "puerto": dispositivo.puerto,
        "medicion": medicion,
        "alertas_firmware": original.get("alertas", {}),
    }


def crear_alertas(original: dict, payload: dict) -> list[dict]:
    """Traduce las banderas del firmware y aplica los mismos umbrales."""
    m = payload["medicion"]
    flags = original.get("alertas") if isinstance(original.get("alertas"), dict) else {}
    alertas: list[dict] = []

    if flags.get("pico_consumo") is True or m["consumo_w"] > 4500:
        alertas.append({
            "tipo": "PICO_CONSUMO",
            "severidad": "ALTA" if m["consumo_w"] > 5850 else "MEDIA",
            "descripcion": f"Consumo {m['consumo_w']}W sobre máximo (4500W)",
            "valor": m["consumo_w"],
            "fuente": "proteus_serial",
        })

    if flags.get("sobrecorriente") is True or m["corriente_a"] > 18:
        alertas.append({
            "tipo": "SOBRECORRIENTE",
            "severidad": "ALTA",
            "descripcion": f"Corriente {m['corriente_a']}A sobre máximo (18A)",
            "valor": m["corriente_a"],
            "fuente": "proteus_serial",
        })

    tension_critica = flags.get("tension_critica") is True
    if tension_critica or m["tension_v"] < 198 or m["tension_v"] > 242:
        baja = m["tension_v"] < 198
        alertas.append({
            "tipo": "BAJA_TENSION" if baja else "SOBRETENSION",
            "severidad": "ALTA" if m["tension_v"] < 185 or m["tension_v"] > 255 else "MEDIA",
            "descripcion": (
                f"Tensión {m['tension_v']}V "
                f"{'bajo mínimo (198V)' if baja else 'sobre máximo (242V)'}"
            ),
            "valor": m["tension_v"],
            "fuente": "proteus_serial",
        })

    if m["factor_potencia"] < 0.75:
        alertas.append({
            "tipo": "FACTOR_POTENCIA_BAJO",
            "severidad": "BAJA",
            "descripcion": f"FP {m['factor_potencia']} bajo mínimo (0.75)",
            "valor": m["factor_potencia"],
            "fuente": "proteus_serial",
        })

    return alertas


def filtrar_alertas_repetidas(
    alertas: list[dict],
    activas_anteriores: set[str],
    ultimo_envio: dict[str, float],
    ahora: float,
    repetir_s: float,
) -> tuple[list[dict], set[str], dict[str, float]]:
    """Emite al aparecer una alerta y luego, como máximo, cada N segundos."""
    tipos_actuales = {a["tipo"] for a in alertas}
    nuevos_ultimos = {k: v for k, v in ultimo_envio.items() if k in tipos_actuales}
    publicables = []
    for alerta in alertas:
        tipo = alerta["tipo"]
        if tipo not in activas_anteriores or ahora - ultimo_envio.get(tipo, float("-inf")) >= repetir_s:
            publicables.append(alerta)
            nuevos_ultimos[tipo] = ahora
    return publicables, tipos_actuales, nuevos_ultimos


def crear_cliente_mqtt(client_id: str) -> mqtt.Client:
    if hasattr(mqtt, "CallbackAPIVersion"):
        return mqtt.Client(
            mqtt.CallbackAPIVersion.VERSION1,
            client_id=client_id,
            protocol=mqtt.MQTTv311,
        )
    return mqtt.Client(client_id=client_id, protocol=mqtt.MQTTv311)


class PublicadorMQTT:
    def __init__(self, cfg: Config):
        self.cfg = cfg
        self.conectado = threading.Event()
        self.cliente = crear_cliente_mqtt(f"proteus_{random.randint(1000, 9999)}")
        if cfg.user:
            self.cliente.username_pw_set(cfg.user, cfg.password)
        if cfg.tls:
            tls_kwargs = {"tls_version": ssl.PROTOCOL_TLS}
            if cfg.ca_cert:
                tls_kwargs["ca_certs"] = cfg.ca_cert
            if cfg.client_cert and cfg.client_key:
                tls_kwargs["certfile"] = cfg.client_cert
                tls_kwargs["keyfile"] = cfg.client_key
            self.cliente.tls_set(**tls_kwargs)
        self.cliente.reconnect_delay_set(min_delay=1, max_delay=30)
        self.cliente.on_connect = self._on_connect
        self.cliente.on_disconnect = self._on_disconnect

    def _on_connect(self, client, userdata, flags, rc):
        if rc == 0:
            self.conectado.set()
            log.info("MQTT conectado a %s:%s", self.cfg.host, self.cfg.port)
        else:
            log.error("MQTT rechazó la conexión (rc=%s)", rc)

    def _on_disconnect(self, client, userdata, rc):
        self.conectado.clear()
        if rc:
            log.warning("MQTT desconectado (rc=%s); paho reintentará", rc)

    def iniciar(self):
        self.cliente.connect_async(self.cfg.host, self.cfg.port, keepalive=60)
        self.cliente.loop_start()
        if not self.conectado.wait(15):
            log.warning("MQTT todavía no conectó; las lecturas se omitirán hasta que vuelva")

    def publicar_lectura(self, payload: dict, alertas: list[dict]) -> bool:
        if not self.conectado.is_set():
            return False

        telemetria = {**payload, "enviado_ts": iso_now()}
        topic_base = f"iot/casas/{payload['casa_id']}"
        resultado = self.cliente.publish(
            f"{topic_base}/telemetria",
            json.dumps(telemetria, ensure_ascii=False),
            qos=1,
        )
        if resultado.rc != mqtt.MQTT_ERR_SUCCESS:
            log.warning("No se pudo publicar %s (rc=%s)", payload["casa_id"], resultado.rc)
            return False

        for alerta in alertas:
            mensaje = {
                "casa_id": payload["casa_id"],
                "nombre": payload["nombre"],
                "timestamp": payload["timestamp"],
                "fuente": "proteus_serial",
                "alerta": alerta,
            }
            self.cliente.publish(
                f"{topic_base}/alertas",
                json.dumps(mensaje, ensure_ascii=False),
                qos=2,
            )
        return True

    def detener(self):
        self.cliente.disconnect()
        self.cliente.loop_stop()


class LectorSerie(threading.Thread):
    def __init__(
        self,
        dispositivo: DispositivoSerie,
        cfg: Config,
        publicador: PublicadorMQTT,
        detener: threading.Event,
    ):
        super().__init__(name=f"Serie-{dispositivo.casa_id}", daemon=True)
        self.dispositivo = dispositivo
        self.cfg = cfg
        self.publicador = publicador
        self.detener_evento = detener
        self._seq = 0
        self._ultimo_envio = float("-inf")
        self._alertas_activas: set[str] = set()
        self._ultimo_alerta: dict[str, float] = {}

    def run(self):
        while not self.detener_evento.is_set():
            try:
                with serial.Serial(
                    self.dispositivo.puerto,
                    self.cfg.baud,
                    timeout=2,
                ) as puerto:
                    puerto.reset_input_buffer()
                    log.info(
                        "%s abierto a %s baud → %s",
                        self.dispositivo.puerto,
                        self.cfg.baud,
                        self.dispositivo.casa_id,
                    )
                    self._leer(puerto)
            except serial.SerialException as exc:
                if not self.detener_evento.is_set():
                    log.warning(
                        "%s no disponible: %s; reintento en %.1fs",
                        self.dispositivo.puerto,
                        exc,
                        self.cfg.reintento_s,
                    )
                    self.detener_evento.wait(self.cfg.reintento_s)

    def _leer(self, puerto):
        while not self.detener_evento.is_set():
            linea = puerto.readline()
            if not linea:
                continue
            try:
                original = json.loads(linea.decode("utf-8", errors="strict"))
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                log.warning("%s envió una línea inválida: %s", self.dispositivo.puerto, exc)
                continue

            ahora = time.monotonic()
            if ahora - self._ultimo_envio < self.cfg.intervalo_s:
                continue

            siguiente_seq = self._seq + 1
            try:
                payload = normalizar_payload(
                    original,
                    self.dispositivo,
                    siguiente_seq,
                    self.cfg.intervalo_s,
                )
                alertas = crear_alertas(original, payload)
                alertas_publicables, activas, ultimos = filtrar_alertas_repetidas(
                    alertas,
                    self._alertas_activas,
                    self._ultimo_alerta,
                    ahora,
                    self.cfg.alerta_repetir_s,
                )
            except (TypeError, ValueError) as exc:
                log.warning("%s envió datos incompatibles: %s", self.dispositivo.puerto, exc)
                continue

            if self.publicador.publicar_lectura(payload, alertas_publicables):
                self._seq = siguiente_seq
                self._ultimo_envio = ahora
                self._alertas_activas = activas
                self._ultimo_alerta = ultimos
                m = payload["medicion"]
                log.info(
                    "[%s/%s] %.1fV | %.3fA | %.1fW | FP=%.2f%s",
                    self.dispositivo.casa_id,
                    self.dispositivo.puerto,
                    m["tension_v"],
                    m["corriente_a"],
                    m["consumo_w"],
                    m["factor_potencia"],
                    f" | {len(alertas_publicables)} alerta(s) publicada(s)" if alertas_publicables else "",
                )


def main():
    if CFG.intervalo_s <= 0:
        raise ValueError("PROTEUS_INTERVALO_S debe ser mayor que cero")
    if CFG.baud <= 0:
        raise ValueError("PROTEUS_BAUD debe ser mayor que cero")

    log.info("Puente Proteus → MQTT %s", VERSION)
    for d in CFG.dispositivos:
        log.info("Configurado: %s → %s (%s)", d.puerto, d.casa_id, d.nombre)

    detener = threading.Event()
    publicador = PublicadorMQTT(CFG)
    publicador.iniciar()

    hilos = [LectorSerie(d, CFG, publicador, detener) for d in CFG.dispositivos]
    for hilo in hilos:
        hilo.start()

    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        log.info("Deteniendo puente Proteus…")
    finally:
        detener.set()
        for hilo in hilos:
            hilo.join(timeout=3)
        publicador.detener()
        log.info("Puente Proteus detenido")


if __name__ == "__main__":
    main()

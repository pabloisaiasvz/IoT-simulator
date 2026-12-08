"""
Simulador IoT v2 — Medidor de consumo eléctrico
================================================
Mejoras sobre v1:
  ✓ Reconexión automática con backoff exponencial
  ✓ Cola offline: guarda mediciones si el broker cae
  ✓ Curva horaria de consumo realista (día/noche/pico)
  ✓ Correlación entre casas (baja tensión afecta a toda la red)
  ✓ Métricas globales y health check por heartbeat
  ✓ Config por .env (sin tocar el código)
  ✓ Autenticación usuario/contraseña y TLS opcional
  ✓ Metadatos para medir latencia (seq, enviado_ts, reenviado_offline)
  ✓ Fallas simuladas de dispositivos (quedan "mudos" → offline en el dashboard)
  ✓ Last Will (LWT): si el proceso muere, el broker publica SIMULADOR_DESCONECTADO

Instalación:
    pip install paho-mqtt python-dotenv

Uso:
    cp .env.example .env   # configurar broker y umbrales
    python simulador_iot_v2.py

Topics MQTT:
    iot/casas/{id}/telemetria   → medición cada N segundos
    iot/casas/{id}/alertas      → anomalías (QoS 2)
    iot/casas/status            → heartbeat global cada 30s
    iot/casas/metricas          → estadísticas del simulador
"""

import json
import math
import os
import queue
import random
import sqlite3
import ssl
import threading
import time
import logging
import logging.handlers
from collections import defaultdict
from dataclasses import dataclass, field, asdict
from datetime import datetime, timezone
from pathlib import Path

import paho.mqtt.client as mqtt
from dotenv import load_dotenv
from control_cargas import EstadoCargas, crear_servidor_control
from control_automatico import ControlAutomatico
from telegram_bot import TelegramBot

load_dotenv()


# ══════════════════════════════════════════════════════════════
# CONFIGURACIÓN — leída del .env con fallbacks razonables
# ══════════════════════════════════════════════════════════════
def parsear_ids_casas(valor: str) -> frozenset[int]:
    """Convierte ``1,2,5`` en IDs numéricos de casas a excluir."""
    ids: set[int] = set()
    for item in valor.split(","):
        item = item.strip()
        if not item:
            continue
        casa_id = int(item)
        if casa_id < 1:
            raise ValueError("Los IDs de CASA deben ser enteros positivos")
        ids.add(casa_id)
    return frozenset(ids)


def parametro_tension(nombre, valor, minimo, maximo):
    numero = float(os.getenv(nombre, str(valor)))
    if not minimo <= numero <= maximo:
        raise ValueError(f"{nombre} debe estar entre {minimo} y {maximo}")
    return numero


@dataclass
class Config:
    # Broker
    host = os.getenv("MQTT_HOST", "aec31a90bbda48f3b180689b08b9e33b.s1.eu.hivemq.cloud")
    port = int(os.getenv("MQTT_PORT", "8883"))
    user = os.getenv("MQTT_USER", "pablo")
    password = os.getenv("MQTT_PASSWORD", "Test1234")
    tls = os.getenv("MQTT_TLS", "True").lower() == "true"
    ca_cert:           str   = os.getenv("MQTT_CA_CERT", "")
    client_cert:       str   = os.getenv("MQTT_CLIENT_CERT", "")
    client_key:        str   = os.getenv("MQTT_CLIENT_KEY", "")

    # Simulación
    cantidad_casas:    int   = int(os.getenv("CANTIDAD_CASAS", "10"))
    intervalo_s:       int   = int(os.getenv("INTERVALO_SEGUNDOS", "5"))
    cola_max:          int   = int(os.getenv("COLA_MAX", "500"))
    demo_tension:      bool  = os.getenv("DEMO_TENSION", "false").lower() == "true"
    casas_excluidas: frozenset[int] = field(
        default_factory=lambda: parsear_ids_casas(os.getenv("CASAS_EXCLUIDAS", ""))
    )

    # Fallas simuladas: probabilidad por ciclo y por casa de quedarse sin
    # enviar datos durante FALLA_MIN_S–FALLA_MAX_S segundos (0 = desactivado)
    prob_falla:        float = float(os.getenv("PROB_FALLA_DISPOSITIVO", "0.002"))
    falla_min_s:       float = float(os.getenv("FALLA_MIN_S", "20"))
    falla_max_s:       float = float(os.getenv("FALLA_MAX_S", "120"))

    # Umbrales de anomalías
    tension_min:       float = float(os.getenv("TENSION_MIN", "195"))
    tension_max:       float = float(os.getenv("TENSION_MAX", "245"))
    consumo_max:       float = float(os.getenv("CONSUMO_MAX", "4500"))
    fp_min:            float = float(os.getenv("FACTOR_POTENCIA_MIN", "0.75"))

    # Logs
    log_level:         str   = os.getenv("LOG_LEVEL", "INFO")
    log_file:          str   = os.getenv("LOG_FILE", "simulador_iot.log")

    # Telegram
    telegram_bot_token: str  = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
    telegram_chat_id:   str  = os.getenv("TELEGRAM_CHAT_ID", "").strip()
    telegram_cooldown_s: float = float(os.getenv("TELEGRAM_COOLDOWN_S", "60"))


CFG = Config()

VERSION = "2.2"


def iso_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def crear_cliente_mqtt(client_id: str) -> mqtt.Client:
    """paho-mqtt 2.x exige callback_api_version; con VERSION1 los callbacks
    mantienen la firma de 1.x, así el código funciona con ambas versiones."""
    if hasattr(mqtt, "CallbackAPIVersion"):
        return mqtt.Client(mqtt.CallbackAPIVersion.VERSION1, client_id=client_id, protocol=mqtt.MQTTv311)
    return mqtt.Client(client_id=client_id, protocol=mqtt.MQTTv311)


# ══════════════════════════════════════════════════════════════
# LOGGING — rotación de archivo + consola coloreada
# ══════════════════════════════════════════════════════════════
class ColorFormatter(logging.Formatter):
    _COLORES = {
        logging.DEBUG:   "\033[36m",
        logging.INFO:    "\033[32m",
        logging.WARNING: "\033[33m",
        logging.ERROR:   "\033[31m",
    }
    _RESET = "\033[0m"

    def format(self, record):
        color = self._COLORES.get(record.levelno, "")
        record.levelname = f"{color}{record.levelname:7}{self._RESET}"
        return super().format(record)


def setup_logging():
    fmt = "%(asctime)s [%(threadName)-12s] %(levelname)s %(message)s"
    datefmt = "%H:%M:%S"

    root = logging.getLogger()
    root.setLevel(getattr(logging, CFG.log_level.upper(), logging.INFO))

    # Consola con colores
    ch = logging.StreamHandler()
    ch.setFormatter(ColorFormatter(fmt, datefmt))
    root.addHandler(ch)

    # Archivo con rotación (5 MB × 3 backups). LOG_FILE vacío lo desactiva.
    if CFG.log_file:
        fh = logging.handlers.RotatingFileHandler(
            CFG.log_file, maxBytes=5 * 1024 * 1024, backupCount=3, encoding="utf-8"
        )
        fh.setFormatter(logging.Formatter(fmt, datefmt))
        root.addHandler(fh)

    return logging.getLogger(__name__)


log = setup_logging()


# ══════════════════════════════════════════════════════════════
# MÉTRICAS GLOBALES — thread-safe con lock
# ══════════════════════════════════════════════════════════════
@dataclass
class Metricas:
    mensajes_enviados:    int = 0
    alertas_enviadas:     int = 0
    mensajes_en_cola:     int = 0
    mensajes_perdidos:    int = 0
    reconexiones:         int = 0
    inicio:               float = field(default_factory=time.time)
    alertas_por_tipo:     dict  = field(default_factory=lambda: defaultdict(int))
    _lock:                object = field(default_factory=threading.Lock, repr=False)

    def incr(self, campo: str, n: int = 1):
        with self._lock:
            setattr(self, campo, getattr(self, campo) + n)

    def incr_alerta(self, tipo: str):
        with self._lock:
            self.alertas_por_tipo[tipo] += 1
            self.alertas_enviadas += 1

    def snapshot(self) -> dict:
        with self._lock:
            uptime = int(time.time() - self.inicio)
            return {
                "mensajes_enviados":  self.mensajes_enviados,
                "alertas_enviadas":   self.alertas_enviadas,
                "mensajes_en_cola":   self.mensajes_en_cola,
                "mensajes_perdidos":  self.mensajes_perdidos,
                "reconexiones":       self.reconexiones,
                "alertas_por_tipo":   dict(self.alertas_por_tipo),
                "uptime_segundos":    uptime,
                "msg_por_minuto":     round(self.mensajes_enviados / max(uptime / 60, 1), 1),
            }


METRICAS = Metricas()


# ══════════════════════════════════════════════════════════════
# ESTADO COMPARTIDO DE RED — correlación entre casas
# ══════════════════════════════════════════════════════════════
@dataclass
class EstadoRed:
    """
    Modela el estado global de la red eléctrica del barrio.
    Cuando hay un evento de red (baja tensión sistémica, corte de
    frecuencia), afecta a TODAS las casas simultáneamente, como
    pasa en la realidad.
    """
    evento_activo:    str   = ""   # "" / "baja_tension" / "sobretension" / "frecuencia"
    delta_tension:    float = 0.0  # Desvío de tensión aplicado globalmente (V)
    delta_frecuencia: float = 0.0  # Desvío de frecuencia global (Hz)
    fin_evento:       float = 0.0  # timestamp de cuándo termina el evento
    _inicio_demo:     float = field(default_factory=time.monotonic, init=False, repr=False)
    _lock:            object = field(default_factory=threading.Lock, repr=False)

    def tick(self):
        """Llamado cada intervalo para decidir si inicia/termina un evento de red."""
        with self._lock:
            if CFG.demo_tension:
                fases = (("", 0.0), ("baja_tension", -32.0), ("sobretension", 34.0))
                indice = int((time.monotonic() - self._inicio_demo) // 30) % len(fases)
                self.evento_activo, self.delta_tension = fases[indice]
                self.delta_frecuencia = 0.0
                return

            ahora = time.time()

            # Terminar evento activo
            if self.evento_activo and ahora > self.fin_evento:
                log.info(f"[Red] Evento de red terminado: {self.evento_activo}")
                self.evento_activo = ""
                self.delta_tension = 0.0
                self.delta_frecuencia = 0.0

            # 1% de chance por ciclo de un nuevo evento de red (si no hay uno activo)
            if not self.evento_activo and random.random() < 0.01:
                tipo = random.choice(["baja_tension", "sobretension", "frecuencia"])
                duracion = random.uniform(10, 45)  # segundos
                self.evento_activo = tipo
                self.fin_evento = ahora + duracion

                if tipo == "baja_tension":
                    self.delta_tension = random.uniform(-35, -20)
                elif tipo == "sobretension":
                    self.delta_tension = random.uniform(20, 40)
                elif tipo == "frecuencia":
                    self.delta_frecuencia = random.choice([
                        random.uniform(-3, -1.6),
                        random.uniform(1.6, 3)
                    ])

                log.warning(
                    f"[Red] ⚡ EVENTO DE RED: {tipo} por {duracion:.0f}s "
                    f"(Δtensión={self.delta_tension:+.1f}V, Δfreq={self.delta_frecuencia:+.2f}Hz)"
                )

    def lectura(self) -> tuple[float, float, str]:
        with self._lock:
            return self.delta_tension, self.delta_frecuencia, self.evento_activo


RED = EstadoRed()


# ══════════════════════════════════════════════════════════════
# PERFILES DE CASAS
# ══════════════════════════════════════════════════════════════
PERFILES = [
    {"nombre": "Casa familiar grande",     "base_w": 1800, "variacion": 600,  "tension_base": 220, "tipo": "residencial"},
    {"nombre": "Departamento pequeño",     "base_w":  600, "variacion": 200,  "tension_base": 218, "tipo": "residencial"},
    {"nombre": "Local comercial",          "base_w": 3200, "variacion": 900,  "tension_base": 221, "tipo": "comercial"},
    {"nombre": "Casa con paneles solares", "base_w":  900, "variacion": 400,  "tension_base": 222, "tipo": "residencial"},
    {"nombre": "Taller mecánico",          "base_w": 4000, "variacion": 1200, "tension_base": 219, "tipo": "industrial"},
    {"nombre": "Familia numerosa",         "base_w": 2200, "variacion": 700,  "tension_base": 220, "tipo": "residencial"},
    {"nombre": "Casa de fin de semana",    "base_w":  200, "variacion": 100,  "tension_base": 217, "tipo": "residencial"},
    {"nombre": "Edificio de oficinas",     "base_w": 5000, "variacion": 1500, "tension_base": 223, "tipo": "comercial"},
    {"nombre": "Estudio / Home office",    "base_w": 1100, "variacion": 300,  "tension_base": 220, "tipo": "residencial"},
    {"nombre": "Local gastronómico",       "base_w": 3800, "variacion": 1000, "tension_base": 221, "tipo": "comercial"},
]


def casas_habilitadas() -> list[tuple[int, dict]]:
    """Devuelve perfiles activos sin los IDs reservados a dispositivos externos."""
    limite = min(CFG.cantidad_casas, len(PERFILES))
    return [
        (casa_id, PERFILES[casa_id - 1])
        for casa_id in range(1, limite + 1)
        if casa_id not in CFG.casas_excluidas
    ]


# ══════════════════════════════════════════════════════════════
# CURVA HORARIA — consumo según hora del día
# ══════════════════════════════════════════════════════════════
def factor_horario(hora: float, tipo_perfil: str) -> float:
    """
    Devuelve un multiplicador de consumo (0.1 – 1.4) según la
    hora UTC actual y el tipo de perfil.

    Residencial: pico mañana (7-9h) y tarde-noche (18-22h).
    Comercial:   pico en horario laboral (9-18h), bajo de noche.
    Industrial:  relativamente plano con algo de pico diurno.
    """
    h = hora % 24

    if tipo_perfil == "residencial":
        # Curva con dos picos: mañana y noche
        manana = 0.7 * math.exp(-0.5 * ((h - 8)  / 1.5) ** 2)
        noche  = 1.0 * math.exp(-0.5 * ((h - 20) / 2.0) ** 2)
        base   = 0.15
        return round(base + manana + noche, 3)

    elif tipo_perfil == "comercial":
        # Campana centrada en mediodía laboral
        if 9 <= h <= 18:
            return round(0.6 + 0.4 * math.sin(math.pi * (h - 9) / 9), 3)
        elif h < 9:
            return 0.15
        else:
            return max(0.1, round(0.6 * math.exp(-0.3 * (h - 18)), 3))

    elif tipo_perfil == "industrial":
        # Relativamente plano en horario laboral, bajo de noche
        if 7 <= h <= 19:
            return round(0.75 + 0.15 * random.random(), 3)
        else:
            return round(0.25 + 0.1 * random.random(), 3)

    return 1.0


# ══════════════════════════════════════════════════════════════
# GENERADOR DE MEDICIONES
# ══════════════════════════════════════════════════════════════
@dataclass(frozen=True)
class EquipoSimulado:
    id: str
    nombre: str
    nominal_w: int
    modelo: str
    uso: float | None = None  # Fracción del ciclo que se escala por horario. None = continuo.
    inicio_manual: bool = False  # Encendido inicial para un equipo de uso intermitente.
    prioridad: int = 1  # Los valores más bajos se desconectan primero.
    critica: bool = False


EQUIPOS_POR_CASA = {
    3: (
        EquipoSimulado("aire", "Aire acondicionado", 1400, "motor", 0.90, inicio_manual=True, prioridad=2),
        EquipoSimulado("heladera", "Heladera", 150, "motor", prioridad=4, critica=True),
        EquipoSimulado("iluminacion", "Iluminación del local", 100, "regulada", prioridad=3),
        EquipoSimulado("horno", "Horno eléctrico", 3200, "resistiva", 0.15),
    ),
    4: (
        EquipoSimulado("heladera", "Heladera eficiente", 110, "motor", prioridad=5, critica=True),
        EquipoSimulado("luces", "Iluminación LED", 65, "regulada", 0.90, prioridad=4),
        EquipoSimulado("bomba", "Bomba de agua", 550, "motor", 0.40, prioridad=3),
        EquipoSimulado("termotanque", "Termotanque eléctrico", 2000, "resistiva", 0.45, prioridad=2),
        EquipoSimulado("anafe", "Anafe eléctrico", 2400, "resistiva", 0.24),
    ),
    5: (
        EquipoSimulado("luces", "Iluminación del taller", 240, "regulada", prioridad=5, critica=True),
        EquipoSimulado("extractor", "Extractor", 500, "motor", 0.75, prioridad=4),
        EquipoSimulado("compresor", "Compresor de aire", 2200, "motor", 0.61, prioridad=3),
        EquipoSimulado("elevador", "Elevador hidráulico", 1800, "motor", 0.25, prioridad=2),
        EquipoSimulado("soldadora", "Soldadora inverter", 2800, "regulada", 0.25),
    ),
    6: (
        EquipoSimulado("heladera", "Heladera familiar", 210, "motor", prioridad=5, critica=True),
        EquipoSimulado("luces", "Iluminación de la casa", 180, "regulada", 0.95, prioridad=4),
        EquipoSimulado("lavarropas", "Lavarropas", 750, "motor", 0.55, prioridad=3),
        EquipoSimulado("horno", "Horno eléctrico", 2800, "resistiva", 0.38),
        EquipoSimulado("termotanque", "Termotanque familiar", 2400, "resistiva", 0.35, prioridad=2),
    ),
    7: (
        EquipoSimulado("heladera", "Frigobar", 85, "motor", prioridad=5, critica=True),
        EquipoSimulado("luces", "Luces del quincho", 60, "regulada", 0.45, prioridad=4),
        EquipoSimulado("bomba", "Bomba de agua", 450, "motor", 0.18, prioridad=3),
        EquipoSimulado("anafe", "Anafe portátil", 2000, "resistiva", 0.10, prioridad=2),
        EquipoSimulado("calefactor", "Calefactor eléctrico", 2200, "resistiva", 0.10),
    ),
    8: (
        EquipoSimulado("luces", "Iluminación de oficinas", 650, "regulada", 1.0, prioridad=3),
        EquipoSimulado("puestos", "Puestos informáticos", 1800, "regulada", 0.95, prioridad=2),
        EquipoSimulado("climatizacion", "Climatización central", 3500, "motor", 0.85),
        EquipoSimulado("servidor", "Servidor de red", 480, "regulada", prioridad=4, critica=True),
    ),
    9: (
        EquipoSimulado("router", "Router y red", 25, "regulada", prioridad=5, critica=True),
        EquipoSimulado("pc", "Computadora y monitores", 400, "regulada", 0.95, prioridad=4),
        EquipoSimulado("luces", "Iluminación del estudio", 80, "regulada", 0.70, prioridad=3),
        EquipoSimulado("aire", "Aire acondicionado del estudio", 1500, "motor", 0.65, prioridad=2),
        EquipoSimulado("pava", "Pava eléctrica", 2600, "resistiva", 0.10),
    ),
    10: (
        EquipoSimulado("freezer", "Freezer comercial", 650, "motor", prioridad=5, critica=True),
        EquipoSimulado("extractor", "Extractor de cocina", 550, "motor", 0.95, prioridad=4),
        EquipoSimulado("horno", "Horno gastronómico", 3300, "resistiva", 0.62, prioridad=2),
        EquipoSimulado("cafetera", "Cafetera", 1500, "resistiva", 0.40),
        EquipoSimulado("luces", "Iluminación del salón", 250, "regulada", 0.95, prioridad=3),
    ),
}

EXPONENTE_POR_MODELO = {"resistiva": 2, "motor": 1, "regulada": 0}
TENSION_NOMINAL_V = 220.0


def configurar_lineas() -> dict[int, tuple[float, float]]:
    """Carga la resistencia y el umbral de baja tensión de cada línea simulada."""
    return {
        casa_id: (
            parametro_tension(f"CASA_{casa_id:02d}_RESISTENCIA_OHM", 1.5, 0, 5),
            parametro_tension(f"CASA_{casa_id:02d}_TENSION_BAJA_V", 195, 1, 245),
        )
        for casa_id in EQUIPOS_POR_CASA
        if casa_id not in CFG.casas_excluidas
    }


LINEAS_SIMULADAS = configurar_lineas()


def inicializar_control(casa_id: int, ruta) -> EstadoCargas | None:
    equipos = EQUIPOS_POR_CASA.get(casa_id)
    if equipos is None or casa_id in CFG.casas_excluidas:
        return None
    return EstadoCargas(ruta, f"CASA_{casa_id:02d}", {
        equipo.id: equipo.uso is None or equipo.inicio_manual for equipo in equipos
    })


def simular_equipos(casa_id: int, equipos: tuple[EquipoSimulado, ...], ahora: datetime,
                   factor_horario: float, tension_v: float, pico: bool, estados=None, *, redondear=True) -> list[dict]:
    """Simulación de uso y potencia respecto a 220 V, con un modelo por tipo de carga."""
    segundos = int(ahora.timestamp())
    relacion_tension = max(tension_v, 0) / TENSION_NOMINAL_V
    lecturas = []
    for indice, equipo in enumerate(equipos):
        # Ciclos desplazados para que los equipos de distintas casas no arranquen juntos.
        ciclo_s = 120 + 30 * indice
        fase = ((segundos + casa_id * 17 + indice * 31) % ciclo_s) / ciclo_s
        if estados is None:
            encendido = tension_v > 0 and (pico or equipo.uso is None or fase < equipo.uso * factor_horario)
        else:
            encendido = estados[equipo.id]
        consumo = 0
        if encendido:
            carga = 1.0
            if equipo.modelo != "resistiva" and not pico:
                carga = 0.85 + 0.15 * math.sin(2 * math.pi * fase)
            consumo = equipo.nominal_w * carga * relacion_tension ** EXPONENTE_POR_MODELO[equipo.modelo]
            if redondear:
                consumo = round(consumo)
        lecturas.append({
            "id": equipo.id,
            "nombre": equipo.nombre,
            "potencia_nominal_w": equipo.nominal_w,
            "encendido": encendido,
            "consumo_activo_w": consumo,
        })
    return lecturas


def resolver_tension(fuente_v, resistencia_ohm, fp, potencias_nominales):
    """Resuelve V + R · P(V)/(V · FP) = Vfuente para una muestra."""
    def potencias(v):
        # Por debajo de 160 V la carga regulada pierde regulación. El tramo
        # resistivo limita la demanda y mantiene acotada la corriente si V → 0.
        factores = {
            "regulada": min(1, v / 160) ** 2,
            "motor": v / TENSION_NOMINAL_V,
            "resistiva": (v / TENSION_NOMINAL_V) ** 2,
        }
        return [w * factores[modelo] for modelo, w in potencias_nominales]

    inferior, superior = 0.0, fuente_v
    if resistencia_ohm and any(w for _, w in potencias_nominales):
        for _ in range(36):
            v = (inferior + superior) / 2
            corriente = sum(potencias(v)) / (v * fp)
            if v + resistencia_ohm * corriente > fuente_v:
                superior = v
            else:
                inferior = v
        tension = (inferior + superior) / 2
    else:
        tension = fuente_v
    activos = potencias(tension)
    corriente = sum(activos) / (tension * fp)
    return tension, corriente, activos


def aplicar_potencia(medicion, consumo, corriente=None):
    consumo = round(consumo, 1)
    tension, fp = medicion["tension_v"], medicion["factor_potencia"]
    aparente = round(consumo / fp, 1) if fp > 0 else 0.0
    corriente_a = round(aparente / tension, 2) if tension > 0 else 0.0
    medicion.update(
        consumo_w=consumo,
        potencia_aparente_va=aparente,
        potencia_reactiva_var=round(math.sqrt(max(0, aparente**2 - consumo**2)), 1),
        corriente_a=corriente_a if corriente is None else round(corriente, 3),
    )


def aplicar_cargas(casa_id, medicion, instante, *, estados=None, pico=False):
    modelo = medicion.get("modelo_tension")
    inventario = EQUIPOS_POR_CASA[casa_id]
    equipos = simular_equipos(
        casa_id, inventario, instante, medicion["factor_horario"],
        TENSION_NOMINAL_V if modelo else medicion["tension_v"],
        pico=pico, estados=estados, redondear=modelo is None,
    )
    corriente = None
    if modelo:
        fuente = modelo["fuente_v"]
        tension, corriente, potencias = resolver_tension(
            fuente, modelo["resistencia_ohm"], medicion["factor_potencia"],
            [(equipo.modelo, lectura["consumo_activo_w"]) for equipo, lectura in zip(inventario, equipos)],
        )
        medicion["tension_v"] = round(tension, 2)
        medicion["modelo_tension"] = {**modelo, "caida_v": round(fuente - tension, 2)}
        for equipo, consumo in zip(equipos, potencias):
            equipo["consumo_activo_w"] = round(consumo)
    medicion["electrodomesticos"] = equipos
    aplicar_potencia(medicion, sum(e["consumo_activo_w"] for e in equipos), corriente)


def aplicar_estado_manual(casa_id, medicion, instante, estados, limite_w):
    aplicar_cargas(casa_id, medicion, instante, estados=estados)
    medicion["limite_w"] = limite_w


def generar_medicion(
    casa_id: int,
    perfil: dict,
    consumo_anterior: float,
    control: EstadoCargas | None = None,
    *,
    solo_entrada: bool = False,
) -> tuple[dict, float]:
    """
    Retorna (medicion_dict, nuevo_consumo_watts).
    Con inventario, el consumo se deriva de los equipos. Para el resto se
    usa el perfil agregado con curva horaria y suavizado.
    """
    ahora = datetime.now(timezone.utc)
    hora_utc = ahora.hour + ahora.minute / 60.0

    # ── 1. Uso según hora y perfil ───────────────────────────
    fh = factor_horario(hora_utc, perfil["tipo"])
    equipos = EQUIPOS_POR_CASA.get(casa_id)
    if equipos is None:
        consumo_objetivo = perfil["base_w"] * fh + random.uniform(
            -perfil["variacion"] * 0.5, perfil["variacion"] * 0.5
        )
        # Suavizado exponencial: inercia del 70% para evitar saltos
        alpha = 0.30
        consumo = max(10.0, alpha * consumo_objetivo + (1 - alpha) * consumo_anterior)

    # ── 2. Tensión y frecuencia base ─────────────────────────
    tension    = perfil["tension_base"] + random.gauss(0, 1.5)
    frecuencia = 50.0 + random.gauss(0, 0.1)

    # ── 3. Aplicar estado global de la red ───────────────────
    delta_t, delta_f, evento_red = RED.lectura()
    tension = round(tension + delta_t, 1)
    frecuencia = round(frecuencia + delta_f, 2)

    # ── 4. Factor de potencia ─────────────────────────────────
    factor_potencia = round(random.uniform(0.87, 0.99), 3)

    # ── 5. Anomalía individual (independiente de la red) ──────
    tipo_anomalia = None
    if random.random() < 0.04:
        tipo_anomalia = random.choice(["pico_consumo", "factor_potencia_bajo"])
        if (control is not None or solo_entrada) and tipo_anomalia == "pico_consumo":
            tipo_anomalia = None
        if tipo_anomalia == "pico_consumo" and equipos is None:
            consumo = random.uniform(CFG.consumo_max * 1.05, CFG.consumo_max * 1.5)
        elif tipo_anomalia == "factor_potencia_bajo":
            factor_potencia = round(random.uniform(0.45, 0.74), 3)

    medicion = {
        "casa_id":   f"CASA_{casa_id:02d}",
        "nombre":    perfil["nombre"],
        "fuente":    "simulador_python",
        "timestamp": ahora.isoformat(),
        "medicion": {
            "tension_v":            tension,
            "factor_potencia":      factor_potencia,
            "frecuencia_hz":        frecuencia,
            "factor_horario":       fh,
            "hora_utc":             round(hora_utc, 2),
        },
        "evento_red":        evento_red or None,
        "_anomalia_local":   tipo_anomalia,
    }
    m = medicion["medicion"]
    linea = LINEAS_SIMULADAS.get(casa_id)
    if linea is not None:
        resistencia_ohm, umbral_bajo_v = linea
        m["modelo_tension"] = {
            "fuente_v": round(TENSION_NOMINAL_V + delta_t, 2),
            "resistencia_ohm": resistencia_ohm,
            "umbral_bajo_v": umbral_bajo_v,
        }
    if solo_entrada:
        return medicion, consumo_anterior
    if control is not None:
        aplicar_estado_manual(casa_id, m, ahora, control.estados, control.limite_w)
    elif equipos is not None:
        aplicar_cargas(casa_id, m, ahora, pico=tipo_anomalia == "pico_consumo")
        if tipo_anomalia == "pico_consumo" and m["consumo_w"] <= CFG.consumo_max:
            medicion["_anomalia_local"] = None
    else:
        aplicar_potencia(m, consumo)
    return medicion, m["consumo_w"]


# ══════════════════════════════════════════════════════════════
# DETECTOR DE ANOMALÍAS
# ══════════════════════════════════════════════════════════════
def detectar_anomalias(medicion: dict) -> list[dict]:
    alertas = []
    m = medicion["medicion"]
    tension_min = m.get("modelo_tension", {}).get("umbral_bajo_v", CFG.tension_min)

    checks = [
        (m["tension_v"] < tension_min,
         "BAJA_TENSION",
         "ALTA" if m["tension_v"] < 185 else "MEDIA",
         f"Tensión {m['tension_v']}V bajo mínimo ({tension_min}V)",
         m["tension_v"]),

        (m["tension_v"] > CFG.tension_max,
         "SOBRETENSION",
         "ALTA" if m["tension_v"] > 255 else "MEDIA",
         f"Tensión {m['tension_v']}V sobre máximo ({CFG.tension_max}V)",
         m["tension_v"]),

        (m["consumo_w"] > CFG.consumo_max,
         "PICO_CONSUMO",
         "ALTA" if m["consumo_w"] > CFG.consumo_max * 1.3 else "MEDIA",
         f"Consumo {m['consumo_w']}W sobre máximo ({CFG.consumo_max}W)",
         m["consumo_w"]),

        (m["factor_potencia"] < CFG.fp_min,
         "FACTOR_POTENCIA_BAJO",
         "BAJA",
         f"FP {m['factor_potencia']} bajo mínimo ({CFG.fp_min})",
         m["factor_potencia"]),

        (not (48.5 <= m["frecuencia_hz"] <= 51.5),
         "FRECUENCIA_ANORMAL",
         "ALTA",
         f"Frecuencia {m['frecuencia_hz']}Hz fuera de rango (48.5-51.5Hz)",
         m["frecuencia_hz"]),
    ]

    for condicion, tipo, severidad, descripcion, valor in checks:
        if condicion:
            alertas.append({
                "tipo":       tipo,
                "severidad":  severidad,
                "descripcion":descripcion,
                "valor":      valor,
                "evento_red": medicion.get("evento_red"),
            })

    return alertas


# ══════════════════════════════════════════════════════════════
# GESTOR DE CONEXIÓN MQTT — reconexión con backoff exponencial
# ══════════════════════════════════════════════════════════════
class GestorMQTT:
    """
    Encapsula la conexión al broker. Si se cae, reintenta con
    backoff exponencial (1s → 2s → 4s → … → máx 60s).
    Mientras no hay conexión, los mensajes van a la cola offline.
    """
    MAX_BACKOFF   = 60
    KEEPALIVE     = 60

    def __init__(self, cfg: Config, cola_offline: "queue.Queue"):
        self.cfg          = cfg
        self.cola_offline = cola_offline
        self.conectado    = threading.Event()
        self._client      = None
        self._lock        = threading.Lock()
        self._backoff     = 1

        self._construir_cliente()

    def _construir_cliente(self):
        client_id = f"sim_iot_{random.randint(1000, 9999)}"
        c = crear_cliente_mqtt(client_id)

        # Last Will: si el proceso muere sin desconectarse, el broker
        # publica este mensaje (retained) para que el puente/dashboard lo sepan
        c.will_set(
            "iot/casas/status",
            payload=json.dumps({
                "evento":  "SIMULADOR_DESCONECTADO",
                "motivo":  "last_will",
                "version": VERSION,
            }),
            qos=1,
            retain=True,
        )

        if self.cfg.user:
            c.username_pw_set(self.cfg.user, self.cfg.password)

        if self.cfg.tls:
            tls_kwargs = {"tls_version": ssl.PROTOCOL_TLS}
            if self.cfg.ca_cert:
                tls_kwargs["ca_certs"] = self.cfg.ca_cert
            if self.cfg.client_cert and self.cfg.client_key:
                tls_kwargs["certfile"] = self.cfg.client_cert
                tls_kwargs["keyfile"]  = self.cfg.client_key
            c.tls_set(**tls_kwargs)

        c.on_connect    = self._on_connect
        c.on_disconnect = self._on_disconnect
        c.on_publish    = self._on_publish

        with self._lock:
            self._client = c

    def _on_connect(self, client, userdata, flags, rc):
        if rc == 0:
            log.info(f"✓ Conectado a {self.cfg.host}:{self.cfg.port}")
            self._backoff = 1
            self.conectado.set()
            METRICAS.incr("reconexiones")
            self._vaciar_cola_offline()
        else:
            msgs = {1:"protocolo", 2:"client_id", 3:"broker no disponible", 4:"credenciales", 5:"autorización"}
            log.error(f"✗ Broker rechazó conexión: {msgs.get(rc, rc)}")

    def _on_disconnect(self, client, userdata, rc):
        self.conectado.clear()
        if rc != 0:
            log.warning(f"Desconexión inesperada (rc={rc}). Reconectando…")
            threading.Thread(target=self._reconectar, daemon=True).start()

    def _on_publish(self, client, userdata, mid):
        METRICAS.incr("mensajes_enviados")

    def _reconectar(self):
        while not self.conectado.is_set():
            log.info(f"Reintentando conexión en {self._backoff}s…")
            time.sleep(self._backoff)
            self._backoff = min(self._backoff * 2, self.MAX_BACKOFF)
            try:
                with self._lock:
                    self._client.reconnect()
                break
            except Exception as e:
                log.warning(f"Reconexión fallida: {e}")

    def conectar(self):
        log.info(f"Conectando a {self.cfg.host}:{self.cfg.port}…")
        try:
            with self._lock:
                self._client.connect(self.cfg.host, self.cfg.port, keepalive=self.KEEPALIVE)
                self._client.loop_start()
        except Exception as e:
            log.error(f"Conexión inicial fallida: {e}")
            threading.Thread(target=self._reconectar, daemon=True).start()

    def publicar(self, topic: str, payload: dict, qos: int = 1, retain: bool = False):
        """Publica directo si hay conexión; si no, encola."""
        msg = {"topic": topic, "payload": payload, "qos": qos, "retain": retain}

        if self.conectado.is_set():
            self._publicar_raw(msg)
        else:
            msg["encolado"] = True
            try:
                self.cola_offline.put_nowait(msg)
                METRICAS.mensajes_en_cola = self.cola_offline.qsize()
            except queue.Full:
                METRICAS.incr("mensajes_perdidos")
                log.debug("Cola offline llena, mensaje descartado")

    def _publicar_raw(self, msg: dict):
        # enviado_ts se estampa en el momento real del publish (no al generar
        # la medición): la diferencia con "timestamp" es el tiempo en cola.
        payload = {**msg["payload"], "enviado_ts": iso_now()}
        if msg.get("encolado"):
            payload["reenviado_offline"] = True
        payload_str = json.dumps(payload, ensure_ascii=False)
        with self._lock:
            self._client.publish(
                msg["topic"],
                payload=payload_str,
                qos=msg["qos"],
                retain=msg["retain"]
            )

    def _vaciar_cola_offline(self):
        vaciados = 0
        while not self.cola_offline.empty():
            try:
                msg = self.cola_offline.get_nowait()
                self._publicar_raw(msg)
                vaciados += 1
            except queue.Empty:
                break
        if vaciados:
            log.info(f"Cola offline vaciada: {vaciados} mensajes reenviados")
        METRICAS.mensajes_en_cola = self.cola_offline.qsize()

    def desconectar(self):
        with self._lock:
            self._client.loop_stop()
            self._client.disconnect()


# ══════════════════════════════════════════════════════════════
# REGISTRO DE FALLAS SIMULADAS — qué casas están "mudas" ahora
# ══════════════════════════════════════════════════════════════
class RegistroFallas:
    def __init__(self):
        self._casas: set[str] = set()
        self._lock = threading.Lock()

    def marcar(self, casa_id: str, en_falla: bool):
        with self._lock:
            (self._casas.add if en_falla else self._casas.discard)(casa_id)

    def lista(self) -> list[str]:
        with self._lock:
            return sorted(self._casas)


FALLAS = RegistroFallas()


# ══════════════════════════════════════════════════════════════
# HILO SIMULADOR POR CASA
# ══════════════════════════════════════════════════════════════
class SimuladorCasa(threading.Thread):
    def __init__(
        self,
        casa_id: int,
        perfil: dict,
        gestor: GestorMQTT,
        gestiona_red: bool = False,
        control: EstadoCargas | None = None,
        control_auto: bool = True,
        telegram: TelegramBot | None = None,
    ):
        super().__init__(name=f"Casa-{casa_id:02d}", daemon=True)
        self.casa_id  = casa_id
        self.casa_key = f"CASA_{casa_id:02d}"
        self.perfil   = perfil
        self.gestor   = gestor
        self.gestiona_red = gestiona_red
        self.control = control
        self.equipos = EQUIPOS_POR_CASA.get(casa_id, ())
        self.telegram = telegram
        self._bloqueo_medicion = threading.Lock()
        self._accion_remota_lock = threading.Lock()
        self._ultima_accion_remota = None
        self._accion_remota_hasta = 0.0
        self._ultima_lectura = None
        self._instante_muestra = None
        self._fecha_publicada = ""
        self.topic_t  = f"iot/casas/{self.casa_key}/telemetria"
        self.topic_a  = f"iot/casas/{self.casa_key}/alertas"
        # Estado previo para suavizado de consumo
        self._consumo_prev = float(perfil["base_w"])
        # Número de secuencia: permite detectar mensajes perdidos en el puente
        self._seq = 0
        # Fin de la falla simulada en curso (0 = funcionando)
        self._falla_hasta = 0.0
        self.automatico = None
        if control_auto and control is not None and casa_id in LINEAS_SIMULADAS:
            prioridades = {equipo.id: (equipo.prioridad, equipo.critica) for equipo in EQUIPOS_POR_CASA[casa_id]}
            self.automatico = ControlAutomatico(
                control, self.calcular_cargas, self.publicar_resuelta, prioridades=prioridades,
            )

    def calcular_cargas(self, medicion, instante, estados, limite):
        proyectada = medicion.copy()
        aplicar_estado_manual(self.casa_id, proyectada, instante, estados, limite)
        return proyectada

    def publicar_resuelta(self, lectura, comando):
        # El publicador de la casa asigna las secuencias e invoca MQTT.
        if (not comando or not self._falla_hasta) and lectura["timestamp"] >= self._fecha_publicada:
            self._fecha_publicada = lectura["timestamp"]
            self._publicar_medicion(lectura, muestra=False)

    def estado_control(self):
        if self.automatico is not None:
            return self.automatico.snapshot()
        return {"lectura": self.lectura_control()}

    def lectura_control(self):
        with self._bloqueo_medicion:
            return self._ultima_lectura

    def comando_control(self, datos):
        if self.automatico is not None:
            return self.automatico.comando(datos)
        with self._bloqueo_medicion:
            anterior = self._ultima_lectura
            if anterior is None:
                return 503, {"error": "Esperando la primera lectura de la vivienda."}
            limite = self.control.limite_w
            estados = self.control.estados.copy()
            equipo = datos.get("equipo_id")
            if set(datos) == {"limite_w"}:
                limite = datos["limite_w"]
                if type(limite) is not int or not 1 <= limite <= 100000:
                    return 400, {"error": "Ingresá un límite entero entre 1 y 100.000 W."}
            elif (set(datos) == {"equipo_id", "encendido"} and isinstance(equipo, str)
                  and equipo in estados and type(datos["encendido"]) is bool):
                estados[equipo] = datos["encendido"]
            else:
                return 400, {"error": "Indicá un electrodoméstico válido y el estado solicitado."}

            if limite == self.control.limite_w and estados == self.control.estados:
                return 200, {"lectura": anterior}

            # Mantener las condiciones de la última muestra. Si hay un modelo
            # de línea, se conserva la fuente y se vuelve a resolver la tensión.
            m = anterior["medicion"].copy()
            aplicar_estado_manual(self.casa_id, m, self._instante_muestra, estados, limite)
            proyectada = m["consumo_w"]
            if equipo is not None and estados[equipo] and proyectada > limite:
                return 409, {
                    "error": "El encendido superaría el límite de potencia.",
                    "potencia_proyectada_w": proyectada,
                    "limite_w": limite,
                    "lectura": anterior,
                }

            self.control.confirmar(limite, estados)
            confirmada = {**anterior, "medicion": m}
            if not self._falla_hasta:
                self._publicar_medicion({**confirmada, "timestamp": iso_now()}, muestra=False)
            else:
                # El control es local. Durante una falla simulada se conserva
                # el cambio y MQTT lo refleja cuando el dispositivo se recupera.
                self._ultima_lectura = confirmada
            return 200, {"lectura": self._ultima_lectura}

    def registrar_accion_remota(
        self,
        equipos: list[str],
        origen: str = "telegram",
        accion: str = "apagar",
        duracion_s: float = 30.0,
    ):
        with self._accion_remota_lock:
            self._ultima_accion_remota = {
                "origen": origen,
                "accion": accion,
                "equipos": list(equipos),
                "timestamp": iso_now(),
            }
            self._accion_remota_hasta = time.monotonic() + duracion_s

    def _publicar_medicion(self, lectura, muestra=True):
        if muestra:
            self._instante_muestra = datetime.fromisoformat(lectura["timestamp"])
        self._seq += 1
        with self._accion_remota_lock:
            accion_remota = (
                self._ultima_accion_remota
                if self._ultima_accion_remota is not None and time.monotonic() < self._accion_remota_hasta
                else None
            )
        extra = {"accion_remota": accion_remota} if accion_remota is not None else {}
        lectura = {**lectura, **extra, "seq": self._seq, "intervalo_s": CFG.intervalo_s, "version": VERSION}
        self._ultima_lectura = lectura
        self.gestor.publicar(self.topic_t, lectura, qos=1)
        alertas = detectar_anomalias(lectura)
        for alerta in alertas:
            self.gestor.publicar(self.topic_a, {
                "casa_id": self.casa_key,
                "nombre": lectura["nombre"],
                "timestamp": lectura["timestamp"],
                "alerta": alerta,
            }, qos=2)
            METRICAS.incr_alerta(alerta["tipo"])
            log.warning(f"[{self.name}] ⚠  [{alerta['severidad']}] {alerta['tipo']}: {alerta['descripcion']}")
        if self.telegram is not None:
            self.telegram.notificar_alerta(lectura, alertas)

    def _en_falla(self) -> bool:
        """Decide si la casa está (o entra) en una falla simulada.
        Durante la falla no se genera ni publica nada: para el resto del
        sistema el dispositivo simplemente deja de reportar."""
        ahora = time.time()
        if self._falla_hasta:
            if ahora < self._falla_hasta:
                return True
            self._falla_hasta = 0.0
            FALLAS.marcar(self.casa_key, False)
            log.info(f"[{self.name}] ✓ Dispositivo recuperado, vuelve a reportar")
            return False

        if CFG.prob_falla > 0 and random.random() < CFG.prob_falla:
            duracion = random.uniform(CFG.falla_min_s, max(CFG.falla_min_s, CFG.falla_max_s))
            self._falla_hasta = ahora + duracion
            FALLAS.marcar(self.casa_key, True)
            log.warning(f"[{self.name}] ✗ FALLA SIMULADA: sin reportar durante {duracion:.0f}s")
            return True
        return False

    def run(self):
        if self.automatico is not None:
            self.automatico.arrancar()
        # Arranque escalonado: evita ráfaga inicial al broker
        time.sleep(self.casa_id * 0.4)
        log.info(f"[{self.name}] Iniciado → {self.perfil['nombre']} ({self.perfil['tipo']})")

        while True:
            try:
                # Tick de estado de red (solo un hilo lo hace, los demás leen).
                # Va antes del chequeo de falla para que la red siga evolucionando
                # aunque la casa 1 esté caída.
                if self.gestiona_red:
                    RED.tick()

                if self.automatico is not None:
                    if not self._en_falla():
                        entrada, _ = generar_medicion(
                            self.casa_id, self.perfil, self._consumo_prev, solo_entrada=True,
                        )
                        self.automatico.muestra(entrada)
                    time.sleep(CFG.intervalo_s)
                    continue

                with self._bloqueo_medicion:
                    medicion = None
                    if not self._en_falla():
                        medicion, self._consumo_prev = generar_medicion(
                            self.casa_id, self.perfil, self._consumo_prev, self.control
                        )
                        self._publicar_medicion(medicion)

                if medicion is not None:
                    m = medicion["medicion"]
                    log.info(
                        f"[{self.name}] "
                        f"{m['tension_v']:5.1f}V | "
                        f"{m['consumo_w']:6.0f}W | "
                        f"FP={m['factor_potencia']:.2f} | "
                        f"FH={m['factor_horario']:.2f}"
                        + (f" | RED:{medicion['evento_red']}" if medicion["evento_red"] else "")
                    )

            except Exception as e:
                log.error(f"[{self.name}] Error inesperado: {e}", exc_info=True)

            time.sleep(CFG.intervalo_s)


# ══════════════════════════════════════════════════════════════
# HILO DE HEARTBEAT Y MÉTRICAS
# ══════════════════════════════════════════════════════════════
class HeartbeatThread(threading.Thread):
    """
    Cada 30 segundos publica:
    - iot/casas/status    → estado del simulador (retained)
    - iot/casas/metricas  → snapshot de métricas
    """
    INTERVALO = 30

    def __init__(self, gestor: GestorMQTT):
        super().__init__(name="Heartbeat", daemon=True)
        self.gestor = gestor

    def run(self):
        while True:
            time.sleep(self.INTERVALO)
            try:
                snap = METRICAS.snapshot()
                status = {
                    "evento": "HEARTBEAT",
                    "timestamp": datetime.now(timezone.utc).isoformat(),
                    "casas_activas": len(casas_habilitadas()),
                    "intervalo_s": CFG.intervalo_s,
                    "evento_red": RED.evento_activo or None,
                    "cola_offline": snap["mensajes_en_cola"],
                    "uptime_s": snap["uptime_segundos"],
                    "casas_en_falla": FALLAS.lista(),
                    "version": VERSION,
                }
                self.gestor.publicar("iot/casas/status",   status,  qos=1, retain=True)
                self.gestor.publicar("iot/casas/metricas", snap,    qos=0)
                log.info(
                    f"[Heartbeat] ↑{snap['mensajes_enviados']} msg "
                    f"| ⚠{snap['alertas_enviadas']} alertas "
                    f"| cola={snap['mensajes_en_cola']} "
                    f"| {snap['msg_por_minuto']} msg/min"
                )
            except Exception as e:
                log.error(f"[Heartbeat] Error: {e}")


# ══════════════════════════════════════════════════════════════
# MAIN
# ══════════════════════════════════════════════════════════════
def main():
    casas = casas_habilitadas()
    ids_casas = [casa_id for casa_id, _ in casas]
    log.info("═" * 62)
    log.info("  SIMULADOR IoT v2 — Sistema de Monitoreo Eléctrico")
    log.info(f"  {len(casas)} casas simuladas | Intervalo: {CFG.intervalo_s}s")
    if CFG.casas_excluidas:
        reservadas = ", ".join(f"CASA_{i:02d}" for i in sorted(CFG.casas_excluidas))
        log.info(f"  Reservadas para fuentes externas: {reservadas}")
    log.info(f"  Broker: {CFG.host}:{CFG.port} | TLS: {CFG.tls}")
    log.info(f"  Fallas simuladas: p={CFG.prob_falla} por ciclo "
             f"({CFG.falla_min_s:.0f}–{CFG.falla_max_s:.0f}s)")
    if CFG.demo_tension:
        log.info("  Demo de tensión: normal → baja → alta, 30s por fase")
    log.info("═" * 62)

    # Cola offline compartida entre todos los hilos
    cola_offline = queue.Queue(maxsize=CFG.cola_max)

    # Gestor de conexión MQTT
    gestor = GestorMQTT(CFG, cola_offline)
    gestor.conectar()

    # Esperar conexión inicial (máx 15s antes de arrancar igual)
    gestor.conectado.wait(timeout=15)
    if not gestor.conectado.is_set():
        log.warning("Sin conexión inicial — el simulador arranca en modo offline")

    # Publicar mensaje de inicio
    gestor.publicar("iot/casas/status", {
        "evento":          "SIMULADOR_INICIADO",
        "timestamp":       datetime.now(timezone.utc).isoformat(),
        "casas_activas":   len(casas),
        "intervalo_s":     CFG.intervalo_s,
        "version":         VERSION,
    }, qos=1, retain=True)

    # Bot de Telegram (opcional, se desactiva si faltan TOKEN/CHAT_ID)
    telegram = TelegramBot(
        CFG.telegram_bot_token,
        CFG.telegram_chat_id,
        cooldown_s=CFG.telegram_cooldown_s,
    )

    # Lanzar hilos de casas
    ruta_control = os.getenv("CONTROL_CARGAS_DB") or Path(__file__).with_name("control_cargas.sqlite3")
    hilos = []
    for posicion, (casa_id, perfil) in enumerate(casas):
        try:
            control = inicializar_control(casa_id, ruta_control)
        except sqlite3.Error as error:
            log.error("Control de cargas no disponible para CASA_%02d: %s", casa_id, error)
            control = None
        h = SimuladorCasa(
            casa_id=casa_id,
            perfil=perfil,
            gestor=gestor,
            gestiona_red=(posicion == 0),
            control=control,
            telegram=telegram,
        )
        h.start()
        hilos.append(h)

    telegram.registrar_casas({h.casa_key: h for h in hilos})
    telegram.iniciar()

    servidor_control = None
    casas_controladas = {h.casa_key: h for h in hilos if h.control is not None}
    if casas_controladas:
        puerto = int(os.getenv("CONTROL_CARGAS_PORT", "8766"))
        origenes = os.getenv("CONTROL_CARGAS_ORIGINS", "http://localhost:3000,http://127.0.0.1:3000")
        try:
            servidor_control = crear_servidor_control(puerto, casas_controladas, set(origenes.split(",")))
        except OSError as error:
            log.error("No se pudo abrir el control local de cargas: %s", error)
        else:
            threading.Thread(target=servidor_control.serve_forever, daemon=True).start()
            log.info("Control de cargas activo en http://127.0.0.1:%s", puerto)

    # Lanzar heartbeat
    HeartbeatThread(gestor).start()

    log.info(f"\n{len(casas)} hilos activos: {', '.join(f'CASA_{i:02d}' for i in ids_casas)}")
    log.info("  iot/casas/{CASA_ID}/telemetria")
    log.info("  iot/casas/{CASA_ID}/alertas")
    log.info(f"  iot/casas/status  (heartbeat cada {HeartbeatThread.INTERVALO}s, retained)")
    log.info(f"  iot/casas/metricas")
    log.info("\nCtrl+C para detener.\n")

    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        log.info("\nDeteniendo simulador…")
        telegram.detener()
        if servidor_control is not None:
            servidor_control.shutdown()
            servidor_control.server_close()
        gestor.publicar("iot/casas/status", {
            "evento":    "SIMULADOR_DETENIDO",
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "metricas":  METRICAS.snapshot(),
        }, qos=1, retain=True)
        time.sleep(1)  # dar tiempo al último publish
        gestor.desconectar()
        log.info("Simulador detenido correctamente.")


if __name__ == "__main__":
    main()

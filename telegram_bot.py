"""Integración bidireccional con Telegram mediante HTTP directo (requests + threading)."""

import html
import logging
import queue
import threading
import time
import unicodedata
from datetime import datetime, timezone

import requests

log = logging.getLogger(__name__)

TIPOS_ALERTA_CRITICA = frozenset({
    "PICO_CONSUMO",
    "BAJA_TENSION",
    "SOBRETENSION",
    "FRECUENCIA_ANORMAL",
})


def _normalizar_texto(texto: str) -> str:
    """Minúsculas sin tildes para coincidencias parciales de nombres."""
    descompuesto = unicodedata.normalize("NFD", texto or "")
    sin_marcas = "".join(c for c in descompuesto if unicodedata.category(c) != "Mn")
    return sin_marcas.lower().strip()


def _es_critico(casa, eq: dict) -> bool:
    if "critica" in eq:
        return bool(eq["critica"])
    equipos = getattr(casa, "equipos", ())
    for item in equipos:
        if item.id == eq.get("id"):
            return bool(item.critica)
    return False


class TelegramBot:
    """Cliente simple de Telegram con envío en cola, cooldown por casa y long polling."""

    API_BASE = "https://api.telegram.org"

    def __init__(
        self,
        token: str,
        chat_id: str,
        casas: dict | None = None,
        *,
        cooldown_s: float = 60.0,
        reloj=time.time,
        session: requests.Session | None = None,
    ):
        self.token = (token or "").strip()
        self.chat_id = str(chat_id or "").strip()
        self.habilitado = bool(self.token and self.chat_id)
        self.casas = casas if casas is not None else {}
        self.cooldown_s = max(0.0, float(cooldown_s))
        self._reloj = reloj
        self._session = session or requests.Session()
        self._base_url = f"{self.API_BASE}/bot{self.token}"

        self._lock = threading.Lock()
        self._ultimo_envio: dict[str, float] = {}
        self._ultima_casa_alerta: str | None = None
        self._cola_envio: queue.Queue[str] = queue.Queue(maxsize=100)
        self._detener = threading.Event()
        self._offset: int | None = None
        self._hilo_envio: threading.Thread | None = None
        self._hilo_polling: threading.Thread | None = None

    @property
    def ultima_casa_alerta(self) -> str | None:
        with self._lock:
            return self._ultima_casa_alerta

    def registrar_casas(self, casas: dict):
        with self._lock:
            self.casas = dict(casas)

    def iniciar(self):
        if not self.habilitado:
            log.info("[Telegram] Integración desactivada (TELEGRAM_BOT_TOKEN o TELEGRAM_CHAT_ID vacíos).")
            return
        if self._hilo_polling is not None and self._hilo_polling.is_alive():
            return
        self._detener.clear()
        self._hilo_envio = threading.Thread(
            target=self._bucle_envio, name="Telegram-Envio", daemon=True
        )
        self._hilo_polling = threading.Thread(
            target=self._bucle_polling, name="Telegram-Poll", daemon=True
        )
        self._hilo_envio.start()
        self._hilo_polling.start()
        log.info("[Telegram] Bot iniciado (long polling activo para chat %s).", self.chat_id)

    def detener(self):
        self._detener.set()

    # ── Envío de mensajes ─────────────────────────────────────
    def enviar_mensaje(self, texto: str) -> bool:
        if not self.habilitado or not texto:
            return False
        try:
            resp = self._session.post(
                f"{self._base_url}/sendMessage",
                json={
                    "chat_id": self.chat_id,
                    "text": texto,
                    "parse_mode": "HTML",
                    "disable_web_page_preview": True,
                },
                timeout=10,
            )
            data = resp.json() if resp.content else {}
            if resp.status_code != 200 or not data.get("ok"):
                log.warning(
                    "[Telegram] Error al enviar mensaje (HTTP %s): %s",
                    resp.status_code,
                    data.get("description", resp.text[:200]),
                )
                return False
            return True
        except Exception as error:
            log.warning("[Telegram] Fallo de red al enviar mensaje: %s", error)
            return False

    def _encolar_mensaje(self, texto: str):
        if not self.habilitado or not texto:
            return
        try:
            self._cola_envio.put_nowait(texto)
        except queue.Full:
            log.warning("[Telegram] Cola de envío llena; se descartó un mensaje.")

    def _bucle_envio(self):
        while not self._detener.is_set():
            try:
                texto = self._cola_envio.get(timeout=0.5)
            except queue.Empty:
                continue
            self.enviar_mensaje(texto)

    # ── Alertas salientes (Python -> Telegram) ────────────────
    def notificar_alerta(self, lectura: dict, alertas: list[dict]) -> bool:
        if not self.habilitado:
            return False

        medicion = lectura.get("medicion") or {}
        motivos = []
        for alerta in alertas or ():
            tipo = alerta.get("tipo", "")
            severidad = alerta.get("severidad", "")
            if tipo in TIPOS_ALERTA_CRITICA or severidad == "ALTA":
                motivos.append(f"{tipo}: {alerta.get('descripcion', '')}")

        limite_w = medicion.get("limite_w")
        consumo_w = medicion.get("consumo_w")
        if limite_w is not None and consumo_w is not None and consumo_w > limite_w:
            motivos.append(f"LIMITE_SUPERADO: Consumo {consumo_w:.0f}W supera límite ({limite_w}W)")

        if not motivos:
            return False

        casa_key = lectura.get("casa_id", "")
        if not casa_key:
            return False

        ahora = self._reloj()
        with self._lock:
            ultimo = self._ultimo_envio.get(casa_key)
            if ultimo is not None and (ahora - ultimo) < self.cooldown_s:
                return False
            self._ultimo_envio[casa_key] = ahora
            self._ultima_casa_alerta = casa_key

        texto = self._formatear_alerta(lectura, motivos)
        self._encolar_mensaje(texto)
        return True

    def _formatear_alerta(self, lectura: dict, motivos: list[str]) -> str:
        casa_key = html.escape(str(lectura.get("casa_id", "")), quote=False)
        nombre = html.escape(str(lectura.get("nombre", "")), quote=False)
        m = lectura.get("medicion") or {}
        consumo_w = float(m.get("consumo_w", 0.0))
        tension_v = float(m.get("tension_v", 0.0))
        limite_w = m.get("limite_w")
        equipos = m.get("electrodomesticos")

        lineas = [f"🚨 <b>ALERTA EN {casa_key} — {nombre}</b>", ""]
        lineas.append("<b>Motivo:</b>")
        for motivo in motivos:
            lineas.append(f"• {html.escape(motivo, quote=False)}")

        lineas.append("")
        lineas.append(f"⚡ <b>Consumo:</b> {consumo_w:.0f} W ({consumo_w / 1000:.2f} kW)")
        lineas.append(f"🔌 <b>Tensión:</b> {tension_v:.1f} V")
        if limite_w is not None:
            lineas.append(f"🎯 <b>Límite casa:</b> {limite_w} W")

        lineas.append("")
        if isinstance(equipos, list):
            encendidos = sorted(
                (e for e in equipos if e.get("encendido")),
                key=lambda e: (-float(e.get("consumo_activo_w", 0)), str(e.get("id", ""))),
            )
            lineas.append("<b>Electrodomésticos encendidos:</b>")
            if encendidos:
                casa = self._obtener_casa(lectura.get("casa_id", ""))
                for eq in encendidos:
                    eq_nombre = html.escape(str(eq.get("nombre", eq.get("id", ""))), quote=False)
                    eq_w = int(round(float(eq.get("consumo_activo_w", 0))))
                    marca_critica = " [crítico]" if (casa and _es_critico(casa, eq)) else ""
                    lineas.append(f"• {eq_nombre}: {eq_w} W{marca_critica}")
            else:
                lineas.append("• (Sin electrodomésticos encendidos)")
        else:
            lineas.append("<i>Vivienda sin inventario individual de electrodomésticos.</i>")

        lineas.append("")
        lineas.append(
            "💡 Respondé <code>apagar</code> (mayor consumo), <code>apagar todo</code> (no esenciales), "
            f"<code>/apagar {casa_key} &lt;nombre&gt;</code>, o <code>/encender {casa_key} &lt;nombre&gt;</code>."
        )
        return "\n".join(lineas)

    # ── Recepción de comandos (Telegram -> Python) ────────────
    def _descartar_mensajes_previos(self):
        try:
            resp = self._session.get(
                f"{self._base_url}/getUpdates",
                params={"offset": -1, "timeout": 0, "allowed_updates": '["message"]'},
                timeout=5,
            )
            data = resp.json() if resp.content else {}
            if resp.status_code == 200 and data.get("ok"):
                updates = data.get("result") or []
                if updates:
                    self._offset = updates[-1]["update_id"] + 1
                    log.info("[Telegram] Mensajes previos pendientes descartados (offset=%s).", self._offset)
        except Exception as error:
            log.warning("[Telegram] No se pudieron descartar mensajes previos: %s", error)

    def _bucle_polling(self):
        self._descartar_mensajes_previos()
        while not self._detener.is_set():
            try:
                params = {"timeout": 2, "allowed_updates": '["message"]'}
                if self._offset is not None:
                    params["offset"] = self._offset
                resp = self._session.get(
                    f"{self._base_url}/getUpdates",
                    params=params,
                    timeout=5,
                )
                data = resp.json() if resp.content else {}
                if resp.status_code != 200 or not data.get("ok"):
                    log.warning("[Telegram] getUpdates devolvió error (HTTP %s).", resp.status_code)
                    self._detener.wait(2)
                    continue
                for update in data.get("result") or ():
                    self._offset = update["update_id"] + 1
                    try:
                        self._procesar_update(update)
                    except Exception:
                        log.exception("[Telegram] Error al procesar update %s", update.get("update_id"))
            except Exception as error:
                log.warning("[Telegram] Error en long polling: %s", error)
                self._detener.wait(2)

    def _procesar_update(self, update: dict):
        msg = update.get("message")
        if not isinstance(msg, dict):
            return
        chat_id = str((msg.get("chat") or {}).get("id", "")).strip()
        if chat_id != self.chat_id:
            log.warning("[Telegram] Mensaje ignorado de chat_id no autorizado: %s", chat_id)
            return
        texto = (msg.get("text") or "").strip()
        if not texto:
            return
        respuesta = self.procesar_texto(texto)
        if respuesta:
            self._encolar_mensaje(respuesta)

    def _obtener_casa(self, casa_ref: str):
        ref = (casa_ref or "").strip().upper()
        if not ref:
            return None
        with self._lock:
            casas = self.casas
        if ref in casas:
            return casas[ref]
        if ref.isdigit():
            return casas.get(f"CASA_{int(ref):02d}")
        if ref.startswith("CASA"):
            sufijo = ref[4:].lstrip("_- ")
            if sufijo.isdigit():
                return casas.get(f"CASA_{int(sufijo):02d}")
        return None

    def _lectura_actual(self, casa) -> dict | None:
        estado = casa.estado_control()
        lectura = estado.get("lectura") if isinstance(estado, dict) else None
        if lectura is None:
            lectura = casa.lectura_control()
        return lectura

    def _buscar_casa_con_apagados(self):
        with self._lock:
            casas = dict(self.casas)
        for casa_key in sorted(casas):
            casa = casas[casa_key]
            if casa.control is None:
                continue
            lectura = self._lectura_actual(casa)
            if not lectura:
                continue
            equipos = (lectura.get("medicion") or {}).get("electrodomesticos") or []
            if any(not e.get("encendido") for e in equipos):
                return casa
        return None

    def _preparar_casa_objetivo(self, casa_ref: str | None, *, fallback_apagados: bool = False):
        if casa_ref:
            casa = self._obtener_casa(casa_ref)
            if casa is None:
                return None, None, f"⚠️ No se encontró la vivienda <code>{html.escape(casa_ref, quote=False)}</code>. Consultá <code>/casas</code>."
        elif fallback_apagados:
            casa = self._buscar_casa_con_apagados()
            if casa is None:
                return None, None, "ℹ️ No hay viviendas con electrodomésticos apagados en este momento."
        else:
            return None, None, "ℹ️ Todavía no hay una alerta reciente. Usá <code>/apagar CASA_03 &lt;nombre&gt;</code> o <code>/estado</code>."

        if casa.control is None:
            return None, None, f"⚠️ <b>{html.escape(casa.casa_key, quote=False)}</b> no tiene electrodomésticos controlables."

        lectura = self._lectura_actual(casa)
        if not lectura:
            return None, None, f"⏳ Todavía esperando la primera lectura de <b>{html.escape(casa.casa_key, quote=False)}</b>."
        equipos = (lectura.get("medicion") or {}).get("electrodomesticos") or []
        return casa, equipos, None

    def _cambiar_estado_equipos(self, casa, equipos_obj: list[dict], *, encender: bool) -> tuple[bool, str]:
        if casa.control is None:
            return False, f"⚠️ <b>{html.escape(casa.casa_key, quote=False)}</b> no tiene electrodomésticos controlables."

        accion = "encender" if encender else "apagar"
        verbo_ok = "Encendido" if encender else "Apagado"
        cambiados = []
        ultima_lectura = None
        for eq in equipos_obj:
            eq_id = eq["id"]
            eq_nombre = eq.get("nombre", eq_id)
            ref_w = int(round(float(eq.get("potencia_nominal_w" if encender else "consumo_activo_w", 0))))
            if hasattr(casa, "registrar_accion_remota"):
                casa.registrar_accion_remota(
                    [nombre for nombre, _ in cambiados] + [eq_nombre],
                    origen="telegram",
                    accion=accion,
                )
            status, res = casa.comando_control({"equipo_id": eq_id, "encendido": encender})
            if status != 200:
                detalle = (res or {}).get("error", f"HTTP {status}")
                if res and "potencia_proyectada_w" in res and "limite_w" in res:
                    detalle = f"{detalle} ({res['potencia_proyectada_w']:.0f} W &gt; límite {res['limite_w']} W)"
                else:
                    detalle = html.escape(str(detalle), quote=False)
                previo = ""
                if cambiados:
                    lista_prev = ", ".join(html.escape(n, quote=False) for n, _ in cambiados)
                    previo = f"✅ Ya se había(n) cambiado: <b>{lista_prev}</b>.\n"
                return False, (
                    f"{previo}❌ No se pudo {accion} <b>{html.escape(eq_nombre, quote=False)}</b> "
                    f"en {html.escape(casa.casa_key, quote=False)}: {detalle}"
                )
            cambiados.append((eq_nombre, ref_w))
            ultima_lectura = (res or {}).get("lectura") or ultima_lectura

        if ultima_lectura is None:
            ultima_lectura = self._lectura_actual(casa) or {}
        m = ultima_lectura.get("medicion") or {}
        nuevo_w = float(m.get("consumo_w", 0.0))
        nueva_v = float(m.get("tension_v", 0.0))
        casa_lbl = html.escape(f"{casa.casa_key} — {casa.perfil.get('nombre', '')}", quote=False)
        etiqueta_w = "nominal" if encender else "consumía"

        detalle_items = "\n".join(
            f"• <b>{html.escape(n, quote=False)}</b> ({etiqueta_w} {w} W)" for n, w in cambiados
        )

        return True, (
            f"✅ <b>{verbo_ok} confirmado en {casa_lbl}</b>\n"
            f"{detalle_items}\n\n"
            f"⚡ <b>Nuevo consumo estimado:</b> {nuevo_w:.0f} W ({nuevo_w / 1000:.2f} kW)\n"
            f"🔌 <b>Tensión actual:</b> {nueva_v:.1f} V"
        )

    def _ejecutar_apagar_mayor(self, casa_ref: str | None) -> str:
        casa, equipos, error = self._preparar_casa_objetivo(casa_ref)
        if error:
            return error
        encendidos = [e for e in equipos if e.get("encendido")]
        if not encendidos:
            return f"ℹ️ No hay electrodomésticos encendidos en <b>{html.escape(casa.casa_key, quote=False)}</b>."

        objetivo = max(
            encendidos,
            key=lambda e: (
                float(e.get("consumo_activo_w", 0)),
                float(e.get("potencia_nominal_w", 0)),
                0 if _es_critico(casa, e) else 1,
                str(e.get("id", "")),
            ),
        )
        _, mensaje = self._cambiar_estado_equipos(casa, [objetivo], encender=False)
        return mensaje

    def _ejecutar_apagar_todo(self, casa_ref: str | None) -> str:
        casa, equipos, error = self._preparar_casa_objetivo(casa_ref)
        if error:
            return error
        encendidos = [e for e in equipos if e.get("encendido")]
        if not encendidos:
            return f"ℹ️ No hay electrodomésticos encendidos en <b>{html.escape(casa.casa_key, quote=False)}</b>."

        no_esenciales = [e for e in encendidos if not _es_critico(casa, e)]
        if not no_esenciales:
            return (
                f"ℹ️ No hay equipos no esenciales encendidos en <b>{html.escape(casa.casa_key, quote=False)}</b> "
                "(solo permanecen encendidos los críticos)."
            )

        _, mensaje = self._cambiar_estado_equipos(casa, no_esenciales, encender=False)
        return mensaje

    def _ejecutar_encender_menor(self, casa_ref: str | None) -> str:
        casa, equipos, error = self._preparar_casa_objetivo(casa_ref, fallback_apagados=True)
        if error:
            return error
        apagados = [e for e in equipos if not e.get("encendido")]
        if not apagados:
            return f"ℹ️ Todos los electrodomésticos de <b>{html.escape(casa.casa_key, quote=False)}</b> ya están encendidos."

        objetivo = min(
            apagados,
            key=lambda e: (
                float(e.get("potencia_nominal_w", 0)),
                str(e.get("id", "")),
            ),
        )
        _, mensaje = self._cambiar_estado_equipos(casa, [objetivo], encender=True)
        return mensaje

    def _ejecutar_encender_todo(self, casa_ref: str | None) -> str:
        casa, equipos, error = self._preparar_casa_objetivo(casa_ref, fallback_apagados=True)
        if error:
            return error
        apagados = sorted(
            (e for e in equipos if not e.get("encendido")),
            key=lambda e: (float(e.get("potencia_nominal_w", 0)), str(e.get("id", ""))),
        )
        if not apagados:
            return f"ℹ️ Todos los electrodomésticos de <b>{html.escape(casa.casa_key, quote=False)}</b> ya están encendidos."

        _, mensaje = self._cambiar_estado_equipos(casa, apagados, encender=True)
        return mensaje

    def _ejecutar_accion_especifica(self, casa_ref: str, nombre_parcial: str, *, encender: bool) -> str:
        casa, equipos, error = self._preparar_casa_objetivo(casa_ref)
        if error:
            return error

        aguja = _normalizar_texto(nombre_parcial)
        coincidencias = [
            e for e in equipos
            if aguja in _normalizar_texto(str(e.get("nombre", "")))
            or aguja in _normalizar_texto(str(e.get("id", "")))
        ]
        if not coincidencias:
            disponibles = ", ".join(e.get("nombre", e.get("id", "")) for e in equipos)
            return (
                f"⚠️ No encontré ningún equipo que coincida con <code>{html.escape(nombre_parcial, quote=False)}</code> "
                f"en <b>{html.escape(casa.casa_key, quote=False)}</b>.\n"
                f"Disponibles: {html.escape(disponibles, quote=False)}"
            )

        candidatos = [e for e in coincidencias if bool(e.get("encendido")) != encender]
        if not candidatos:
            nombres = ", ".join(e.get("nombre", e.get("id", "")) for e in coincidencias)
            estado_txt = "encendido" if encender else "apagado"
            return f"ℹ️ <b>{html.escape(nombres, quote=False)}</b> en {html.escape(casa.casa_key, quote=False)} ya estaba {estado_txt}."

        if encender:
            objetivo = min(
                candidatos,
                key=lambda e: (
                    0 if _normalizar_texto(str(e.get("id", ""))) == aguja else 1,
                    float(e.get("potencia_nominal_w", 0)),
                ),
            )
        else:
            objetivo = max(
                candidatos,
                key=lambda e: (
                    1 if _normalizar_texto(str(e.get("id", ""))) == aguja else 0,
                    float(e.get("consumo_activo_w", 0)),
                ),
            )
        _, mensaje = self._cambiar_estado_equipos(casa, [objetivo], encender=encender)
        return mensaje

    def _ejecutar_estado(self) -> str:
        with self._lock:
            casas = dict(self.casas)
        if not casas:
            return "ℹ️ No hay viviendas activas en el simulador."

        lineas = ["📊 <b>Estado actual de las viviendas</b>", ""]
        for casa_key in sorted(casas):
            casa = casas[casa_key]
            nombre = html.escape(str(casa.perfil.get("nombre", "")), quote=False)
            lectura = self._lectura_actual(casa)
            if not lectura:
                lineas.append(f"• <b>{html.escape(casa_key, quote=False)}</b> ({nombre}): sin lecturas aún")
                continue
            m = lectura.get("medicion") or {}
            consumo_w = float(m.get("consumo_w", 0.0))
            tension_v = float(m.get("tension_v", 0.0))
            equipos = m.get("electrodomesticos")
            if isinstance(equipos, list):
                encendidos = sum(1 for e in equipos if e.get("encendido"))
                detalle_eq = f"{encendidos}/{len(equipos)} encendidos"
            else:
                detalle_eq = "sin desglose"
            falla = " [OFFLINE]" if getattr(casa, "_falla_hasta", 0.0) else ""
            lineas.append(
                f"• <b>{html.escape(casa_key, quote=False)}</b> ({nombre}): "
                f"{consumo_w:.0f} W ({tension_v:.1f} V) · {detalle_eq}{falla}"
            )

        ultima = self.ultima_casa_alerta
        if ultima:
            lineas.append("")
            lineas.append(f"🚨 Última alerta: <code>{html.escape(ultima, quote=False)}</code>")
        lineas.append("💡 Control rápido: <code>/apagar CASA_XX &lt;equipo&gt;</code> · <code>/encender CASA_XX &lt;equipo&gt;</code>")
        return "\n".join(lineas)

    def procesar_texto(self, texto: str) -> str | None:
        limpio = " ".join((texto or "").strip().split())
        if not limpio:
            return None

        partes = limpio.split()
        cmd = partes[0].lower()
        if cmd.startswith("/") and "@" in cmd:
            cmd = cmd.split("@", 1)[0]
        resto = partes[1:]
        resto_lower = " ".join(p.lower() for p in resto)

        if cmd == "/apagar_todo" or (cmd in ("apagar", "/apagar") and resto_lower == "todo"):
            casa_ref = resto[0] if (cmd == "/apagar_todo" and len(resto) >= 1) else self.ultima_casa_alerta
            return self._ejecutar_apagar_todo(casa_ref)

        if cmd in ("apagar", "/apagar"):
            if not resto:
                return self._ejecutar_apagar_mayor(self.ultima_casa_alerta)
            if len(resto) >= 2:
                return self._ejecutar_accion_especifica(resto[0], " ".join(resto[1:]), encender=False)
            return "ℹ️ Indicá el equipo a apagar. Ej: <code>/apagar CASA_03 aire</code>"

        if cmd == "/encender_todo" or (cmd in ("encender", "/encender") and resto and resto[0].lower() == "todo"):
            if cmd == "/encender_todo":
                casa_ref = resto[0] if len(resto) >= 1 else self.ultima_casa_alerta
            else:
                casa_ref = resto[1] if len(resto) >= 2 else self.ultima_casa_alerta
            return self._ejecutar_encender_todo(casa_ref)

        if cmd in ("encender", "/encender"):
            if not resto:
                return self._ejecutar_encender_menor(self.ultima_casa_alerta)
            if len(resto) >= 2:
                return self._ejecutar_accion_especifica(resto[0], " ".join(resto[1:]), encender=True)
            return "ℹ️ Indicá el equipo a encender. Ej: <code>/encender CASA_04 iluminacion</code>"

        if cmd in ("/estado", "/casas", "estado", "casas") and not resto:
            return self._ejecutar_estado()

        if cmd in ("/start", "/help", "help", "ayuda"):
            return (
                "🤖 <b>Comandos disponibles:</b>\n"
                "• <code>apagar</code> — apaga el equipo de mayor consumo de la última alerta\n"
                "• <code>apagar todo</code> — apaga los no esenciales de la última alerta\n"
                "• <code>/apagar CASA_03 &lt;nombre&gt;</code> — apaga un equipo específico\n"
                "• <code>encender</code> — enciende el equipo apagado de menor consumo\n"
                "• <code>encender todo</code> / <code>/encender_todo [CASA_ID]</code> — enciende todos los apagados\n"
                "• <code>/encender CASA_04 &lt;nombre&gt;</code> — enciende un equipo específico\n"
                "• <code>/estado</code> o <code>/casas</code> — resumen de todas las viviendas"
            )

        return (
            "❓ Comando no reconocido. Usá <code>apagar</code>, <code>apagar todo</code>, "
            "<code>encender</code>, <code>encender todo</code>, "
            "<code>/apagar &lt;CASA_ID&gt; &lt;equipo&gt;</code>, "
            "<code>/encender &lt;CASA_ID&gt; &lt;equipo&gt;</code> o <code>/estado</code>."
        )

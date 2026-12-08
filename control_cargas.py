"""Persistencia y API local para el control manual del simulador."""

import json
import re
import sqlite3
from contextlib import closing
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


class EstadoCargas:
    """Un único estado confirmado por vivienda, guardado de forma atómica."""

    def __init__(self, ruta, casa_id, estados_iniciales):
        self.ruta = ruta
        self.casa_id = casa_id
        with closing(sqlite3.connect(ruta)) as db, db:
            db.execute("""
                CREATE TABLE IF NOT EXISTS control_cargas (
                    casa_id TEXT PRIMARY KEY, limite_w INTEGER NOT NULL, estados TEXT NOT NULL,
                    preferencias TEXT NOT NULL DEFAULT '{}'
                )
            """)
            if "preferencias" not in {col[1] for col in db.execute("PRAGMA table_info(control_cargas)")}:
                db.execute("ALTER TABLE control_cargas ADD COLUMN preferencias TEXT NOT NULL DEFAULT '{}'")
            fila = db.execute(
                "SELECT limite_w, estados, preferencias FROM control_cargas WHERE casa_id = ?", (casa_id,)
            ).fetchone()
        self.limite_w = fila[0] if fila else 3000
        confirmados = json.loads(fila[1]) if fila else {}
        self.estados = {equipo: confirmados.get(equipo, inicial)
                        for equipo, inicial in estados_iniciales.items()}
        self.preferencias = json.loads(fila[2]) if fila else {}

    def confirmar(self, limite_w, estados, preferencias=None):
        preferencias = self.preferencias if preferencias is None else preferencias
        if (limite_w, estados, preferencias) == (self.limite_w, self.estados, self.preferencias):
            return
        with closing(sqlite3.connect(self.ruta, timeout=1)) as db, db:
            db.execute("""
                INSERT INTO control_cargas (casa_id, limite_w, estados, preferencias) VALUES (?, ?, ?, ?)
                ON CONFLICT(casa_id) DO UPDATE SET limite_w=excluded.limite_w, estados=excluded.estados,
                    preferencias=excluded.preferencias
            """, (self.casa_id, limite_w, json.dumps(estados), json.dumps(preferencias)))
        self.limite_w, self.estados, self.preferencias = limite_w, estados, preferencias


def crear_servidor_control(puerto, casas, origenes):
    class Handler(BaseHTTPRequestHandler):
        def setup(self):
            self.request.settimeout(5)
            super().setup()

        def responder(self, status, data=None):
            cuerpo = json.dumps(data, ensure_ascii=False).encode("utf-8") if data is not None else b""
            self.send_response(status)
            origen = self.headers.get("Origin")
            if origen in origenes:
                self.send_header("Access-Control-Allow-Origin", origen)
            self.send_header("Vary", "Origin")
            self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
            self.send_header("Access-Control-Allow-Headers", "Content-Type")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(cuerpo)))
            self.end_headers()
            if cuerpo:
                self.wfile.write(cuerpo)

        def casa(self):
            port = self.server.server_port
            hosts = {f"localhost:{port}", f"127.0.0.1:{port}"}
            origen = self.headers.get("Origin")
            if self.headers.get("Host") not in hosts or (origen is not None and origen not in origenes):
                self.responder(403, {"error": "Origen de control no autorizado."})
                return None
            ruta = re.fullmatch(r"/api/casas/(CASA_\d{2})/cargas", self.path)
            casa = casas.get(ruta[1]) if ruta else None
            if casa is None:
                self.responder(404, {"error": "La vivienda no tiene control manual."})
            return casa

        def do_OPTIONS(self):
            if self.casa() is not None:
                self.responder(204)

        def do_GET(self):
            casa = self.casa()
            if casa is None:
                return
            estado = casa.estado_control()
            if estado["lectura"] is None:
                self.responder(503, {"error": "Esperando la primera lectura de la vivienda."})
            else:
                self.responder(200, estado)

        def do_POST(self):
            casa = self.casa()
            if casa is None:
                return
            if self.headers.get_content_type() != "application/json":
                self.responder(415, {"error": "El comando debe enviarse como JSON."})
                return
            try:
                longitud = int(self.headers.get("Content-Length", "0"))
                if not 0 < longitud <= 4096:
                    raise ValueError()
                datos = json.loads(self.rfile.read(longitud).decode("utf-8"))
                if not isinstance(datos, dict):
                    raise ValueError()
            except (ValueError, TimeoutError):
                self.responder(400, {"error": "Comando JSON inválido."})
                return
            try:
                status, resultado = casa.comando_control(datos)
            except sqlite3.Error:
                self.responder(503, {"error": "No se pudo guardar el cambio. Intentá nuevamente."})
                return
            self.responder(status, resultado)

        def log_message(self, formato, *args):
            pass

    return ThreadingHTTPServer(("127.0.0.1", puerto), Handler)

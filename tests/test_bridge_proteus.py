"""Pruebas del contrato entre el Arduino de Proteus y el sistema actual."""

import os
import sys
import unittest

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

import bridge_proteus as bp  # noqa: E402


class TestConfiguracion(unittest.TestCase):
    def test_parsea_dos_puertos_y_detecta_duplicados(self):
        ds = bp.parsear_dispositivos("COM9:CASA_01:Casa 1, COM11:CASA_02:Casa 2")
        self.assertEqual([(d.puerto, d.casa_id) for d in ds], [("COM9", "CASA_01"), ("COM11", "CASA_02")])
        with self.assertRaises(ValueError):
            bp.parsear_dispositivos("COM9:CASA_01:A,COM9:CASA_02:B")


class TestNormalizacion(unittest.TestCase):
    def setUp(self):
        self.dispositivo = bp.DispositivoSerie("COM9", "CASA_01", "Casa Proteus 1")
        self.original = {
            "casa_id": "GENERICA",
            "medicion": {
                "tension_v": 220.0,
                "corriente_a": 5.0,
                "consumo_w": 990.0,
                "factor_potencia": 0.9,
            },
            "alertas": {
                "pico_consumo": False,
                "sobrecorriente": False,
                "tension_critica": False,
            },
        }

    def test_completa_el_esquema_sin_inventar_frecuencia(self):
        p = bp.normalizar_payload(
            self.original, self.dispositivo, seq=7, intervalo_s=5,
            timestamp="2026-10-23T12:00:00+00:00",
        )
        self.assertEqual(p["casa_id"], "CASA_01")
        self.assertEqual(p["fuente"], "proteus_serial")
        self.assertEqual(p["seq"], 7)
        self.assertAlmostEqual(p["medicion"]["potencia_aparente_va"], 1100.0)
        self.assertGreater(p["medicion"]["potencia_reactiva_var"], 0)
        self.assertNotIn("frecuencia_hz", p["medicion"])

    def test_rechaza_medicion_incompleta(self):
        del self.original["medicion"]["corriente_a"]
        with self.assertRaises(ValueError):
            bp.normalizar_payload(self.original, self.dispositivo, 1, 5)

    def test_conserva_frecuencia_si_el_firmware_la_envia(self):
        self.original["medicion"]["frecuencia_hz"] = 49.95
        p = bp.normalizar_payload(self.original, self.dispositivo, 1, 5)
        self.assertEqual(p["medicion"]["frecuencia_hz"], 49.95)


class TestAlertas(unittest.TestCase):
    def test_publica_todas_las_banderas_del_firmware(self):
        original = {
            "medicion": {
                "tension_v": 260,
                "corriente_a": 19,
                "consumo_w": 6000,
                "factor_potencia": 0.9,
            },
            "alertas": {
                "pico_consumo": True,
                "sobrecorriente": True,
                "tension_critica": True,
            },
        }
        d = bp.DispositivoSerie("COM11", "CASA_02", "Casa 2")
        p = bp.normalizar_payload(original, d, 1, 5)
        tipos = {a["tipo"] for a in bp.crear_alertas(original, p)}
        self.assertEqual(tipos, {"PICO_CONSUMO", "SOBRECORRIENTE", "SOBRETENSION"})

    def test_repite_alerta_activa_solo_tras_el_cooldown(self):
        alerta = {"tipo": "SOBRETENSION"}
        publicar, activas, ultimos = bp.filtrar_alertas_repetidas(
            [alerta], set(), {}, ahora=100, repetir_s=60,
        )
        self.assertEqual(publicar, [alerta])
        publicar, activas, ultimos = bp.filtrar_alertas_repetidas(
            [alerta], activas, ultimos, ahora=120, repetir_s=60,
        )
        self.assertEqual(publicar, [])
        publicar, _, _ = bp.filtrar_alertas_repetidas(
            [alerta], activas, ultimos, ahora=160, repetir_s=60,
        )
        self.assertEqual(publicar, [alerta])


if __name__ == "__main__":
    unittest.main()

# Integración Proteus → dashboard

## Flujo de datos

```text
Arduino CASA 1 ─ COM8 ⇄ COM9 ┐
                              ├─ bridge_proteus.py ─ MQTT ─ subscriber_firebase.py ─ Firestore ─ dashboard
Arduino CASA 2 ─ COM10 ⇄ COM11┘

simulador_iot_v2.py ─ CASA_03…CASA_10 ────────────────────────────────┘
```

El puente identifica cada casa por el puerto serie, por eso ambos Arduinos pueden
usar el mismo firmware aunque este todavía envíe `"casa_id":"GENERICA"`.

## Configuración que queda aplicada

- Proteus, casa 1: `COMPIM = COM8`, 9600 baud.
- Python, casa 1: `COM9 → CASA_01`.
- Proteus, casa 2: `COMPIM = COM10`, 9600 baud.
- Python, casa 2: `COM11 → CASA_02`.
- VSPE: pares `COM8 ⇄ COM9` y `COM10 ⇄ COM11`.
- Intervalo de publicación hacia MQTT: 5 segundos.
- Una alerta que sigue activa se repite como máximo una vez por minuto.
- El simulador Python reserva `CASA_01` y `CASA_02` y genera `CASA_03` a `CASA_10`.
- `subscriber_firebase.py` es el único proceso que escribe en Firestore.

La configuración local está en `.env`. Ese archivo y la clave de Firebase están
ignorados por Git.

## Archivo que se carga en cada Arduino de Proteus

Usar en ambos Arduinos:

```text
arduino_code\medidor\build\arduino.avr.uno\medidor.ino.hex
```

El archivo `medidor.ino.with_bootloader.hex` también ejecuta el programa y es el
que está funcionando ahora, pero contiene además el bootloader, que Proteus no
necesita. Los otros artefactos tienen otra finalidad:

- `.eep`: solo EEPROM; está vacío en este proyecto.
- `.elf`: ejecutable con símbolos; útil para depurar.
- `.bin`: imagen binaria completa; no es el formato conveniente para el campo
  Program File del Arduino en este circuito.
- `.with_bootloader.hex`: aplicación más bootloader.

## Procesos necesarios

Con VSPE y la simulación de Proteus ya iniciados, abrir terminales en
`IoT-simulator` y ejecutar:

```powershell
python bridge_proteus.py
python subscriber_firebase.py
python simulador_iot_v2.py
```

En `iot-dashboard-pablo`:

```powershell
npm.cmd start
```

El dashboard queda en <http://localhost:3000/>. Las casas muestran una etiqueta
`PROTEUS` o `PYTHON` según la fuente de la lectura.

## Qué agrega el puente

El firmware actual envía tensión, corriente, consumo, factor de potencia y tres
banderas de alerta. `bridge_proteus.py` agrega:

- `casa_id` y nombre según el puerto;
- `timestamp`, `enviado_ts`, `seq` e `intervalo_s`;
- `fuente = proteus_serial`;
- potencia aparente y reactiva calculadas;
- alertas MQTT para pico de consumo, sobrecorriente y tensión crítica.

La frecuencia aparece como `—` en estas dos casas porque el firmware actual no
la mide. El puente no inventa ese valor.

## Diagnóstico rápido

- VSPE debe mostrar dos conexiones activas en cada par cuando Proteus y el puente
  están abiertos.
- Si aparece `Access is denied` para COM9 o COM11, otro proceso tiene abierto ese
  extremo del puerto. Cerrar los viejos `bridge_serial1.py` y
  `bridge_serial2.py`.
- No ejecutar el `bridge_firebase.py` del proyecto anterior: apunta a otro
  proyecto de Firebase y duplicaría la arquitectura actual.
- Si una casa de Proteus queda offline, comprobar que la simulación de Proteus
  siga corriendo y que no esté excesivamente atrasada por carga de CPU.

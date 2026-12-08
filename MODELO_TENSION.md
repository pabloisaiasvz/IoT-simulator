# Caída de tensión en las casas de Python

La fuente nominal entrega **220 V RMS**. El simulador aplica a la fuente las variaciones del escenario de red. Cada casa de Python (CASA_03 a CASA_10) calcula su propia caída con su resistencia de línea y sus cargas activas. Las lecturas de Proteus provienen del puente serie y conservan su tensión original.

Para cada lectura, el simulador busca el punto de funcionamiento que satisface estas relaciones:

```text
I = P(V_vivienda) / (V_vivienda × FP)
Caída = R × I
V_vivienda = V_fuente − Caída
```

El cálculo es monofásico, escalar y estacionario. Usa el factor de potencia global de la muestra y una resistencia equivalente. No modela fases, reactancia de línea ni picos de arranque. Los equipos resistivos siguen una relación cuadrática con la tensión, los motores una relación lineal aproximada y los equipos regulados mantienen su demanda respecto a la tensión hasta 160 V. Por debajo de 160 V, la potencia regulada del modelo cae cuadráticamente para evitar una demanda de corriente sin cota. Los factores de uso de cada equipo se conservan durante el cálculo de la muestra.

`medicion.tension_v` y `medicion.corriente_a` son resultados calculados en las lecturas que incluyen `medicion.modelo_tension`. El consumo publicado es la suma de los vatios redondeados de los equipos. Las ecuaciones se resuelven antes del redondeo de telemetría, por lo que pueden aparecer diferencias pequeñas al verificarlas con los valores que muestra el dashboard.

### Configuración y prueba manual

Cada casa usa **1,5 Ω** y un umbral de **195 V** por defecto. Para cambiar esos valores de forma independiente, usá su ID en el `.env` del simulador. Las variables existentes de CASA_03 siguen siendo válidas.

```env
CASA_03_RESISTENCIA_OHM=1.5
CASA_03_TENSION_BAJA_V=195
CASA_05_RESISTENCIA_OHM=2.0
CASA_05_TENSION_BAJA_V=200
```

La resistencia admite de 0 a 5 Ω. Con 0 Ω, la tensión de la vivienda coincide con la fuente. El umbral admite de 1 a 245 V y la alerta se activa cuando la tensión estimada es menor al umbral. Reiniciá el simulador para aplicar cambios.

1. Abrí el dashboard y seleccioná **Local comercial → Electrodomésticos**.
2. Con el horno apagado anotá la tensión de fuente, la corriente y la caída. En **Modelo eléctrico de la vivienda** podés comparar lecturas en los gráficos.
3. Subí el límite de potencia a 7.000 W y encendé el horno. Con una fuente comparable, la corriente y la caída aumentan y la tensión estimada baja. Apagalo para observar la recuperación.
4. Para ver el aviso con más facilidad, configurá temporalmente el umbral en 210 V y repetí la prueba sin el modo `DEMO_TENSION`. La proyección de un encendido y la lectura confirmada usan el mismo modelo. Una alerta por baja tensión deja disponibles los controles manuales.
5. En otra casa de Python, repetí la comparación con uno de sus equipos. Por ejemplo, seleccioná **Taller mecánico → Electrodomésticos** y encendé y apagá el compresor. Compará lecturas con la misma tensión de fuente.

# Control automático de CASA_03 a CASA_10

Cada vivienda simulada en Python empieza en modo manual si todavía no tiene un modo guardado. Para activarlo, seleccioná la vivienda y abrí **Electrodomésticos → Modo de control → Automático**. SQLite guarda el modo, el límite y los estados deseados y aplicados por vivienda. Cada controlador conserva sus últimas 30 decisiones durante la sesión y las registra en el log del simulador con el nivel INFO. Con Firestore habilitado, el puente también guarda las decisiones publicadas por MQTT en el historial de la vivienda. Las viviendas de Proteus (CASA_01 y CASA_02) quedan fuera del control de cargas.

| Vivienda | Cargas elegibles en orden de desconexión | Carga crítica |
|---|---|---|
| CASA_03 · Local comercial | Horno, aire, iluminación | Heladera |
| CASA_04 · Casa con paneles solares | Anafe, termotanque, bomba, luces | Heladera eficiente |
| CASA_05 · Taller mecánico | Soldadora, elevador, compresor, extractor | Iluminación del taller |
| CASA_06 · Familia numerosa | Horno, termotanque, lavarropas, luces | Heladera familiar |
| CASA_07 · Casa de fin de semana | Calefactor, anafe, bomba, luces | Frigobar |
| CASA_08 · Edificio de oficinas | Climatización, puestos informáticos, luces | Servidor de red |
| CASA_09 · Estudio / Home office | Pava, aire, luces, computadora | Router y red |
| CASA_10 · Local gastronómico | Cafetera, horno, luces, extractor | Freezer comercial |

El controlador evalúa cada muestra eléctrica y cada comando de modo, límite o equipo. Ante un exceso de potencia o tensión insuficiente, corta de menor a mayor prioridad, con desempate por ID y nuevo cálculo eléctrico tras cada corte. Si la fuente está por debajo del umbral, una reducción de carga no puede recuperar la tensión. Se informa esa condición y todavía se actúa si también hay exceso de potencia. Si el límite o la tensión son inalcanzables con las cargas protegidas conectadas, se informa la restricción pendiente. El usuario puede apagar una carga crítica de forma explícita.

Una carga cortada conserva su solicitud de encendido. La reposición se evalúa en las muestras periódicas. Espera al menos **15 s** desde el corte, repone a lo sumo una carga por evaluación y deja al menos **5 s** entre reposiciones. La proyección debe dejar **5 % de margen de potencia** y **3 V sobre el mínimo**. Se consideran primero las pendientes de mayor prioridad. Una solicitud cancelada deja de ser candidata. Al cambiar a manual se mantiene el estado aplicado y se cancelan las reposiciones pendientes. El tiempo de espera tras un reinicio se cuenta de nuevo para las cargas que seguían pendientes.

## Tareas y tiempos

- El hilo de la casa genera la muestra periódica y la entrega con operaciones sin espera a dos colas acotadas.
- El worker de control duerme en `Queue.get()`. Serializa muestras y comandos en orden FIFO y es el único que cambia el estado y SQLite. Cada POST recibe la confirmación mediante un `Future` individual. Un lector toma una referencia al último estado publicado sin esperar un cálculo.
- El publicador tiene su propia cola y su propio hilo. Emite telemetría periódica con el último estado aplicado, además de lecturas al confirmar decisiones. La recepción MQTT del subscriber corre aparte. Un cálculo lento no hace esperar al publicador por una decisión, y una publicación lenta no bloquea al controlador. Si una cola se llena se registra la omisión de una muestra o se devuelve 503 al comando.
- La cola sincroniza productores y consumidores mediante su mutex y sus condiciones internas. El `Future` señala que una orden puntual ya tiene resultado. Agregar un semáforo binario para volver a avisar que hay un elemento duplicaría la sincronización de la cola. Las prioridades de cargas ordenan decisiones del algoritmo y no son prioridades del planificador de Windows.
- Los tiempos se miden con reloj monotónico. **Evaluación** cubre la validación y el cálculo. **Aplicación** cubre la confirmación del estado y su escritura en SQLite cuando cambia. **Respuesta** mide desde la entrada a la cola hasta producir el resultado local. El objetivo de **250 ms** es de tiempo real blando. Se analiza comparando las respuestas observadas, incluido el tiempo de cola, contra ese objetivo. Para perturbaciones de red hay que sumar la espera hasta la próxima muestra, de hasta un intervalo en condiciones normales. El transporte MQTT y el refresco del navegador tienen latencias separadas.

## Demostración

1. Abrí **Local comercial → Electrodomésticos**. En modo manual y con fuente normal, poné un límite de **7.000 W**. Encendé la heladera, la iluminación y el aire. Dejá disponible el horno como carga adicional.
2. Activá **Automático** y bajá el límite a **450 W**. El aire pasa a **En espera**. Su solicitud continúa encendida y la heladera sigue conectada. En **Decisiones del controlador** se ven el motivo, los valores antes y después y los tres tiempos.
3. Subí el límite nuevamente a **7.000 W**. Luego de al menos **15 s** y una muestra con margen suficiente, el aire se repone. Para comprobar la cancelación, repetí el corte y pulsá **Cancelar** sobre el aire antes de subir el límite.
4. Bajá el límite a **50 W** con la heladera encendida. Se mantiene protegida y aparece la restricción pendiente.
5. Para probar la tensión de fuente, iniciá el simulador con `DEMO_TENSION=true`. Cuando la fuente pase a 188 V y el umbral sea 195 V, el controlador informa que la tensión de origen es insuficiente. El cambio de límite y el evento de red son perturbaciones del entorno que no requieren forzar un encendido prohibido en modo manual.

Para repetir la prueba en CASA_09, con la fuente normal y un límite de **3.000 W**, dejá encendidos únicamente el router y la computadora. Activá el modo automático y bajá el límite a **100 W**. La computadora queda en espera y el router permanece conectado. Volvé a **3.000 W** para observar la reposición y verificá que el modo y el límite de CASA_03 conservan sus propios valores.

# Caso real de Big Data en Netflix

## 1. Problema

### ¿Qué organización es y a qué se dedica?

Netflix

### ¿Qué decisión o qué problema quiere resolver con los datos?

Netflix busca resolver tres problemas críticos:

- **Personalización y retención (churn):** Decidir qué títulos, en qué orden e incluso con qué portada o tráiler mostrar a cada usuario para evitar la fatiga de elección y lograr que renueve su suscripción.
- **Inversión en contenido y precios:** Decidir qué series o películas originales producir o licenciar, y cómo adaptar precios y campañas de marketing por país frente a competidores como Disney+, Amazon Prime Video o HBO Max.
- **Eficiencia técnica del streaming:** Optimizar la entrega de vídeo en tiempo real para reducir tiempos de carga y evitar cortes de reproducción.

### ¿Qué pasaba antes, sin Big Data?

- No recomendaciones personalizadas.
- Los datos eran logisticos porque el DVD era fisico.
- inversión basada en intuición del equipo de netflix sin tener idea del consumidor.

En su etapa inicial de envío de DVD por correo, Netflix solo registraba datos logísticos (qué disco se enviaba y cuándo se devolvía) y puntuaciones explícitas de 1 a 5 estrellas, sin saber cuándo se veía realmente la película ni en qué minuto se abandonaba. Además, en la industria televisiva tradicional las decisiones de producción se basaban en la intuición de pocos directivos y en audímetros muestrales con alta demora, ofreciendo una programación única para toda la audiencia y asumiendo tasas de éxito en estrenos de apenas el 30 % al 35 %.

## 2. Datos

### ¿Qué datos usa y de qué fuentes salen?

Combinando ambas lecturas del caso, los datos provienen de tres fuentes principales:

- **Interacción y comportamiento del usuario** (apps en Smart TV, móviles, tablets, consolas y web): Historial de reproducción, pausas, rebobinados, abandonos, búsquedas, valoraciones, horario y ubicación geográfica.
- **Sistemas transaccionales y catálogo** (bases de datos internas de negocio): Información de facturación, suscripciones y metadatos de contenido (género, reparto, duración, idioma, etiquetas temáticas).
- **Calidad del servicio o QoS** (telemetría de dispositivos y red): Tipo de dispositivo, ancho de banda disponible, tiempos de carga (buffering) y errores de transmisión.

### ¿De qué familia es cada uno?

- **Estructurados:** Datos financieros, de facturación, planes de suscripción y tablas maestras de catálogo almacenados en bases de datos relacionales tradicionales (los que la Transcripción indica que se importan en lote).
- **Semiestructurados:** Flujos de eventos de interacción en tiempo real (mensajes en formato JSON/logs con identificador, timestamp y acción como play o pause), telemetría de red y etiquetas anidadas de metadatos.
- **No estructurados:** Archivos multimedia de vídeo y audio en distintas calidades, carátulas promocionales, tráileres, subtítulos de texto y comentarios externos en redes sociales.

### ¿Cuáles de las 5 V pesan más en este caso, y por qué? Cifras y estimación

- **Velocidad (la más diferencial):** Cada pausa, búsqueda o caída de ancho de banda debe procesarse en tiempo real para actualizar recomendaciones al instante y ajustar la calidad del streaming sin cortes.
- **Volumen:** Por su escala global al superar los 301,6 millones de suscriptores de pago al cierre de 2024 (con estimaciones de Ampere Analysis superiores a 310 millones en 2025).

**Cifras públicas con fuente:** La ingeniería de Netflix documentó en la arquitectura de su pipeline Keystone un volumen de 500.000 millones de eventos diarios (~1,3 PB/día) con picos de 8 millones de eventos y 24 GB por segundo sumando telemetría e interfaz (Fuente: Netflix TechBlog / Big Data Dummy). En análisis técnicos recientes centrados exclusivamente en eventos de reproducción en Apache Kafka, se reporta 1 PB diario (~12.000 millones de eventos al día y más de 100.000 eventos por segundo en hora punta) (Fuente: análisis de arquitectura de José Luis González, 2026).

**Estimación razonada («como las de clase»):** Si verificamos el orden de magnitud calculando solo la interacción de usuarios:

1. Partimos de 300 millones de cuentas; si el 50 % usa la plataforma un día medio, son 150 millones de cuentas activas/día.
2. Asumiendo 2 horas de consumo medio y 80 eventos por hora entre navegación, scroll, play, pausas y latidos (heartbeats) de calidad de vídeo (= 160 eventos/usuario/día), se generan 150 M × 160 = 24.000 millones de eventos diarios.
3. Si cada evento JSON pesa unos 2 KB, el volumen diario solo en clics y reproducción es de 24 × 10⁹ × 2 KB ≈ 48 TB/día (cifra que escala fácilmente hacia ~1 PB/día al sumar trazas de microservicios y diagnósticos de red). Concentrando el 40 % del tráfico en las 4 horas de prime time (14.400 s), la velocidad alcanza unos 667.000 eventos/segundo.

## 3. Tecnología

En el caso intervienen todas las capas del ecosistema Big Data bajo una arquitectura híbrida (batch + streaming). 

| Capa del ecosistema | Herramientas identificadas en el caso | Función principal |
|---|---|---|
| **Fuentes** | Apps cliente, red CDN y BD relacionales | Generan eventos de uso, telemetría y facturación |
| **Ingesta** | **Apache Kafka** y **Apache Sqoop** | Ingesta en tiempo real (*Kafka*) y por lotes (*Sqoop*) |
| **Almacenamiento** | **HDFS (Hadoop), DynamoDB, BigTable** | Repositorio central «fuente de verdad» y bases NoSQL |
| **Procesamiento** | **Apache Spark** | Limpieza, transformación y cálculo distribuido masivo |
| **Análisis y ML** | **Apache Hive** y **Python** (*Scikit-learn*, *Pandas*) | Consultas *ad-hoc* tipo SQL y modelos predictivos |
| **Servicio (Consulta)** | **Apache Cassandra** y **Elasticsearch** | Lectura de baja latencia para servir la app al instante |

## 4. Análisis

### ¿Qué tipo de análisis es?

Abarca los cuatro tipos de análisis de forma encadenada:

- **Descriptivo:** “Manel ha empezado a ver Juego de tronos”. Contabiliza qué se ha visto, cuánto tiempo y en qué países.
- **Diagnóstico:** “”. Analiza las causas de problemas operativos o de contenido (ej. cruzar abandonos de reproducción con métricas de red para saber si el usuario salió por aburrimiento o por fallos de buffering).
- **Predictivo:** predecir la afinidad de cada espectador con un título, anticipar el riesgo de baja (churn) y estimar la demanda de futuros estrenos originales.
- **Prescriptivo:** Automatiza la acción óptima sin intervención humana: personaliza al vuelo la interfaz de inicio de cada usuario y ajusta dinámicamente la calidad de transmisión de vídeo.

### ¿En qué peldaño de la escalera (dato → información → conocimiento → decisión) se crea el valor?

El valor real se captura en el cuarto peldaño: la **Decisión** (respaldada por la cultura Data Driven que destaca el Informe).

Un evento aislado en Kafka es solo un **dato** («pausa en el minuto 14»); agregado en HDFS/Hive se convierte en **información** («tasa de abandono del 40 % en el episodio 2»); modelado en Spark/Python genera **conocimiento** («este patrón anticipa cancelación de cuenta en usuarios nuevos»); pero el retorno económico solo nace cuando ese conocimiento dispara una **decisión** operativa o estratégica: reordenar en milisegundos el carrusel de recomendaciones desde Cassandra o aprobar el presupuesto de una nueva serie original.

## 5. Valor

### ¿Qué gana la organización y qué ganan las personas (clientes)?

- **La organización (Netflix):** Aumenta la retención y fidelización de clientes, reduce costes y riesgos financieros al producir contenido con demanda validada, optimiza su infraestructura de red y sostiene su ventaja competitiva global.
- **Las personas (clientes):** Ahorran tiempo de búsqueda ante un catálogo inabarcable, descubren títulos afines (incluso en otros idiomas) y disfrutan de una reproducción continua, rápida y sin interrupciones técnicas.

### ¿Cómo se mide ese valor? Cifras públicas con su fuente

Se mide mediante KPIs como la tasa de retención/cancelación, el peso del algoritmo sobre las horas vistas, la tasa de renovación de producciones propias y la latencia de carga.

- **80 %** del contenido reproducido en Netflix proviene del motor de recomendaciones y solo el 20 % de búsquedas manuales (Fuente: Transcripción del caso e informes de algoritmos de Netflix citados en STUCOM y DataCentric).
- **1.000 millones de dólares anuales** ahorrados al evitar cancelaciones de suscripciones gracias a la personalización y el Machine Learning (Fuente: estimación oficial publicada por los directivos de Netflix Carlos Gómez-Uribe y Neil Hunt, recogida por STUCOM).
- **~70 % de probabilidad de éxito** en sus producciones originales guiadas por datos, el doble que el 30-35 % habitual en la televisión tradicional (Fuente: análisis del caso House of Cards en STUCOM).

## 6. Riesgos

### ¿Hay datos personales? ¿Alguno de categoría especial?

**Sí hay datos personales:** Datos identificativos y de facturación, dirección IP, identificadores de dispositivo, ubicación y un historial exhaustivo de hábitos horarios y de consumo vinculados a una persona física.

**¿Categoría especial (art. 9 RGPD)?** No se recogen de forma directa, pero existe riesgo de inferencia indirecta: un análisis detallado del historial audiovisual (documentales políticos, religiosos, de salud mental o contenidos LGTBIQ+) permite deducir ideología, creencias u orientación sexual, por lo que requiere medidas reforzadas de protección.

### ¿Qué principios del RGPD son más importantes en este caso?

- **Transparencia y limitación de la finalidad:** Explicar claramente cómo opera el perfilado de recomendaciones y no reutilizar esos hábitos para fines ajenos sin base legal.
- **Minimización de datos y limitación del plazo de conservación:** No retener indefinidamente cada microevento identificable cuando para entrenar modelos bastan datos agregados o seudonimizados.
- **Integridad y confidencialidad (seguridad):** Cifrado y control estricto de accesos sobre el repositorio central (HDFS/nube) y los datos de pago importados.

### ¿Puede haber sesgos? ¿A quién podrían perjudicar?

- **Sesgo de popularidad:** Al premiar lo que genera retención inmediata, el algoritmo puede encerrar al espectador en contenidos repetitivos e invisibilizar a productoras independientes, cine de autor o creadores de nicho (sesgo de exposición).
- **Sesgo histórico en nuevas producciones:** Financiar obras basándose únicamente en patrones de éxito pasados puede penalizar propuestas artísticas innovadoras o a colectivos históricamente infrarrepresentados.
- **Ruido por perfiles compartidos:** Si varias personas ven contenido en un mismo perfil, el sistema mezcla señales contradictorias y degrada la personalización.

### ¿Qué pasa si el sistema se equivoca?

No genera daños físicos ni vulnera derechos vitales (como ocurriría en medicina o crédito bancario), pero sí provoca tres impactos claros:

- **En el cliente:** Frustración al recibir sugerencias irrelevantes, sensación de que «no hay nada que ver» y eventual baja del servicio.
- **En el negocio:** Pérdidas millonarias si un modelo predictivo sobreestima el éxito de una superproducción que luego fracasa en audiencia.
- **En la operación técnica:** Buffering, caídas de resolución o saturación de servidores durante estrenos de alta demanda simultánea.


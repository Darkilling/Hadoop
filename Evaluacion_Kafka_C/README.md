# Evaluación Final Práctica - Forma C: Pipeline Bicing (Kafka + Apache Spark)

## Identificación del Estudiante
- **Nombre:** Luis Felipe Canales Ceballos
- **Carrera:** Ingeniería en Informática — INACAP (Sede Renca)
- **Usuario GitHub:** `Darkilling`

## Dashboard de Looker Studio
- **URL Pública:** https://datastudio.google.com/s/jAhGssLrSE0

## Estructura del Proyecto en GitHub
- `productor_citybikes.py`: Productor que ingesta datos de estaciones Bicing y los publica en el tópico de Kafka (`bicing_saturacion_Darkilling`).
- `procesamiento_spark.py`: Consumidor y procesador en Apache Spark (Structured Streaming + deduplicación por `last_reported` quedándose con la última observación por estación) que calcula los indicadores y guarda `resultados/indicadores.json`.
- `resultados/indicadores.json`: Indicadores finales (`total_estaciones`, `estaciones_sin_espacios_libres`, `estaciones_con_espacios_libres` y `porcentaje_estaciones_sin_espacios_libres`).
- `evidencias/kafka.png`: Evidencia de Kafka.
- `evidencias/spark.png`: Evidencia de la ejecución en Spark.
- `README.md`: Documentación general y guía de ejecución.

## Cómo Ejecutar los Programas

### 1. Productor (`productor_citybikes.py`)
Con el broker de Kafka (`172.27.1.16:9092` en la red `hadoop_net_pet`) activo en EC2:

```bash
python3 productor_citybikes.py
```

### 2. Procesamiento en Spark (`procesamiento_spark.py`)
Ejecutar con `spark-submit` usando el paquete de Kafka para Spark 2.4 (`org.apache.spark:spark-sql-kafka-0-10_2.11:2.4.0`):

```bash
docker run --rm -it \
  --network hadoop_net_pet \
  -v ~/Hadoop/Evaluacion_Kafka_C:/app \
  -w /app \
  -e KAFKA_BOOTSTRAP_SERVERS="172.27.1.16:9092" \
  -e SPARK_CHECKPOINT_DIR="/tmp/checkpoint_evaluacion_kafka_c_darkilling" \
  -e OUTPUT_JSON_PATH="/app/resultados/indicadores.json" \
  -e STREAM_SECONDS="20" \
  bde2020/spark-master:2.4.0-hadoop2.7 \
  /spark/bin/spark-submit \
    --master local[*] \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.11:2.4.0 \
    /app/procesamiento_spark.py
```

## Notas de Seguridad y Repositorio
- Los archivos se encuentran disponibles individualmente en el repositorio.
- No se incluyen credenciales, contraseñas, tokens, archivos `.pem` ni archivos de entornos virtuales Python.
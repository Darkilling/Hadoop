# -*- coding: utf-8 -*-
import json
import os
from datetime import datetime
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, LongType, StringType, StructField, StructType
from pyspark.sql.window import Window

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "172.27.1.16:9092")
TOPIC = "bicing_saturacion_Darkilling"
CHECKPOINT_DIR = os.getenv("SPARK_CHECKPOINT_DIR", "/tmp/checkpoint_evaluacion_kafka_c_darkilling")
OUTPUT_JSON = os.getenv("OUTPUT_JSON_PATH", "/app/resultados/indicadores.json")
STREAM_SECONDS = int(os.getenv("STREAM_SECONDS", "20"))

ESQUEMA_BICING = StructType([
    StructField("station_id", StringType(), True),
    StructField("num_bikes_available", IntegerType(), True),
    StructField("num_docks_available", IntegerType(), True),
    StructField("last_reported", LongType(), True),
    StructField("fecha_consulta_utc", StringType(), True),
])


def construir_spark():
    spark = (
        SparkSession.builder
        .appName("EvaluacionKafkaFormaC_Bicing_Darkilling")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def ejecutar_streaming(spark, segundos):
    print("=== Iniciando Spark Structured Streaming desde topico '{}' ({}) ===".format(TOPIC, BOOTSTRAP_SERVERS))
    print("Checkpoint exclusivo: {}".format(CHECKPOINT_DIR))

    df_kafka = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP_SERVERS)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")
        .load()
    )

    df_parsed = (
        df_kafka
        .select(
            F.col("partition").cast("int").alias("kafka_partition"),
            F.col("offset").cast("long").alias("kafka_offset"),
            F.from_json(F.col("value").cast("string"), ESQUEMA_BICING).alias("data"),
        )
        .select(
            "kafka_partition",
            "kafka_offset",
            F.col("data.station_id").alias("station_id"),
            F.col("data.num_bikes_available").alias("num_bikes_available"),
            F.col("data.num_docks_available").alias("num_docks_available"),
            F.col("data.last_reported").alias("last_reported"),
            F.col("data.fecha_consulta_utc").alias("fecha_consulta_utc"),
        )
        .filter(F.col("station_id").isNotNull())
    )

    query = (
        df_parsed.writeStream
        .outputMode("append")
        .format("memory")
        .queryName("bicing_stream_mem")
        .option("checkpointLocation", CHECKPOINT_DIR)
        .start()
    )

    query.processAllAvailable()
    spark.streams.awaitAnyTermination(segundos)

    df_mem = spark.sql("SELECT COUNT(*) AS total_mensajes_leidos FROM bicing_stream_mem")
    df_mem.show(truncate=False)

    query.stop()
    print("=== Streaming detenido tras consumir lote inicial/NRT ===")


def calcular_y_guardar_indicadores(spark, ruta_salida):
    df_raw = (
        spark.read
        .format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP_SERVERS)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")
        .option("endingOffsets", "latest")
        .load()
    )

    df_estaciones = (
        df_raw
        .select(
            F.from_json(F.col("value").cast("string"), ESQUEMA_BICING).alias("data"),
            F.col("offset").cast("long").alias("_offset"),
        )
        .select(
            F.col("data.station_id").alias("station_id"),
            F.col("data.num_bikes_available").alias("num_bikes_available"),
            F.col("data.num_docks_available").alias("num_docks_available"),
            F.col("data.last_reported").alias("last_reported"),
            F.col("data.fecha_consulta_utc").alias("fecha_consulta_utc"),
            F.col("_offset"),
        )
        .filter(F.col("station_id").isNotNull())
    )

    ventana = Window.partitionBy("station_id").orderBy(
        F.col("last_reported").desc_nulls_last(),
        F.col("_offset").desc(),
    )

    df_ultimas = (
        df_estaciones
        .withColumn("rn", F.row_number().over(ventana))
        .filter(F.col("rn") == 1)
        .drop("rn", "_offset")
        .cache()
    )

    resumen = df_ultimas.agg(
        F.count("*").alias("total_estaciones"),
        F.sum(F.when(F.col("num_docks_available") == 0, 1).otherwise(0)).alias("estaciones_sin_espacios_libres"),
        F.sum(F.when(F.col("num_docks_available") > 0, 1).otherwise(0)).alias("estaciones_con_espacios_libres"),
    ).collect()[0]

    total_estaciones = int(resumen["total_estaciones"] or 0)
    sin_espacios = int(resumen["estaciones_sin_espacios_libres"] or 0)
    con_espacios = int(resumen["estaciones_con_espacios_libres"] or 0)
    fecha_calculo = datetime.utcnow().isoformat() + "Z"

    if total_estaciones > 0:
        porcentaje_sin_espacios = round((float(sin_espacios) / float(total_estaciones)) * 100.0, 2)
    else:
        porcentaje_sin_espacios = None

    resultado = {
        "fecha_calculo": fecha_calculo,
        "total_estaciones": total_estaciones,
        "estaciones_sin_espacios_libres": sin_espacios,
        "estaciones_con_espacios_libres": con_espacios,
        "porcentaje_estaciones_sin_espacios_libres": porcentaje_sin_espacios,
    }

    print("=== Indicadores calculados en Spark (ultima observacion por estacion) ===")
    print(json.dumps(resultado, indent=2))

    carpeta = os.path.dirname(ruta_salida)
    if carpeta and not os.path.exists(carpeta):
        os.makedirs(carpeta)

    with open(ruta_salida, "w") as f:
        json.dump(resultado, f, indent=2)

    print("Archivo JSON guardado en: {}".format(ruta_salida))
    df_ultimas.unpersist()
    return resultado


def main():
    spark = construir_spark()
    try:
        ejecutar_streaming(spark, STREAM_SECONDS)
        calcular_y_guardar_indicadores(spark, OUTPUT_JSON)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

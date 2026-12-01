# -*- coding: utf-8 -*-
"""
Procesamiento Spark de estaciones Citybikes (Bicing Barcelona)

Se ejecuta dentro del contenedor spark-master (Spark 2.4.0 / Scala 2.11).
Compatible con Python 2.7 y 3.

Dos modos:

  captura      Spark Structured Streaming lee el topico Kafka, interpreta el
               JSON con un esquema explicito y guarda cada observacion en
               archivos JSON (con checkpoint propio). Muestra los micro-lotes
               en consola. Se detiene con Ctrl+C.

  indicadores  Analisis por lotes sobre los JSON capturados: conserva la
               observacion MAS RECIENTE de cada estacion (para no contar una
               estacion varias veces) y calcula los indicadores.

Uso:
  spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.11:2.4.0 \
      procesamiento_spark.py captura
  spark-submit procesamiento_spark.py indicadores
"""
from __future__ import print_function

import os
import sys

from pyspark.sql import SparkSession, Window
from pyspark.sql.functions import (
    col, from_json, row_number, count, lit, when, date_format,
    current_timestamp, sum as sum_, round as round_
)
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, LongType
)

BROKER = os.getenv("KAFKA_BOOTSTRAP_SPARK", "kafka:9092")
TOPICO = os.getenv("KAFKA_TOPIC", "citybikes_bicing")
EVENTOS = os.getenv("SALIDA_EVENTOS", "/tmp/citybikes_eventos")
CHECKPOINT = os.getenv("SPARK_CHECKPOINT", "/tmp/checkpoint_citybikes")
DESTINO = os.getenv("DESTINO", "/tmp/citybikes_resultados")

# Esquema explicito del mensaje publicado por productor_citybikes.py
ESQUEMA = StructType([
    StructField("station_id", StringType()),
    StructField("num_bikes_available", IntegerType()),
    StructField("num_docks_available", IntegerType()),
    StructField("last_reported", LongType()),
    StructField("fecha_consulta", LongType())
])


def crear_sesion(nombre):
    spark = (SparkSession.builder
             .appName(nombre)
             .config("spark.sql.session.timeZone", "America/Santiago")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def campos_validos(df):
    return df.filter(
        col("station_id").isNotNull()
        & col("num_bikes_available").isNotNull()
        & col("num_docks_available").isNotNull()
        & col("last_reported").isNotNull()
    )


def captura():
    """Structured Streaming: Kafka -> esquema explicito -> archivos JSON."""
    spark = crear_sesion("Citybikes_Captura_NRT")

    entrada = (spark.readStream
               .format("kafka")
               .option("kafka.bootstrap.servers", BROKER)
               .option("subscribe", TOPICO)
               .option("startingOffsets", "earliest")
               .load())

    # value llega en binario: se convierte a texto y se interpreta con el esquema
    observaciones = campos_validos(
        entrada.select(
            col("partition").alias("particion"),
            col("offset"),
            from_json(col("value").cast("string"), ESQUEMA).alias("r"))
        .select("particion", "offset", "r.*"))

    # Consulta 1: persistencia JSON (checkpoint propio)
    a_json = (observaciones.writeStream
              .format("json")
              .outputMode("append")
              .option("path", EVENTOS)
              .option("checkpointLocation", CHECKPOINT)
              .start())

    # Consulta 2: visualizacion de los micro-lotes (checkpoint independiente)
    a_consola = (observaciones.writeStream
                 .format("console")
                 .outputMode("append")
                 .option("truncate", "false")
                 .option("numRows", "10")
                 .option("checkpointLocation", CHECKPOINT + "_consola")
                 .start())

    print("Captura activa. Topico: {} | Salida: {} | Checkpoint: {}".format(
        TOPICO, EVENTOS, CHECKPOINT))
    try:
        spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        print("Captura detenida por el usuario.")
    finally:
        for consulta in (a_json, a_consola):
            if consulta.isActive:
                consulta.stop()
        spark.stop()


def indicadores():
    """Batch: observacion mas reciente por estacion -> indicadores -> JSON/CSV."""
    spark = crear_sesion("Citybikes_Indicadores")

    registros = campos_validos(spark.read.json(EVENTOS))

    # Una misma estacion aparece en varias consultas: se conserva solo su
    # observacion mas reciente (mayor last_reported; desempate por la consulta
    # mas nueva y por offset, valido porque la misma clave va a la misma particion)
    ventana = Window.partitionBy("station_id").orderBy(
        col("last_reported").desc(),
        col("fecha_consulta").desc(),
        col("offset").desc())
    ultimas = (registros
               .withColumn("fila", row_number().over(ventana))
               .filter(col("fila") == 1)
               .drop("fila"))

    totales = ultimas.agg(
        count("station_id").alias("estaciones_analizadas"),
        sum_("num_bikes_available").alias("total_bicicletas_disponibles"),
        sum_("num_docks_available").alias("total_espacios_libres"))

    # Fecha del corte calculada UNA sola vez, para que consola, JSON y CSV coincidan
    fecha_calculo = spark.range(1).select(
        date_format(current_timestamp(), "yyyy-MM-dd HH:mm:ss")).first()[0]

    capacidad = col("total_bicicletas_disponibles") + col("total_espacios_libres")
    resultado = totales.select(
        lit(fecha_calculo).alias("fecha_calculo"),
        col("estaciones_analizadas"),
        col("total_bicicletas_disponibles"),
        col("total_espacios_libres"),
        round_(when(capacidad > 0,
                    col("total_bicicletas_disponibles") * 100.0 / capacidad),
               2).alias("porcentaje_ocupacion"))

    # Tabla auxiliar para el grafico comparativo del dashboard
    comparacion = (resultado.select(
        lit("Bicicletas disponibles").alias("categoria"),
        col("total_bicicletas_disponibles").alias("cantidad"))
        .union(resultado.select(
            lit("Espacios libres").alias("categoria"),
            col("total_espacios_libres").alias("cantidad"))))

    print("=== INDICADORES CITYBIKES (BICING BARCELONA) ===")
    resultado.show(truncate=False)
    print("=== COMPARACION ===")
    comparacion.show(truncate=False)
    print("Observaciones validas leidas:", registros.count())
    print("Estaciones unicas consideradas:", ultimas.count())

    resultado.coalesce(1).write.mode("overwrite").json(DESTINO + "/indicadores_json")
    (resultado.coalesce(1).write.mode("overwrite")
     .option("header", "true").csv(DESTINO + "/indicadores_csv"))
    (comparacion.coalesce(1).write.mode("overwrite")
     .option("header", "true").csv(DESTINO + "/comparacion_csv"))
    print("Resultados guardados en", DESTINO)
    spark.stop()


if __name__ == "__main__":
    modo = sys.argv[1] if len(sys.argv) > 1 else "captura"
    if modo == "captura":
        captura()
    elif modo == "indicadores":
        indicadores()
    else:
        print("Modo no reconocido. Use: captura | indicadores")
        sys.exit(1)

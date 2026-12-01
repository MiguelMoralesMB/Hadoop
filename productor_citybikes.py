# -*- coding: utf-8 -*-
"""
Productor Citybikes (Bicing Barcelona) -> Apache Kafka

Consulta periodicamente la API GBFS de Citybikes y publica cada estacion
como un mensaje JSON independiente en Kafka, usando station_id como clave.

Se ejecuta en el equipo anfitrion (Python 3 + requests + kafka-python).

Variables de entorno opcionales:
  KAFKA_BOOTSTRAP_HOST  broker visto desde el anfitrion (defecto localhost:9092)
  KAFKA_TOPIC           topico de destino            (defecto citybikes_bicing)
  INTERVALO_SEG         segundos entre consultas     (defecto 60)
  CICLOS                cantidad de consultas; 0 = hasta Ctrl+C (defecto 3)
"""
import json
import os
import time
from collections import Counter
from datetime import datetime

import requests
from kafka import KafkaProducer

URL = "https://api.citybik.es/gbfs/2/bicing/station_status.json"
BROKER = os.getenv("KAFKA_BOOTSTRAP_HOST", "localhost:9092")
TOPICO = os.getenv("KAFKA_TOPIC", "citybikes_bicing")
INTERVALO_SEG = int(os.getenv("INTERVALO_SEG", "60"))
CICLOS = int(os.getenv("CICLOS", "3"))


def consultar_api():
    """Devuelve la lista de estaciones (data.stations) de la respuesta GBFS."""
    respuesta = requests.get(URL, timeout=20)
    respuesta.raise_for_status()
    datos = respuesta.json()
    return (datos.get("data") or {}).get("stations") or []


def transformar(estacion, fecha_consulta):
    """Convierte una estacion GBFS en el mensaje JSON que se publica en Kafka.
    Devuelve None si faltan campos esenciales."""
    station_id = estacion.get("station_id")
    bicis = estacion.get("num_bikes_available")
    espacios = estacion.get("num_docks_available")
    reportado = estacion.get("last_reported")
    if station_id is None or bicis is None or espacios is None or reportado is None:
        return None
    return {
        "station_id": str(station_id),
        "num_bikes_available": int(bicis),
        "num_docks_available": int(espacios),
        "last_reported": int(reportado),      # segundos Unix, informado por la API
        "fecha_consulta": int(fecha_consulta)  # segundos Unix, momento de la consulta
    }


def publicar_ciclo(productor, numero):
    estaciones = consultar_api()
    fecha_consulta = time.time()
    print("\n=== Ciclo {} | {} | estaciones recibidas desde la API: {} ===".format(
        numero, datetime.now().strftime("%Y-%m-%d %H:%M:%S"), len(estaciones)))

    publicados, descartados = 0, 0
    por_particion = Counter()
    for estacion in estaciones:
        registro = transformar(estacion, fecha_consulta)
        if registro is None:
            descartados += 1
            continue
        confirmacion = productor.send(
            TOPICO, key=registro["station_id"], value=registro
        ).get(timeout=20)
        publicados += 1
        por_particion[confirmacion.partition] += 1
        print("Publicado: {} | bicis={} | espacios={} | particion={} | offset={}".format(
            registro["station_id"], registro["num_bikes_available"],
            registro["num_docks_available"], confirmacion.partition, confirmacion.offset))

    productor.flush()
    print("Ciclo {}: publicados={} | descartados={} | por particion={}".format(
        numero, publicados, descartados, dict(sorted(por_particion.items()))))
    return publicados


def main():
    productor = KafkaProducer(
        bootstrap_servers=BROKER,
        key_serializer=lambda clave: clave.encode("utf-8"),
        value_serializer=lambda valor: json.dumps(valor, ensure_ascii=False).encode("utf-8"),
        acks="all"
    )
    print("Broker: {} | Topico: {} | Intervalo: {} s | Ciclos: {}".format(
        BROKER, TOPICO, INTERVALO_SEG, CICLOS if CICLOS > 0 else "infinito"))

    total, numero = 0, 0
    try:
        while CICLOS <= 0 or numero < CICLOS:
            numero += 1
            try:
                total += publicar_ciclo(productor, numero)
            except requests.RequestException as error:
                # Un fallo puntual de la API no detiene la captura periodica
                print("Error consultando la API en el ciclo {}: {}".format(numero, error))
            if CICLOS <= 0 or numero < CICLOS:
                print("Esperando {} s para la siguiente consulta...".format(INTERVALO_SEG))
                time.sleep(INTERVALO_SEG)
    except KeyboardInterrupt:
        print("\nCaptura detenida por el usuario.")
    finally:
        productor.flush()
        productor.close()
    print("Publicacion finalizada. Ciclos: {} | Total publicado: {}".format(numero, total))


if __name__ == "__main__":
    main()

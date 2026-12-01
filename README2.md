# Evaluación Final Práctica — Apache Kafka y Spark Structured Streaming

**Estudiante:** Miguel Ángel Morales Basualto
**Asignatura:** Big Data — INACAP
**Dashboard Looker Studio:** no alcanzado (ver *Estado de la entrega*)

## Flujo diseñado

```text
API Citybikes (Bicing Barcelona) → productor_citybikes.py → Kafka (citybikes_bicing, 3 particiones)
→ Spark Structured Streaming (captura JSON + checkpoint propio) → Spark batch (indicadores)
→ resultados/indicadores.json → Google Sheets → Looker Studio
```

- **Fuente:** `https://api.citybik.es/gbfs/2/bicing/station_status.json` (estaciones en `data.stations`).
- **Tópico:** `citybikes_bicing` — 3 particiones, factor de replicación 1. Clave del mensaje: `station_id`.
- **Productor:** consulta la API periódicamente (3 ciclos, cada 60 s) y publica cada estación como un JSON independiente, mostrando la partición y el offset confirmados.
- **Spark (modo `captura`):** Structured Streaming lee el tópico, interpreta el JSON con un esquema explícito y guarda las observaciones en JSON con checkpoint propio (`/tmp/checkpoint_citybikes`).
- **Spark (modo `indicadores`):** una misma estación aparece en cada consulta, por lo que se conserva solo su **observación más reciente** (`row_number()` por `station_id`, ordenado por `last_reported` descendente). Calcula estaciones analizadas, total de bicicletas, total de espacios libres y la ocupación: bicicletas / (bicicletas + espacios) × 100.

## Estado de la entrega

| Etapa | Estado |
|---|---|
| Fork y carpeta `Evaluacion_Kafka` | Completado |
| Kafka y Spark operativos (`docker ps`) | Completado |
| Tópico `citybikes_bicing` (3 particiones, RF 1) | Completado — ver `evidencias/kafka.png` |
| Consulta a la API Citybikes | Completado — 547 estaciones recibidas |
| Publicación en Kafka desde el anfitrión | **Bloqueado**: `KafkaTimeoutError: Failed to update metadata` |
| Captura Spark, indicadores, JSON y dashboard | Pendiente (dependen de la publicación) |

**Diagnóstico del bloqueo:** el puerto del broker responde desde el anfitrión (`nc -zv 172.27.1.16 9092` → *succeeded*), pero el cliente `kafka-python` no obtiene metadatos. Es el problema de `advertised.listeners` descrito en la Guía 0: el broker anuncia una dirección que el anfitrión EC2 no puede resolver. La solución pendiente es identificar la dirección anunciada (`kafka-broker-api-versions --bootstrap-server localhost:9092`) y hacerla resoluble desde el anfitrión, o ejecutar el productor en la misma red Docker que Kafka.

No se incluye `resultados/indicadores.json` porque no se generaron indicadores reales; no se publican valores inventados.

## Cómo ejecutar

```bash
# 1. Tópico
sudo docker exec kafka bash -lc 'kafka-topics --bootstrap-server localhost:9092 --create --if-not-exists --topic citybikes_bicing --partitions 3 --replication-factor 1'

# 2. Programa Spark al contenedor
sudo docker cp procesamiento_spark.py spark-master:/tmp/procesamiento_spark.py

# 3. Terminal 1 — captura NRT (Ctrl+C para detener)
sudo docker exec -it spark-master bash -lc '/spark/bin/spark-submit --master "local[2]" --packages org.apache.spark:spark-sql-kafka-0-10_2.11:2.4.0 /tmp/procesamiento_spark.py captura'

# 4. Terminal 2 — productor (entorno virtual con requests y kafka-python)
KAFKA_BOOTSTRAP_HOST=<broker_accesible>:9092 python3 productor_citybikes.py

# 5. Indicadores y recuperación del JSON
sudo docker exec -it spark-master bash -lc '/spark/bin/spark-submit --master "local[2]" /tmp/procesamiento_spark.py indicadores'
sudo docker cp spark-master:/tmp/citybikes_resultados/. ~/citybikes_resultados/
cp ~/citybikes_resultados/indicadores_json/part-*.json resultados/indicadores.json
```

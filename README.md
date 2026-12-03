# Práctica Big Data Aplicado: Procesamiento Batch y Streaming con HDFS, Kafka y Spark SQL

Implementación de una arquitectura de datos híbrida sobre contenedores Docker (`namenode`, `kafka`, `spark-master`, `spark-worker`) que combina procesamiento analítico *batch* mediante Spark SQL puro y procesamiento continuo (*Structured Streaming*) desde Apache Kafka con persistencia en formato Parquet sobre HDFS.

## Estructura del Repositorio

- `sql/etl_logistica.sql`: Script 100 % Spark SQL para ingesta, limpieza, particionado en Parquet y análisis de planes de ejecución (`EXPLAIN EXTENDED`).
- `src/streaming_alertas_sql.py`: Aplicación PySpark de *Structured Streaming* con patrón híbrido (`createOrReplaceTempView` + `spark.sql` + `from_json`) y tolerancia a fallos mediante *checkpointing*.
- `docs/informe_evidencias.pdf`: Informe técnico con las evidencias E1–E5 comentadas y referencias en formato IEEE.
- `.gitignore`: Exclusión de metadatos, `metastore_db/`, `spark-warehouse/`, logs y cachés.

---

## Guía de Despliegue y Ejecución

### Fase 1: Procesamiento Batch con Spark SQL (`etl_logistica.sql`)

1. Copiar el script SQL al contenedor de Spark y ejecutarlo con `spark-sql`:
   ```bash
   docker cp sql/etl_logistica.sql spark-master:/tmp/etl_logistica.sql
   docker exec -it spark-master /opt/spark/bin/spark-sql -f /tmp/etl_logistica.sql
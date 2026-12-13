# Refuerzo Spark SQL: cuarentena, enriquecimiento *Stream-Static* y optimización de *joins*

**Pareja (pair programming):** Pablo Jiménez Fuentes · Virgilio Alejandro Valle
**Módulo:** Sistemas de Big Data, IABD. Clúster Docker con HDFS, Kafka (KRaft) y Spark 3.5.3.

Ficheros nuevos: [`sql/auditoria_calidad.sql`](sql/auditoria_calidad.sql), [`src/streaming_enriquecido_sql.py`](src/streaming_enriquecido_sql.py), `REFUERZO.md` y `docs/refuerzo/img/`.

## Bloque 1: Capa de cuarentena (E1)

`auditoria_calidad.sql` lee `/datos/raw/telemetria_envios.csv`. Guarda en Parquet, dentro de `/datos/cuarentena/batch_rechazados/`, los registros con `temperatura_c IS NULL OR retraso_min < 0`, junto con un `motivo_rechazo` calculado con `CASE WHEN` (`MULTIPLE`, `TEMP_NULA` o `RETRASO_NEGATIVO`). Después calcula el KPI de integridad, todo en Spark SQL declarativo [1].

```powershell
docker exec namenode hdfs dfs -mkdir -p /datos/cuarentena/batch_rechazados/
docker cp sql/auditoria_calidad.sql spark-master:/tmp/auditoria_calidad.sql
docker exec -it spark-master /opt/spark/bin/spark-sql -f /tmp/auditoria_calidad.sql
```

![E1 - KPI de integridad](docs/refuerzo/img/e1_kpi_integridad.png)

**Resultado:** 500 registros leídos, 450 válidos y 50 en cuarentena, con un **90.00 %** de integridad. Los 450 válidos coinciden con los del ETL de la práctica anterior.

```text
$ hdfs dfs -ls /datos/cuarentena/batch_rechazados/
Found 2 items
-rw-r--r--   3 spark supergroup     0 2026-12-10 18:27 /datos/cuarentena/batch_rechazados/_SUCCESS
-rw-r--r--   3 spark supergroup  4126 2026-12-10 18:27 /datos/cuarentena/batch_rechazados/part-00000-43bfc658-b6cc-4d60-bc80-acf71d834820-c000.snappy.parquet
```

## Bloque 2: Enriquecimiento *Stream-Static* (E2)

`streaming_enriquecido_sql.py` aplica el patrón híbrido de Structured Streaming [5]:
- El Parquet `/datos/curated/resumen_rutas/` se registra como la vista `catalogo_rutas`.
- El topic `telemetria-sensores` se registra como la vista `kafka_raw`.
- Toda la lógica se resuelve dentro de `spark.sql(...)`: `from_json`, el filtro `> 8.0`, el **LEFT JOIN** por `id_ruta`, `desviacion_c` y `nivel_alerta`.
- La salida se escribe en *append* en `/datos/alertas_enriquecidas/`, con `checkpointLocation` en `/checkpoints/alertas_enriquecidas/`.

```powershell
docker exec namenode hdfs dfs -mkdir -p /datos/alertas_enriquecidas/ /checkpoints/alertas_enriquecidas/
docker cp src/streaming_enriquecido_sql.py spark-master:/tmp/streaming_enriquecido_sql.py
docker exec -w /tmp spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 `
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 --conf spark.jars.ivy=/tmp/.ivy2 `
  /tmp/streaming_enriquecido_sql.py
```

Se emiten 5 eventos de prueba:
- Dos por debajo de 8 °C, que el filtro descarta.
- Una alerta ALTA.
- Una alerta CRITICA, por encima de 12 °C.
- Una con la ruta inexistente `RUTA-X99`.

![Eventos emitidos](docs/refuerzo/img/b2_eventos_emitidos.png)

![E2 - Lectura de /datos/alertas_enriquecidas/](docs/refuerzo/img/e2_consulta_alertas.png)

El **LEFT JOIN** conserva la alerta de `RUTA-X99` con `zona` y `desviacion_c` a `NULL`. Un INNER JOIN la habría perdido. Las desviaciones se calculan sobre la media histórica de cada ruta: 9.6 − 5.18 = 4.42 (ALTA) y 13.2 − 4.82 = 8.38 (CRITICA).

## Bloque 3: Auditoría en Catalyst y en la Spark Web UI (E3)

El plan se obtiene con `query.explain(True)`, que equivale a `EXPLAIN EXTENDED`, sobre el último micro-lote ejecutado. Extracto del **Physical Plan**:

```text
*(2) Project [id_envio, id_ruta, zona, temperatura_c, temp_media_c, round(...) AS desviacion_c, CASE WHEN ... AS nivel_alerta, marca_tiempo]
+- *(2) BroadcastHashJoin [id_ruta#35], [id_ruta#0], LeftOuter, BuildRight, false
   :- *(2) Project [data.id_envio, data.id_ruta, data.temperatura_c, data.marca_tiempo]
   :  +- Project [from_json(..., cast(value as string)) AS data]
   :     +- Filter (isnotnull(value) AND (from_json(...).temperatura_c > 8.0))
   :        +- MicroBatchScan[key, value, topic, partition, offset, ...] KafkaSourceProvider$KafkaScan
   +- BroadcastExchange HashedRelationBroadcastMode(List(input[0, string, false]),false)
      +- *(1) Filter isnotnull(id_ruta#0)
         +- *(1) ColumnarToRow
            +- FileScan parquet [id_ruta,temp_media_c,zona] ... [hdfs://namenode:9000/datos/curated/resumen_rutas]
```

![E3 - Pestaña SQL / DataFrame (Query 5)](docs/refuerzo/img/e3_sql_dag.png)

![E3 - Pestaña Stages](docs/refuerzo/img/e3_stages.png)

**1. ¿Ha aplicado Catalyst un BroadcastHashJoin sobre `catalogo_rutas`? ¿Por qué es preferible a un SortMergeJoin en *streaming*?**

Sí. El plan físico muestra `BroadcastHashJoin … LeftOuter, BuildRight`, con un `BroadcastExchange` en el lado de `catalogo_rutas`. No aparece ningún `Exchange hashpartitioning` ni ningún `Sort`.

Catalyst lo elige automáticamente porque el Parquet ocupa unos 6.7 KiB (13 rutas), muy por debajo de `spark.sql.autoBroadcastJoinThreshold` (10 MB por defecto) [2]. Además, el lado que se difunde es el derecho, que es el que exige un LEFT OUTER JOIN.

En streaming la elección se hace solo con estadísticas, porque AQE no está disponible en las consultas de streaming. La tabla pequeña se copia a cada executor y cada micro-lote de Kafka se cruza localmente, sin mover datos del stream.

Un SortMergeJoin obligaría, **en cada micro-lote**, a reparticionar por `id_ruta` y ordenar tanto el lote de Kafka como el catálogo. Eso supone dos stages de shuffle con escritura a disco y tráfico de red, lo que añadiría latencia a un pipeline de alertas que debe reaccionar en segundos [2], [4].

**2. Comparación de Shuffle Read/Write y de Stages con la práctica anterior**

| | Práctica anterior (`streaming_alertas_sql.py`) | Refuerzo (`streaming_enriquecido_sql.py`) |
|---|---|---|
| Shuffle Read / Write | 0 B / 0 B | **0 B / 0 B** |
| Stages por micro-lote | 1 (1 tarea) | 2: construcción del broadcast (2 tareas) + lote de Kafka (1 tarea) |
| Stages totales en la captura | 3 (3 micro-lotes) | 7: lectura inicial del Parquet + 3 micro-lotes × 2 |

Añadir el JOIN **no ha introducido ningún shuffle**. El único coste extra es una stage ligera por micro-lote que vuelve a leer y difundir el catálogo: `BroadcastExchange` de 13 filas, ~2 ms de *broadcast* y ~0.4 s de *collect* (Query 5).

En cambio, el ETL batch de la práctica anterior sí mostraba un `Exchange hashpartitioning(id_ruta, zona)` por el `GROUP BY`. Ese es el coste de shuffle que el broadcast evita aquí.

Una posible mejora sería hacer `cache()` del catálogo para no releer el Parquet en cada lote, a cambio de no ver nuevas rutas hasta reiniciar el proceso [3].

## Referencias

[1] M. Armbrust *et al.*, "Spark SQL: Relational Data Processing in Spark," en *Proc. 2015 ACM SIGMOD Int. Conf. Management of Data*, Melbourne, Australia, 2015, pp. 1383–1394, doi: 10.1145/2723372.2742797.

[2] Apache Software Foundation, "Spark SQL, DataFrames and Datasets Guide: Performance Tuning," *Apache Spark Documentation*, 2026. Consultado: 13 dic. 2026. [En línea]. Disponible: https://spark.apache.org/docs/latest/sql-performance-tuning.html

[3] Apache Software Foundation, "Web UI: Monitoring and Instrumentation," *Apache Spark Documentation*, 2026. Consultado: 13 dic. 2026. [En línea]. Disponible: https://spark.apache.org/docs/latest/web-ui.html

[4] Apache Software Foundation, "Structured Streaming Programming Guide: Stream-static Joins," *Apache Spark Documentation*, 2026. Consultado: 13 dic. 2026. [En línea]. Disponible: https://spark.apache.org/docs/latest/streaming/index.html

[5] M. Armbrust *et al.*, "Structured Streaming: A Declarative API for Real-Time Applications in Apache Spark," en *Proc. 2018 Int. Conf. Management of Data (SIGMOD '18)*, Houston, TX, USA, 2018, pp. 601–613, doi: 10.1145/3183713.3190664.

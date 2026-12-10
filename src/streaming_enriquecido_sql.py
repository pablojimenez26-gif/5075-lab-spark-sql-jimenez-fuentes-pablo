from pyspark.sql import SparkSession
import time
spark = (
    SparkSession.builder
    .appName("streaming_enriquecido_sql")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# 1. Cargar tabla estática histórica en Parquet y registrarla como vista temporal
df_catalogo = spark.read.parquet("hdfs://namenode:9000/datos/curated/resumen_rutas/")
df_catalogo.createOrReplaceTempView("catalogo_rutas")

# 2. Lectura en streaming desde Apache Kafka
df_kafka_raw = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka:29092")
    .option("subscribe", "telemetria-sensores")
    .option("startingOffsets", "latest")
    .load()
)
df_kafka_raw.createOrReplaceTempView("kafka_raw")

# 3. Lógica declarativa 100 % Spark SQL: parseo JSON, filtro, LEFT JOIN y métricas
consulta_enriquecida = """
WITH eventos_parseados AS (
    SELECT
        from_json(
            CAST(value AS STRING),
            'id_envio STRING, id_ruta STRING, temperatura_c DOUBLE, marca_tiempo STRING'
        ) AS data
    FROM kafka_raw
),
alertas_filtradas AS (
    SELECT
        data.id_envio AS id_envio,
        data.id_ruta AS id_ruta,
        data.temperatura_c AS temperatura_c,
        data.marca_tiempo AS marca_tiempo
    FROM eventos_parseados
    WHERE data.temperatura_c > 8.0
)
SELECT
    a.id_envio,
    a.id_ruta,
    c.zona,
    a.temperatura_c,
    c.temp_media_c,
    ROUND(a.temperatura_c - c.temp_media_c, 2) AS desviacion_c,
    CASE
        WHEN a.temperatura_c >= 12.0 THEN 'CRITICA'
        ELSE 'ALTA'
    END AS nivel_alerta,
    a.marca_tiempo
FROM alertas_filtradas a
LEFT JOIN catalogo_rutas c
    ON a.id_ruta = c.id_ruta
"""

df_alertas_enriquecidas = spark.sql(consulta_enriquecida)

# Imprimir el plan de Catalyst (Bloque 3 / Evidencia E3) antes de arrancar el stream
print("=== PLAN DE EJECUCION CATALYST (EXPLAIN EXTENDED) ===")
#df_alertas_enriquecidas.explain(True)

# 4. Persistencia continua en HDFS en formato Parquet con checkpointing
query = (
    df_alertas_enriquecidas.writeStream
    .format("parquet")
    .outputMode("append")
    .option("path", "hdfs://namenode:9000/datos/alertas_enriquecidas/")
    .option("checkpointLocation", "hdfs://namenode:9000/checkpoints/alertas_enriquecidas/")
    .trigger(processingTime="10 seconds")
    .start()
)
time.sleep(12)
print("=== PLAN DE EJECUCION CATALYST (EXPLAIN EXTENDED) ===")
query.explain(True)

query.awaitTermination()
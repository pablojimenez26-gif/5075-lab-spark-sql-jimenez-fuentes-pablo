from pyspark.sql import SparkSession

KAFKA_BOOTSTRAP = "kafka:29092"          # listener interno de Docker
TOPIC = "telemetria-sensores"
OUTPUT_PATH = "hdfs://namenode:9000/datos/alertas_termicas/"
CHECKPOINT_PATH = "hdfs://namenode:9000/checkpoints/alertas_termicas/"

spark = (
    SparkSession.builder
    .appName("streaming_alertas_sql")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

# --- 1. Lectura continua desde Kafka (única lógica en Python) ----------------
kafka_df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
    .option("subscribe", TOPIC)
    .option("startingOffsets", "earliest")   # solo aplica en la primera ejecución
    .load()
)

kafka_df.createOrReplaceTempView("kafka_raw")

# --- 2. Lógica de negocio delegada a Spark SQL --------------------------------
alertas_df = spark.sql("""
    SELECT
        datos.id_envio,
        datos.id_ruta,
        datos.temperatura_c,
        datos.marca_tiempo
    FROM (
        SELECT from_json(
                   CAST(value AS STRING),
                   'id_envio STRING, id_ruta STRING, temperatura_c DOUBLE, marca_tiempo TIMESTAMP'
               ) AS datos
        FROM kafka_raw
    ) AS parsed
    WHERE datos.temperatura_c > 8.0
""")

# --- 3. Escritura en Parquet (append) con checkpoint --------------------------
query = (
    alertas_df.writeStream
    .format("parquet")
    .outputMode("append")
    .option("path", OUTPUT_PATH)
    .option("checkpointLocation", CHECKPOINT_PATH)
    .trigger(processingTime="10 seconds")
    .start()
)

query.awaitTermination()

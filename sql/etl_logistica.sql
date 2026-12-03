
CREATE OR REPLACE TEMPORARY VIEW telemetria_raw
USING csv
OPTIONS (
  path 'hdfs://namenode:9000/datos/raw/telemetria_envios.csv',
  header 'true',
  inferSchema 'true'
);
DESCRIBE telemetria_raw;

SELECT COUNT(*) AS filas_raw FROM telemetria_raw;
DROP TABLE IF EXISTS resumen_rutas;

CREATE TABLE resumen_rutas
USING PARQUET
PARTITIONED BY (zona)
LOCATION 'hdfs://namenode:9000/datos/curated/resumen_rutas/'
AS
SELECT
  id_ruta,
  COUNT(*)                        AS total_envios,
  ROUND(AVG(retraso_min), 2)      AS retraso_medio_min,
  ROUND(AVG(temperatura_c), 2)    AS temp_media_c,
  zona                            -- la columna de partición va al final
FROM telemetria_raw
WHERE temperatura_c IS NOT NULL
  AND retraso_min >= 0            -- excluye retraso_min < 0
GROUP BY id_ruta, zona;

EXPLAIN EXTENDED
SELECT
  id_ruta,
  zona,
  COUNT(*)                        AS total_envios,
  ROUND(AVG(retraso_min), 2)      AS retraso_medio_min,
  ROUND(AVG(temperatura_c), 2)    AS temp_media_c
FROM telemetria_raw
WHERE temperatura_c IS NOT NULL
  AND retraso_min >= 0
GROUP BY id_ruta, zona;

SHOW PARTITIONS resumen_rutas;

SELECT *
FROM resumen_rutas
ORDER BY zona, id_ruta;

-- Coherencia: ambos valores deben coincidir
SELECT SUM(total_envios) AS envios_en_resumen FROM resumen_rutas;

SELECT COUNT(*) AS envios_validos_en_raw
FROM telemetria_raw
WHERE temperatura_c IS NOT NULL
  AND retraso_min >= 0;

-- ============================================================================
-- Bloque 1: Integridad y Capa de Cuarentena en Batch
-- Fichero: sql/auditoria_calidad.sql
-- ============================================================================

-- 1. Cargar los datos crudos desde HDFS en una vista temporal
CREATE OR REPLACE TEMPORARY VIEW raw_telemetria
USING csv
OPTIONS (
  path "hdfs://namenode:9000/datos/raw/telemetria_envios.csv",
  header "true",
  inferSchema "true"
);

-- 2. Aislar registros defectuosos en formato Parquet dentro de la capa de cuarentena
INSERT OVERWRITE DIRECTORY 'hdfs://namenode:9000/datos/cuarentena/batch_rechazados/'
USING parquet
SELECT
    *,
    CASE
        WHEN temperatura_c IS NULL AND retraso_min < 0 THEN 'MULTIPLE'
        WHEN temperatura_c IS NULL THEN 'TEMP_NULA'
        WHEN retraso_min < 0 THEN 'RETRASO_NEGATIVO'
    END AS motivo_rechazo
FROM raw_telemetria
WHERE temperatura_c IS NULL OR retraso_min < 0;

-- 3. Consulta resumen de calidad del dato (KPI de integridad)
SELECT
    COUNT(*) AS total_registros_leidos,
    SUM(CASE WHEN temperatura_c IS NOT NULL AND retraso_min >= 0 THEN 1 ELSE 0 END) AS registros_validos,
    SUM(CASE WHEN temperatura_c IS NULL OR retraso_min < 0 THEN 1 ELSE 0 END) AS registros_cuarentena,
    ROUND(
        (SUM(CASE WHEN temperatura_c IS NOT NULL AND retraso_min >= 0 THEN 1 ELSE 0 END) * 100.0) / COUNT(*),
        2
    ) AS porcentaje_integridad
FROM raw_telemetria;
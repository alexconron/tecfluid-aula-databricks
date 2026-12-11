-- Databricks notebook source
WITH bronze AS (
  SELECT *
  FROM VALUES
    ('F-001', 'CL', '1.234,56', 1234.56),
    ('F-002', 'CL', '1250,00', 1250.00),
    ('F-003', 'CL', '1.250', 1250.00),
    ('F-004', 'US', '1,234.56', 1234.56),
    ('F-005', 'CL', 's/d', NULL),
    ('F-006', NULL, '1.250', NULL),
    ('F-007', 'CL', '0', 0.00)
    AS muestra(folio, formato_origen, importe_bruto, importe_control)
),
diagnostico AS (
  SELECT *,
    TRY_CAST(TRIM(importe_bruto) AS DECIMAL(18, 2)) AS conversion_directa,
    TRY_CAST(REPLACE(REPLACE(TRIM(importe_bruto), '.', ''), ',', '.')
      AS DECIMAL(18, 2)) AS cambio_global
  FROM bronze
),
silver AS (
  SELECT *,
    TRY_CAST(
      CASE
        WHEN formato_origen = 'CL' AND REGEXP_LIKE(
          TRIM(importe_bruto), '^[+-]?([0-9]+|[0-9]{1,3}([.][0-9]{3})+)(,[0-9]{1,2})?$'
        ) THEN REPLACE(REPLACE(TRIM(importe_bruto), '.', ''), ',', '.')
        WHEN formato_origen = 'US' AND REGEXP_LIKE(
          TRIM(importe_bruto), '^[+-]?([0-9]+|[0-9]{1,3}(,[0-9]{3})+)([.][0-9]{1,2})?$'
        ) THEN REPLACE(TRIM(importe_bruto), ',', '')
      END AS DECIMAL(18, 2)
    ) AS importe_validado
  FROM diagnostico
)
SELECT folio, formato_origen, importe_bruto, conversion_directa, cambio_global,
       importe_validado, importe_control,
       CASE
         WHEN importe_validado IS DISTINCT FROM importe_control THEN 'DIFERENCIA'
         WHEN importe_validado IS NULL THEN 'REVISAR ORIGEN'
         ELSE 'OK'
       END AS resultado
FROM silver
ORDER BY folio;

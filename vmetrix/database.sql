/*
* LocalDb schema — final state with data-quality constraints.
* ================================================================
*
* BANXICO_SERIES — catálogo SECURITY_NAME → IDSERIE.
*                  PK en SECURITY_NAME para servir como referenced key
*                  del FK desde BANXICO_VALUES.
*
* BANXICO_VALUES — tabla curada, una fila por (security, value_date).
*                  Calidad de datos garantizada en la DDL:
*                    - PK natural (SECURITY_NAME, VALUE_DATE) → idempotencia
*                      vía INSERT … ON CONFLICT DO UPDATE.
*                    - FK SECURITY_NAME → BANXICO_SERIES → consistencia
*                      referencial (no se puede insertar un security
*                      desconocido por la DB).
*                    - CHECK (VALUE > 0) → invariante de dominio: ni
*                      tipos de cambio ni tasas Banxico son negativos
*                      o cero.
*                    - CHECK (SOURCE_ENDPOINT IN (...)) → vocabulario
*                      controlado para auditoría.
*                    - CHECK (PIPELINE_NAME IN (...)) → idem para el
*                      pipeline que produjo la fila.
*                    - NOT NULL en columnas críticas + columnas de
*                      auditoría:
*                        · INGESTED_AT  → primera vez que la fila entró
*                          (no se sobrescribe en ON CONFLICT).
*                        · UPDATED_AT   → última vez que la fila fue
*                          modificada (se refresca en cada upsert).
*                        · RUN_ID       → UUID del run que tocó la fila
*                          por última vez (linaje al parquet RAW).
*                        · PIPELINE_NAME → nombre del pipeline que la
*                          tocó por última vez (historical_load /
*                          daily_incremental).
*                        · SOURCE_FILE  → ruta al parquet silver/passed
*                          que alimentó la fila.
*
* BANXICO_VALUES_ROLLING_7D — vista con min/max/avg sobre ventana
*                  [value_date - 6, value_date] (7 días calendario).
*                  Vista en lugar de tabla porque:
*                    - Volumen trivial.
*                    - Siempre refleja el último estado de la base.
*                    - Sin paso de refresh que pueda romper idempotencia.
*
* BANXICO_VALUES_DQ — vista de Data Quality. NO rechaza filas (eso es
*                  trabajo de la DDL); solo SURFACEA señales que merecen
*                  revisión manual:
*                    - DAYS_SINCE_LAST_OBS / IS_STALE → series sin
*                      observación reciente (ignora UDIS porque publica
*                      hacia el futuro).
*                    - LARGE_GAPS_5D → conteo de gaps mayores a 5 días
*                      calendario consecutivos sin dato (más allá de un
*                      fin de semana largo) — útil para detectar feriados
*                      mal manejados o caídas de la API.
*                    - HAS_FUTURE_DATES → flag para trackear series con
*                      fechas más allá del día actual (esperado para
*                      UDIS, anómalo para el resto).
*/

CREATE TABLE IF NOT EXISTS BANXICO_SERIES (
  SECURITY_NAME VARCHAR NOT NULL,
  IDSERIE       VARCHAR NOT NULL,
  TITULO        VARCHAR,
  PERIODICIDAD  VARCHAR,
  CIFRA         VARCHAR,
  UNIDAD        VARCHAR,
  PRIMARY KEY (SECURITY_NAME)
);

CREATE TABLE IF NOT EXISTS BANXICO_VALUES (
  SECURITY_NAME    VARCHAR    NOT NULL,
  IDSERIE          VARCHAR    NOT NULL,
  VALUE_DATE       DATE       NOT NULL,
  VALUE            DOUBLE     NOT NULL CHECK (VALUE > 0),
  SOURCE_ENDPOINT  VARCHAR    NOT NULL CHECK (SOURCE_ENDPOINT IN ('values_between', 'last_value')),
  SOURCE_FILE      VARCHAR,
  /* RUN_ID — UUID de la ejecución del pipeline que tocó esta fila por
     última vez. Permite trazar curado → run → parquet RAW (que vive
     en s3_datalake/.../run=<RUN_ID>/status=ok/...). Nullable solo
     para soportar data legacy migrada desde versiones previas. */
  RUN_ID           UUID,
  /* PIPELINE_NAME — qué orquestador escribió la fila. Vocabulario
     controlado para que auditorías y dashboards puedan filtrar sin
     ambigüedad. Nullable solo por compat con data pre-migración. */
  PIPELINE_NAME    VARCHAR    CHECK (PIPELINE_NAME IN ('historical_load', 'daily_incremental')),
  INGESTED_AT      TIMESTAMP  NOT NULL,
  /* UPDATED_AT — última modificación de la fila. En la primera
     inserción coincide con INGESTED_AT; en cada ON CONFLICT DO UPDATE
     se refresca, mientras INGESTED_AT permanece. Nullable solo para
     compat con data legacy. */
  UPDATED_AT       TIMESTAMP,
  PRIMARY KEY (SECURITY_NAME, VALUE_DATE),
  FOREIGN KEY (SECURITY_NAME) REFERENCES BANXICO_SERIES(SECURITY_NAME)
);

CREATE OR REPLACE VIEW BANXICO_VALUES_ROLLING_7D AS
SELECT
    v.SECURITY_NAME,
    v.VALUE_DATE,
    v.VALUE,
    MIN(w.VALUE)   AS MIN_7D,
    MAX(w.VALUE)   AS MAX_7D,
    AVG(w.VALUE)   AS AVG_7D,
    COUNT(w.VALUE) AS N_OBS_7D
FROM BANXICO_VALUES v
LEFT JOIN BANXICO_VALUES w
       ON w.SECURITY_NAME = v.SECURITY_NAME
      AND w.VALUE_DATE BETWEEN v.VALUE_DATE - INTERVAL 6 DAY
                           AND v.VALUE_DATE
GROUP BY v.SECURITY_NAME, v.VALUE_DATE, v.VALUE;

CREATE OR REPLACE VIEW BANXICO_VALUES_DQ AS
WITH per_security AS (
    SELECT
        SECURITY_NAME,
        COUNT(*)                                                    AS N_OBS,
        MIN(VALUE_DATE)                                             AS MIN_DATE,
        MAX(VALUE_DATE)                                             AS MAX_DATE,
        SUM(CASE WHEN VALUE_DATE > CURRENT_DATE THEN 1 ELSE 0 END)  AS N_FUTURE_DATES
    FROM BANXICO_VALUES
    GROUP BY SECURITY_NAME
),
gaps AS (
    SELECT
        SECURITY_NAME,
        SUM(
            CASE
                WHEN DATEDIFF('day', PREV_DATE, VALUE_DATE) > 5 THEN 1
                ELSE 0
            END
        ) AS LARGE_GAPS_5D
    FROM (
        SELECT
            SECURITY_NAME,
            VALUE_DATE,
            LAG(VALUE_DATE) OVER (PARTITION BY SECURITY_NAME ORDER BY VALUE_DATE) AS PREV_DATE
        FROM BANXICO_VALUES
    )
    WHERE PREV_DATE IS NOT NULL
    GROUP BY SECURITY_NAME
)
SELECT
    p.SECURITY_NAME,
    p.N_OBS,
    p.MIN_DATE,
    p.MAX_DATE,
    DATEDIFF('day', p.MAX_DATE, CURRENT_DATE)               AS DAYS_SINCE_LAST_OBS,
    /* UDIS publica hacia adelante, así que su MAX_DATE puede ser > today
       y nunca debe marcarse stale. El resto, stale si > 7 días sin dato. */
    CASE
        WHEN p.SECURITY_NAME = 'UDIMXN.SPOT' THEN FALSE
        WHEN DATEDIFF('day', p.MAX_DATE, CURRENT_DATE) > 7  THEN TRUE
        ELSE FALSE
    END                                                     AS IS_STALE,
    COALESCE(g.LARGE_GAPS_5D, 0)                            AS LARGE_GAPS_5D,
    p.N_FUTURE_DATES,
    /* Solo UDIS debería tener fechas en el futuro. */
    CASE
        WHEN p.SECURITY_NAME = 'UDIMXN.SPOT' THEN FALSE
        WHEN p.N_FUTURE_DATES > 0           THEN TRUE
        ELSE FALSE
    END                                                     AS HAS_UNEXPECTED_FUTURE_DATES
FROM per_security p
LEFT JOIN gaps g USING (SECURITY_NAME);

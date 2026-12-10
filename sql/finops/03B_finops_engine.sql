-- ============================================================
-- PROYECTO: PLATAFORMA DATA ENGINEERING BANCARIA
-- NIVEL:    01 - MOTOR FINOPS
-- SCRIPT:   03B - PROCESAMIENTO INCREMENTAL
--
-- PROYECTO GCP: ${GCP_PROJECT_ID}
-- REGION:       US
-- DESTINO:      finops
--
-- OBJETIVO:
-- Capturar el consumo real de BigQuery, clasificarlo por
-- pipeline, almacenarlo permanentemente y calcular costos.
--
-- Este proceso puede ejecutarse repetidamente sin insertar
-- nuevamente los mismos trabajos de BigQuery.
--
-- No modifica las tablas originales del negocio bancario.
-- ============================================================


-- ============================================================
-- 01. DECLARAR VARIABLES
--
-- DECLARE: crea variables de trabajo.
-- GENERATE_UUID: genera un identificador unico.
-- CURRENT_TIMESTAMP: obtiene la fecha y hora actual.
-- ============================================================

DECLARE v_execution_id STRING DEFAULT GENERATE_UUID();

DECLARE v_inicio TIMESTAMP DEFAULT CURRENT_TIMESTAMP();

DECLARE v_fin_ventana TIMESTAMP DEFAULT v_inicio;

DECLARE v_watermark TIMESTAMP;

DECLARE v_desde TIMESTAMP;

DECLARE v_precio_tib NUMERIC;

DECLARE v_zona_horaria STRING;

DECLARE v_extraidos INT64 DEFAULT 0;

DECLARE v_insertados INT64 DEFAULT 0;

DECLARE v_actualizados INT64 DEFAULT 0;

DECLARE v_error STRING;


-- ============================================================
-- 02. ETIQUETAR EL PIPELINE
--
-- Todas las consultas posteriores de este script
-- quedaran identificadas como parte del motor FinOps.
--
-- Esto permitira medir el consumo del propio motor.
-- ============================================================

SET @@query_label = 'pipeline:finops';


-- ============================================================
-- 03. RECUPERAR PARAMETROS CENTRALIZADOS
--
-- En lugar de escribir directamente el precio dentro
-- de cada consulta, lo recuperamos de configuration.
--
-- COALESCE: devuelve el primer valor que no sea NULL.
-- ============================================================

SET v_precio_tib = (

    SELECT COALESCE(MAX(numeric_value), NUMERIC '6.25')

    FROM finops.configuration

    WHERE parameter_name = 'price_per_tib_usd'

);


SET v_zona_horaria = (

    SELECT COALESCE(MAX(string_value), 'America/Lima')

    FROM finops.configuration

    WHERE parameter_name = 'timezone'

);


-- ============================================================
-- 04. RECUPERAR WATERMARK
--
-- WATERMARK:
-- Marca temporal que indica hasta donde hemos procesado.
--
-- Primera ejecucion:
-- Recuperamos hasta 180 dias de historial.
--
-- Ejecuciones posteriores:
-- Retrocedemos 48 horas para recuperar trabajos que
-- hayan terminado tarde o presentado retrasos.
--
-- GREATEST: selecciona el mayor valor.
-- TIMESTAMP_SUB: resta un intervalo de tiempo.
-- ============================================================

SET v_watermark = (

    SELECT MAX(last_watermark)

    FROM finops.pipeline_watermark

    WHERE pipeline_id = 'finops'

    AND source_name = 'JOBS_BY_PROJECT_US'

);


SET v_desde = COALESCE(

    TIMESTAMP_SUB(v_watermark, INTERVAL 48 HOUR),

    TIMESTAMP_SUB(v_inicio, INTERVAL 180 DAY)

);


SET v_desde = GREATEST(

    v_desde,

    TIMESTAMP_SUB(v_inicio, INTERVAL 180 DAY)

);


-- ============================================================
-- 05. REGISTRAR INICIO DE EJECUCION
--
-- INSERT INTO: inserta un registro nuevo.
--
-- Estado RUNNING:
-- Indica que el pipeline esta siendo ejecutado.
-- ============================================================

INSERT INTO finops.pipeline_execution (

    execution_id,
    pipeline_id,
    project_id,
    service_name,
    start_time,
    execution_status,
    ingestion_time

)

VALUES (

    v_execution_id,
    'finops',
    '${GCP_PROJECT_ID}',
    'BigQuery',
    v_inicio,
    'RUNNING',
    CURRENT_TIMESTAMP()

);


-- ============================================================
-- 06. INICIAR BLOQUE CONTROLADO
--
-- BEGIN: inicia un bloque de procesamiento.
--
-- EXCEPTION WHEN ERROR:
-- Permitira registrar cualquier incidente.
-- ============================================================

BEGIN


    -- ========================================================
    -- 07. EXTRAER METADATOS REALES
    --
    -- CREATE TEMP TABLE:
    -- Crea una tabla temporal de procesamiento.
    --
    -- UNNEST:
    -- Convierte el arreglo de etiquetas en filas.
    --
    -- SHA256:
    -- Genera una huella digital del texto SQL.
    --
    -- TO_HEX:
    -- Convierte la huella en una cadena hexadecimal.
    --
    -- No almacenamos el contenido completo del SQL
    -- para reducir la exposicion de datos sensibles.
    --
    -- Excluimos SCRIPT para evitar contabilizar
    -- dos veces los trabajos padre e hijos.
    -- ========================================================

    CREATE TEMP TABLE tmp_jobs AS

    SELECT

        job_id,
        parent_job_id,
        project_id,
        user_email,

        creation_time,
        start_time,
        end_time,

        statement_type,
        job_type,
        state,
        cache_hit,

        total_bytes_processed,
        total_bytes_billed,
        total_slot_ms,

        error_result.reason AS error_reason,

        TO_HEX(SHA256(query)) AS query_hash,

        (
            SELECT MAX(l.value)

            FROM UNNEST(labels) AS l

            WHERE l.key = 'pipeline'

        ) AS pipeline_label,

        query AS query_temporal

    FROM

        `${GCP_PROJECT_ID}.region-us`
        .INFORMATION_SCHEMA.JOBS_BY_PROJECT

    WHERE

        creation_time >= v_desde

        AND creation_time < v_fin_ventana

        AND job_type = 'QUERY'

        AND state = 'DONE'

        AND COALESCE(statement_type, '') != 'SCRIPT';


    -- ========================================================
    -- 08. CLASIFICAR LOS PIPELINES
    --
    -- CASE: evalua condiciones de forma ordenada.
    --
    -- Prioridad:
    -- 1. Etiqueta oficial del pipeline.
    -- 2. Identificacion aproximada por referencias SQL.
    -- 3. Clasificacion como unassigned.
    --
    -- LOWER: convierte texto a minusculas.
    -- LIKE: busca coincidencias dentro de un texto.
    -- %: representa cualquier conjunto de caracteres.
    --
    -- Los futuros pipelines deberan utilizar etiquetas
    -- para conseguir una atribucion mas confiable.
    -- ========================================================

    CREATE TEMP TABLE tmp_classified AS

    SELECT

        j.* EXCEPT (
            pipeline_label,
            query_temporal
        ),

        CASE

            WHEN c.pipeline_id IS NOT NULL

                THEN c.pipeline_id

            WHEN j.pipeline_label IS NOT NULL

                THEN 'unassigned'

            WHEN LOWER(j.query_temporal)
                LIKE '%finops%'

                THEN 'finops'

            WHEN LOWER(j.query_temporal)
                LIKE '%reto_data_engineer%'

                THEN 'banking_base'

            ELSE 'unassigned'

        END AS pipeline_id,

        CURRENT_TIMESTAMP() AS ingestion_time

    FROM tmp_jobs AS j

    LEFT JOIN finops.pipeline_catalog AS c

        ON j.pipeline_label = c.pipeline_id;


    -- ========================================================
    -- 09. DEDUPLICAR LOS REGISTROS
    --
    -- ROW_NUMBER:
    -- Asigna una numeracion a los registros.
    --
    -- OVER:
    -- Define la ventana de procesamiento.
    --
    -- PARTITION BY:
    -- Agrupa temporalmente por identificador del trabajo.
    --
    -- QUALIFY:
    -- Filtra el resultado de una funcion de ventana.
    --
    -- Conservamos solamente un registro por trabajo.
    -- ========================================================

    CREATE TEMP TABLE tmp_clean AS

    SELECT *

    FROM tmp_classified

    QUALIFY ROW_NUMBER() OVER (

        PARTITION BY project_id, job_id

        ORDER BY end_time DESC

    ) = 1;


    -- ========================================================
    -- 10. VALIDAR CALIDAD DE LA FUENTE
    --
    -- ASSERT: detiene el procesamiento si una condicion
    -- de calidad no se cumple.
    --
    -- Validamos identificadores y valores negativos.
    -- ========================================================

    ASSERT (

        SELECT COUNTIF(

            job_id IS NULL

            OR project_id IS NULL

            OR creation_time IS NULL

        ) = 0

        FROM tmp_clean

    ) AS 'ERROR: Identificadores obligatorios nulos';


    ASSERT (

        SELECT COUNTIF(

            total_bytes_processed < 0

            OR total_bytes_billed < 0

            OR total_slot_ms < 0

        ) = 0

        FROM tmp_clean

    ) AS 'ERROR: Metricas negativas';


    SET v_extraidos = (

        SELECT COUNT(*)

        FROM tmp_clean

    );


    -- ========================================================
    -- 11. IDENTIFICAR REGISTROS NUEVOS Y EXISTENTES
    --
    -- LEFT JOIN:
    -- Conserva todos los trabajos de la fuente temporal.
    --
    -- Si no existe coincidencia en RAW, es un trabajo nuevo.
    -- Si existe coincidencia, sera actualizado por MERGE.
    -- ========================================================

    SET (v_insertados, v_actualizados) = (

        SELECT AS STRUCT

            COUNTIF(t.job_id IS NULL),

            COUNTIF(t.job_id IS NOT NULL)

        FROM tmp_clean AS s

        LEFT JOIN finops.raw_query_history AS t

            ON s.project_id = t.project_id

            AND s.job_id = t.job_id

    );


    -- ========================================================
    -- 12. INICIAR TRANSACCION
    --
    -- Una transaccion agrupa varias operaciones DML.
    --
    -- Si alguna falla, ROLLBACK deshace los cambios
    -- realizados dentro de la transaccion.
    -- ========================================================

    BEGIN TRANSACTION;


    -- ========================================================
    -- 13. CARGAR HISTORIAL PERMANENTE
    --
    -- MERGE: combina fuente y destino.
    --
    -- WHEN MATCHED:
    -- Actualiza un trabajo existente.
    --
    -- WHEN NOT MATCHED:
    -- Inserta un trabajo nuevo.
    --
    -- De esta manera conseguimos idempotencia.
    -- ========================================================

    MERGE finops.raw_query_history AS T

    USING tmp_clean AS S

    ON T.project_id = S.project_id

    AND T.job_id = S.job_id


    WHEN MATCHED THEN

    UPDATE SET

        parent_job_id = S.parent_job_id,

        pipeline_id = S.pipeline_id,

        user_email = S.user_email,

        creation_time = S.creation_time,

        start_time = S.start_time,

        end_time = S.end_time,

        statement_type = S.statement_type,

        job_type = S.job_type,

        state = S.state,

        cache_hit = S.cache_hit,

        total_bytes_processed = S.total_bytes_processed,

        total_bytes_billed = S.total_bytes_billed,

        total_slot_ms = S.total_slot_ms,

        error_reason = S.error_reason,

        query_hash = S.query_hash,

        ingestion_time = S.ingestion_time


    WHEN NOT MATCHED THEN

    INSERT (

        job_id,
        parent_job_id,
        project_id,
        pipeline_id,
        user_email,
        creation_time,
        start_time,
        end_time,
        statement_type,
        job_type,
        state,
        cache_hit,
        total_bytes_processed,
        total_bytes_billed,
        total_slot_ms,
        error_reason,
        query_hash,
        ingestion_time

    )

    VALUES (

        S.job_id,
        S.parent_job_id,
        S.project_id,
        S.pipeline_id,
        S.user_email,
        S.creation_time,
        S.start_time,
        S.end_time,
        S.statement_type,
        S.job_type,
        S.state,
        S.cache_hit,
        S.total_bytes_processed,
        S.total_bytes_billed,
        S.total_slot_ms,
        S.error_reason,
        S.query_hash,
        S.ingestion_time

    );


    -- ========================================================
    -- 14. RECONSTRUIR CONSUMO DIARIO
    --
    -- DELETE WHERE TRUE:
    -- Elimina las agregaciones anteriores.
    --
    -- INSERT SELECT:
    -- Reconstruye las metricas desde la tabla RAW.
    --
    -- No eliminamos el historial original.
    --
    -- Para nuestro volumen reducido, reconstruir todas
    -- las agregaciones es sencillo y evita duplicados
    -- o grupos obsoletos si cambia una clasificacion.
    -- ========================================================

    DELETE FROM finops.daily_consumption

    WHERE TRUE;


    INSERT INTO finops.daily_consumption (

        consumption_date,
        project_id,
        pipeline_id,
        total_queries,
        successful_queries,
        failed_queries,
        cached_queries,
        total_bytes_processed,
        total_bytes_billed,
        total_slot_ms,
        estimated_gross_cost_usd,
        updated_at

    )

    SELECT

        DATE(creation_time, v_zona_horaria),

        project_id,

        COALESCE(pipeline_id, 'unassigned'),

        COUNT(*),

        COUNTIF(error_reason IS NULL),

        COUNTIF(error_reason IS NOT NULL),

        COUNTIF(cache_hit = TRUE),

        SUM(COALESCE(total_bytes_processed, 0)),

        SUM(COALESCE(total_bytes_billed, 0)),

        SUM(COALESCE(total_slot_ms, 0)),

        CAST(

            SUM(COALESCE(total_bytes_billed, 0))

            AS NUMERIC

        ) / NUMERIC '1099511627776' * v_precio_tib,

        CURRENT_TIMESTAMP()

    FROM finops.raw_query_history

    GROUP BY 1, 2, 3;


    -- ========================================================
    -- 15. RECONSTRUIR CONSUMO MENSUAL
    --
    -- DATE_TRUNC:
    -- Convierte una fecha al inicio de su mes.
    --
    -- SUM:
    -- Acumula las metricas diarias.
    --
    -- La tabla mensual se alimenta desde la diaria,
    -- no vuelve a consultar INFORMATION_SCHEMA.
    -- ========================================================

    DELETE FROM finops.monthly_consumption

    WHERE TRUE;


    INSERT INTO finops.monthly_consumption (

        consumption_month,
        project_id,
        pipeline_id,
        total_queries,
        total_bytes_processed,
        total_bytes_billed,
        total_slot_ms,
        estimated_gross_cost_usd,
        updated_at

    )

    SELECT

        DATE_TRUNC(consumption_date, MONTH),

        project_id,

        pipeline_id,

        SUM(total_queries),

        SUM(total_bytes_processed),

        SUM(total_bytes_billed),

        SUM(total_slot_ms),

        SUM(estimated_gross_cost_usd),

        CURRENT_TIMESTAMP()

    FROM finops.daily_consumption

    GROUP BY 1, 2, 3;


    -- ========================================================
    -- 16. VALIDAR UNICIDAD DEL HISTORIAL
    --
    -- Comprobamos que no existan dos registros
    -- con el mismo proyecto y job_id.
    -- ========================================================

    ASSERT NOT EXISTS (

        SELECT project_id, job_id

        FROM finops.raw_query_history

        GROUP BY project_id, job_id

        HAVING COUNT(*) > 1

    ) AS 'ERROR: Trabajos duplicados en RAW';


    -- ========================================================
    -- 17. CONCILIAR RAW CON CONSUMO DIARIO
    --
    -- El total de trabajos de RAW debe coincidir
    -- con la suma de trabajos de la tabla diaria.
    -- ========================================================

    ASSERT (

        (
            SELECT COUNT(*)

            FROM finops.raw_query_history
        )

        =

        (
            SELECT COALESCE(SUM(total_queries), 0)

            FROM finops.daily_consumption
        )

    ) AS 'ERROR: Diferencia entre RAW y consumo diario';


    -- ========================================================
    -- 18. CONCILIAR BYTES FACTURABLES
    --
    -- Los bytes facturables deben coincidir entre
    -- las tres capas de almacenamiento.
    -- ========================================================

    ASSERT (

        (
            SELECT COALESCE(SUM(total_bytes_billed), 0)

            FROM finops.raw_query_history
        )

        =

        (
            SELECT COALESCE(SUM(total_bytes_billed), 0)

            FROM finops.daily_consumption
        )

        AND

        (
            SELECT COALESCE(SUM(total_bytes_billed), 0)

            FROM finops.daily_consumption
        )

        =

        (
            SELECT COALESCE(SUM(total_bytes_billed), 0)

            FROM finops.monthly_consumption
        )

    ) AS 'ERROR: Diferencia de bytes facturables';


    -- ========================================================
    -- 19. ACTUALIZAR WATERMARK
    --
    -- Solo actualizamos el punto de control cuando
    -- las transformaciones y validaciones son correctas.
    -- ========================================================

    MERGE finops.pipeline_watermark AS T

    USING (

        SELECT

            'finops' AS pipeline_id,

            'JOBS_BY_PROJECT_US' AS source_name,

            v_fin_ventana AS last_watermark

    ) AS S

    ON T.pipeline_id = S.pipeline_id

    AND T.source_name = S.source_name


    WHEN MATCHED THEN

    UPDATE SET

        last_watermark = S.last_watermark,

        last_execution_id = v_execution_id,

        last_successful_run = CURRENT_TIMESTAMP(),

        status = 'SUCCESS',

        updated_at = CURRENT_TIMESTAMP()


    WHEN NOT MATCHED THEN

    INSERT (

        pipeline_id,
        source_name,
        last_watermark,
        last_execution_id,
        last_successful_run,
        status,
        updated_at

    )

    VALUES (

        S.pipeline_id,
        S.source_name,
        S.last_watermark,
        v_execution_id,
        CURRENT_TIMESTAMP(),
        'SUCCESS',
        CURRENT_TIMESTAMP()

    );


    -- ========================================================
    -- 20. REGISTRAR AUDITORIA
    --
    -- Almacenamos cuantos trabajos fueron extraidos,
    -- insertados y actualizados.
    -- ========================================================

    INSERT INTO finops.pipeline_audit (

        audit_id,
        execution_id,
        pipeline_id,
        process_name,
        process_stage,
        source_records,
        inserted_records,
        updated_records,
        rejected_records,
        audit_status,
        audit_message,
        audit_time

    )

    VALUES (

        GENERATE_UUID(),

        v_execution_id,

        'finops',

        'JOBS_BY_PROJECT',

        'INCREMENTAL_LOAD',

        v_extraidos,

        v_insertados,

        v_actualizados,

        0,

        'SUCCESS',

        'Carga y conciliacion completadas',

        CURRENT_TIMESTAMP()

    );


    -- ========================================================
    -- 21. FINALIZAR EJECUCION
    -- ========================================================

    UPDATE finops.pipeline_execution

    SET

        end_time = CURRENT_TIMESTAMP(),

        duration_ms = TIMESTAMP_DIFF(

            CURRENT_TIMESTAMP(),

            v_inicio,

            MILLISECOND

        ),

        records_read = v_extraidos,

        records_written = v_insertados + v_actualizados,

        records_rejected = 0,

        execution_status = 'SUCCESS'

    WHERE execution_id = v_execution_id;


    -- ========================================================
    -- 22. CONFIRMAR TRANSACCION
    --
    -- COMMIT: confirma permanentemente los cambios.
    -- ========================================================

    COMMIT TRANSACTION;


-- ============================================================
-- 23. CONTROLAR INCIDENTES
--
-- Si ocurre un error, recuperamos su mensaje.
-- Intentamos revertir la transaccion si estaba activa.
--
-- Registramos el incidente y marcamos la ejecucion
-- como FAILED.
--
-- RAISE: vuelve a lanzar el error para que BigQuery
-- tambien identifique la ejecucion como fallida.
-- ============================================================

EXCEPTION WHEN ERROR THEN

    SET v_error = @@error.message;


    BEGIN

        ROLLBACK TRANSACTION;

    EXCEPTION WHEN ERROR THEN

        -- Puede no existir una transaccion activa.
        SELECT 'No hay transaccion activa para revertir';

    END;


    UPDATE finops.pipeline_execution

    SET

        end_time = CURRENT_TIMESTAMP(),

        execution_status = 'FAILED',

        error_message = v_error

    WHERE execution_id = v_execution_id;


    INSERT INTO finops.pipeline_audit (

        audit_id,
        execution_id,
        pipeline_id,
        process_name,
        process_stage,
        audit_status,
        audit_message,
        audit_time

    )

    VALUES (

        GENERATE_UUID(),

        v_execution_id,

        'finops',

        'JOBS_BY_PROJECT',

        'INCREMENTAL_LOAD',

        'FAILED',

        v_error,

        CURRENT_TIMESTAMP()

    );


    RAISE;

END;


-- ============================================================
-- 24. MOSTRAR CONSUMO REAL POR PIPELINE
--
-- Mostramos el consumo acumulado almacenado
-- permanentemente en nuestra tabla RAW.
-- ============================================================

SELECT

    pipeline_id,

    COUNT(*) AS total_consultas,

    ROUND(

        SUM(total_bytes_processed) / POW(1024, 2),

        4

    ) AS mib_procesados,

    ROUND(

        SUM(total_bytes_billed) / POW(1024, 2),

        4

    ) AS mib_facturables,

    ROUND(

        SUM(total_bytes_billed)

        / POW(1024, 4)

        * CAST(v_precio_tib AS FLOAT64),

        6

    ) AS costo_bruto_estimado_usd

FROM finops.raw_query_history

GROUP BY pipeline_id

ORDER BY mib_facturables DESC;


-- ============================================================
-- 25. RESULTADO FINAL CONSOLIDADO
--
-- Este es el resultado que debemos revisar
-- para confirmar que el motor funciona.
-- ============================================================

SELECT

    '03B - MOTOR INCREMENTAL FINOPS' AS script,

    v_execution_id AS execution_id,

    v_desde AS inicio_extraccion,

    v_fin_ventana AS fin_extraccion,

    v_extraidos AS trabajos_extraidos,

    v_insertados AS trabajos_nuevos,

    v_actualizados AS trabajos_actualizados,

    (
        SELECT COUNT(*)

        FROM finops.raw_query_history

    ) AS historial_acumulado,

    (
        SELECT COUNT(*)

        FROM finops.daily_consumption

    ) AS registros_diarios,

    (
        SELECT COUNT(*)

        FROM finops.monthly_consumption

    ) AS registros_mensuales,

    'VALIDACION CORRECTA' AS estado,

    TIMESTAMP_DIFF(

        CURRENT_TIMESTAMP(),

        v_inicio,

        MILLISECOND

    ) AS duracion_ms;


-- ============================================================
-- FIN DEL SCRIPT 03B
-- MOTOR DE PROCESAMIENTO INCREMENTAL FINOPS
-- ============================================================
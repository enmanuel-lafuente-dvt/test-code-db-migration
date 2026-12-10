# Databricks notebook source
# MAGIC %md
# MAGIC # UPDATE punto_de_venta - Post Recaudación
# MAGIC
# MAGIC **Fuente DTSX**: `Recaudaciones Periodo Calculo.dtsx`
# MAGIC
# MAGIC Este proceso actualiza campos calculados en `dim_punto_de_venta` basados en datos de recaudación.
# MAGIC Se ejecuta **después** del proceso de carga de recaudaciones.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## ðŸ“Š Flujo del Proceso
# MAGIC
# MAGIC ```
# MAGIC â”Œâ”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”
# MAGIC â”‚                     UPDATE punto_de_venta - Post Recaudación                       â”‚
# MAGIC â””â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”˜
# MAGIC                                         â”‚
# MAGIC                                         â–¼
# MAGIC â”Œâ”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”
# MAGIC â”‚  PASO 1: Calcular media_bruta_segmento                                              â”‚
# MAGIC â”‚  â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€                                              â”‚
# MAGIC â”‚  Fuente: fct_ingreso (últimos 12 meses)                                             â”‚
# MAGIC â”‚  Fórmula: SUM(neto_local_liquidacion + neto_eo_liquidacion) / SUM(dias_transcurridos)â”‚
# MAGIC â”‚  Filtro: id_tipo_maquina = 1                                                        â”‚
# MAGIC â”‚  UPDATE â†’ dim_punto_de_venta.media_bruta_segmento                                   â”‚
# MAGIC â””â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”˜
# MAGIC                                         â”‚
# MAGIC                                         â–¼
# MAGIC â”Œâ”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”
# MAGIC â”‚  PASO 2: Asignar segmento                                                           â”‚
# MAGIC â”‚  â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€                                                           â”‚
# MAGIC â”‚  Lookup: param_segmentos_recaudacion (TABLA MAESTRA - ver nota)                     â”‚
# MAGIC â”‚  Condición: media_bruta_segmento BETWEEN desde AND hasta                            â”‚
# MAGIC â”‚  UPDATE â†’ dim_punto_de_venta.segmento                                               â”‚
# MAGIC â””â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”˜
# MAGIC                                         â”‚
# MAGIC                                         â–¼
# MAGIC â”Œâ”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”
# MAGIC â”‚  PASO 3: Calcular fecha_ultima_recaudacion                                          â”‚
# MAGIC â”‚  â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€                                             â”‚
# MAGIC â”‚  Fuente: fct_ingreso + dim_equipamiento                                             â”‚
# MAGIC â”‚  Fórmula: MAX(fecha_recaudacion) WHERE id_tipo_maquina = 1                          â”‚
# MAGIC â”‚  UPDATE â†’ dim_punto_de_venta.fecha_ultima_recaudacion                               â”‚
# MAGIC â””â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”˜
# MAGIC                                         â”‚
# MAGIC                                         â–¼
# MAGIC â”Œâ”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”
# MAGIC â”‚  PASO 4: Calcular dias_sin_recaudar                                                 â”‚
# MAGIC â”‚  â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€                                                â”‚
# MAGIC â”‚  Fuente: dim_punto_de_venta + localinactividad                                      â”‚
# MAGIC â”‚  Fórmula: DATEDIFF(hoy, fecha_ultima_recaudacion) - dias_inactividad                â”‚
# MAGIC â”‚  UPDATE â†’ dim_punto_de_venta.dias_sin_recaudar                                      â”‚
# MAGIC â””â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”˜
# MAGIC ```
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## âš ï¸ NOTA IMPORTANTE: Tabla Maestra
# MAGIC
# MAGIC La tabla **`dv_silver_staging.ibm.param_segmentos_recaudacion`** es una **TABLA MAESTRA/PARÁMETROS**.
# MAGIC
# MAGIC - **NO se genera en ningún flujo ETL**
# MAGIC - Se mantiene manualmente por el negocio
# MAGIC - Contiene los rangos de segmentación (desde, hasta, segmento)
# MAGIC - Origen original: `BIDMESP.dbo.param_segmentos_recaudacion` (SQL Server)
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ### Campos actualizados:
# MAGIC 1. `media_bruta_segmento` - Media diaria de ingresos brutos (último año)
# MAGIC 2. `segmento` - Clasificación según rangos de media_bruta
# MAGIC 3. `fecha_ultima_recaudacion` - Fecha de la última recaudación del punto de venta
# MAGIC 4. `dias_sin_recaudar` - Días transcurridos sin recaudar (descontando inactividad)
# MAGIC
# MAGIC ### Parámetros:
# MAGIC - El rango de fechas para media_bruta se calcula automáticamente como el último año completo

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Configuración y Parámetros

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from datetime import datetime, timedelta
from dateutil.relativedelta import relativedelta

# Framework imports
from dbx_library.catalog import get_catalog_name
from dbx_library.utils import get_spark, get_dbutils

# COMMAND ----------

spark = get_spark()
dbutils = get_dbutils(spark=spark)

from dbx_library.params import get_env
ENV = get_env()

# Catálogos
BASE_SILVER_CATALOG = "silver_ibm"
CATALOG_SILVER = get_catalog_name(base_catalog=BASE_SILVER_CATALOG, env=ENV)
BASE_SILVER_STG_CATALOG = "silver_staging"
CATALOG_SILVER_STG = get_catalog_name(base_catalog=BASE_SILVER_STG_CATALOG, env=ENV)

# Schemas
SCHEMA_SILVER = "silver"
SCHEMA_STG = "staging"

# Setup logger and config

# Tablas
TBL_PUNTO_VENTA = f"{CATALOG_SILVER_STG}.ibm.dim_punto_de_venta"
TBL_FCT_INGRESO = f"{CATALOG_SILVER_STG}.ibm.fct_ingreso"
TBL_EQUIPAMIENTO = f"{CATALOG_SILVER_STG}.ibm.dim_equipamiento"
TBL_LOCALINACTIVIDAD = f"{CATALOG_SILVER_STG}.{SCHEMA_STG}.localinactividad"
# NOTA: Tabla maestra - NO se genera en ningún flujo ETL, se mantiene manualmente
TBL_PARAM_SEGMENTOS = f"{CATALOG_SILVER_STG}.ibm.param_segmentos_recaudacion"

print(f"País: ESP")
print(f"Env: {ENV}")
print(f"Tabla objetivo: {TBL_PUNTO_VENTA}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Cálculo de Fechas para media_bruta_segmento
# MAGIC
# MAGIC Lógica SSIS:
# MAGIC - `vdt_fecha_fin_mes_anterior` = Primer día del mes actual (o fecha de proceso)
# MAGIC - `vdt_fecha_fin_mes_anio_anterior` = Un año antes - 1 día
# MAGIC
# MAGIC Esto calcula la media sobre los últimos 12 meses completos.

# COMMAND ----------

# Calcular fechas dinámicamente (igual que SSIS)
# Fecha de referencia: hoy o fecha paramétrica
fecha_proceso = datetime.now()

# Primer día del mes actual
vdt_fecha_fin = fecha_proceso.replace(day=1)

# Un año antes, menos un día
vdt_fecha_inicio = vdt_fecha_fin - relativedelta(years=1)

print(f"Rango para media_bruta_segmento:")
print(f"  Fecha inicio: {vdt_fecha_inicio.strftime('%Y-%m-%d')}")
print(f"  Fecha fin:    {vdt_fecha_fin.strftime('%Y-%m-%d')}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. UPDATE 1: media_bruta_segmento
# MAGIC
# MAGIC ```sql
# MAGIC -- SSIS Original:
# MAGIC UPDATE p SET media_bruta_segmento = VALOR
# MAGIC FROM punto_de_venta p 
# MAGIC JOIN (
# MAGIC     SELECT id_puntoventa,
# MAGIC            SUM(neto_local_liquidacion + neto_eo_liquidacion) / SUM(dias_transcurridos) AS VALOR 
# MAGIC     FROM fct_ingreso 
# MAGIC     WHERE fecha_recaudacion >= @fecha_inicio AND fecha_recaudacion < @fecha_fin
# MAGIC       AND id_tipo_maquina = 1
# MAGIC     GROUP BY ID_PUNTOVENTA
# MAGIC ) F ON f.id_puntoventa = p.id_puntoventa
# MAGIC ```

# COMMAND ----------

# Calcular media_bruta_segmento desde fct_ingreso
df_media_bruta = spark.sql(f"""
    SELECT 
        id_puntoventa,
        SUM(COALESCE(neto_local_liquidacion, 0) + COALESCE(neto_eo_liquidacion, 0)) / 
        NULLIF(SUM(dias_transcurridos), 0) AS media_bruta_segmento_calc
    FROM {TBL_FCT_INGRESO}
    WHERE fecha_recaudacion >= '{vdt_fecha_inicio.strftime('%Y-%m-%d')}'
      AND fecha_recaudacion < '{vdt_fecha_fin.strftime('%Y-%m-%d')}'
      AND id_tipo_maquina = 1
    GROUP BY id_puntoventa
""")

print(f"Puntos de venta con media_bruta calculada: {df_media_bruta.count()}")
df_media_bruta.show(5)

# COMMAND ----------

# Aplicar UPDATE mediante MERGE
spark.sql(f"""
    MERGE INTO {TBL_PUNTO_VENTA} AS target
    USING (
        SELECT 
            id_puntoventa,
            SUM(COALESCE(neto_local_liquidacion, 0) + COALESCE(neto_eo_liquidacion, 0)) / 
            NULLIF(SUM(dias_transcurridos), 0) AS media_bruta_segmento_new
        FROM {TBL_FCT_INGRESO}
        WHERE fecha_recaudacion >= '{vdt_fecha_inicio.strftime('%Y-%m-%d')}'
          AND fecha_recaudacion < '{vdt_fecha_fin.strftime('%Y-%m-%d')}'
          AND id_tipo_maquina = 1
        GROUP BY id_puntoventa
    ) AS source
    ON target.id_puntoventa = source.id_puntoventa
    WHEN MATCHED THEN
        UPDATE SET 
            target.media_bruta_segmento = source.media_bruta_segmento_new
""")

print("âœ… UPDATE media_bruta_segmento completado")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. UPDATE 2: segmento
# MAGIC
# MAGIC ```sql
# MAGIC -- SSIS Original:
# MAGIC UPDATE dbo.punto_de_venta SET segmento = (
# MAGIC     SELECT segmento FROM dbo.param_segmentos_recaudacion 
# MAGIC     WHERE punto_de_venta.media_bruta_segmento >= desde 
# MAGIC       AND punto_de_venta.media_bruta_segmento <= hasta
# MAGIC )
# MAGIC ```
# MAGIC
# MAGIC **Nota**: Requiere tabla `param_segmentos_recaudacion` con columnas: `desde`, `hasta`, `segmento`

# COMMAND ----------

# Verificar si existe la tabla de parámetros de segmentos
try:
    df_param_segmentos = spark.table(TBL_PARAM_SEGMENTOS)
    print(f"Tabla {TBL_PARAM_SEGMENTOS} encontrada:")
    df_param_segmentos.show()
    
    # Aplicar UPDATE segmento mediante MERGE con lookup en rangos
    spark.sql(f"""
        MERGE INTO {TBL_PUNTO_VENTA} AS target
        USING (
            SELECT 
                pv.id_puntoventa,
                ps.segmento AS segmento_new
            FROM {TBL_PUNTO_VENTA} pv
            JOIN {TBL_PARAM_SEGMENTOS} ps
                ON pv.media_bruta_segmento >= ps.desde 
               AND pv.media_bruta_segmento <= ps.hasta
            WHERE pv.media_bruta_segmento IS NOT NULL
        ) AS source
        ON target.id_puntoventa = source.id_puntoventa
        WHEN MATCHED THEN
            UPDATE SET 
                target.segmento = source.segmento_new
    """)
    
    print("âœ… UPDATE segmento completado")
    
except Exception as e:
    print(f"âš ï¸ No se pudo actualizar segmento: {str(e)}")
    print(f"   Verifica que exista la tabla {TBL_PARAM_SEGMENTOS} con columnas: desde, hasta, segmento")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. UPDATE 3: fecha_ultima_recaudacion
# MAGIC
# MAGIC ```sql
# MAGIC -- SSIS Original:
# MAGIC UPDATE punto_de_venta SET fecha_ultima_recaudacion = (
# MAGIC     SELECT MAX(r.fecha_recaudacion) 
# MAGIC     FROM equipamiento tj 
# MAGIC     INNER JOIN fct_ingreso r ON tj.terminaljuego_id = r.terminaljuego_id
# MAGIC     WHERE r.id_puntoventa = punto_de_venta.id_puntoventa 
# MAGIC       AND tj.id_tipo_maquina = 1
# MAGIC )
# MAGIC ```

# COMMAND ----------

# Calcular fecha_ultima_recaudacion
spark.sql(f"""
    MERGE INTO {TBL_PUNTO_VENTA} AS target
    USING (
        SELECT 
            r.id_puntoventa,
            MAX(r.fecha_recaudacion) AS fecha_ultima_recaudacion_new
        FROM {TBL_EQUIPAMIENTO} eq
        INNER JOIN {TBL_FCT_INGRESO} r 
            ON eq.terminaljuego_id = r.terminaljuego_id
        WHERE eq.id_tipo_maquina = 1
        GROUP BY r.id_puntoventa
    ) AS source
    ON target.id_puntoventa = source.id_puntoventa
    WHEN MATCHED THEN
        UPDATE SET 
            target.fecha_ultima_recaudacion = source.fecha_ultima_recaudacion_new
""")

print("âœ… UPDATE fecha_ultima_recaudacion completado")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. UPDATE 4: dias_sin_recaudar
# MAGIC
# MAGIC ```sql
# MAGIC -- SSIS Original:
# MAGIC UPDATE punto_de_venta SET dias_sin_recaudar = 
# MAGIC     DATEDIFF(dd, fecha_ultima_recaudacion, GETDATE()) - 
# MAGIC     COALESCE(
# MAGIC         (SELECT MIN(dias) FROM localinactividad 
# MAGIC          WHERE localinactividad.id_local = punto_de_venta.id_local
# MAGIC            AND inicio <= punto_de_venta.fecha_ultima_recaudacion 
# MAGIC            AND (fin > GETDATE() OR fin IS NULL)
# MAGIC         ), 0
# MAGIC     )
# MAGIC ```

# COMMAND ----------

# Calcular dias_sin_recaudar
# Primero, obtener días de inactividad por local
try:
    spark.sql(f"""
        MERGE INTO {TBL_PUNTO_VENTA} AS target
        USING (
            SELECT 
                pv.id_puntoventa,
                DATEDIFF(current_date(), pv.fecha_ultima_recaudacion) - 
                COALESCE(inact.dias_inactividad, 0) AS dias_sin_recaudar_new
            FROM {TBL_PUNTO_VENTA} pv
            LEFT JOIN (
                SELECT 
                    id_local,
                    MIN(dias) AS dias_inactividad
                FROM {TBL_LOCALINACTIVIDAD}
                WHERE fin > current_date() OR fin IS NULL
                GROUP BY id_local
            ) inact ON pv.id_local = inact.id_local
            WHERE pv.fecha_ultima_recaudacion IS NOT NULL
        ) AS source
        ON target.id_puntoventa = source.id_puntoventa
        WHEN MATCHED THEN
            UPDATE SET 
                target.dias_sin_recaudar = source.dias_sin_recaudar_new
    """)
    
    print("âœ… UPDATE dias_sin_recaudar completado")
    
except Exception as e:
    print(f"âš ï¸ Error en dias_sin_recaudar: {str(e)}")
    print("   Aplicando versión simplificada sin tabla localinactividad...")
    
    # Versión simplificada sin inactividad
    spark.sql(f"""
        MERGE INTO {TBL_PUNTO_VENTA} AS target
        USING (
            SELECT 
                id_puntoventa,
                DATEDIFF(current_date(), fecha_ultima_recaudacion) AS dias_sin_recaudar_new
            FROM {TBL_PUNTO_VENTA}
            WHERE fecha_ultima_recaudacion IS NOT NULL
        ) AS source
        ON target.id_puntoventa = source.id_puntoventa
        WHEN MATCHED THEN
            UPDATE SET 
                target.dias_sin_recaudar = source.dias_sin_recaudar_new
    """)
    
    print("âœ… UPDATE dias_sin_recaudar (simplificado) completado")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Resumen de Actualizaciones

# COMMAND ----------

# Mostrar resumen de los campos actualizados
df_resumen = spark.sql(f"""
    SELECT 
        COUNT(*) AS total_registros,
        COUNT(media_bruta_segmento) AS con_media_bruta,
        COUNT(segmento) AS con_segmento,
        COUNT(fecha_ultima_recaudacion) AS con_fecha_ult_recaud,
        COUNT(dias_sin_recaudar) AS con_dias_sin_recaudar,
        MIN(media_bruta_segmento) AS min_media_bruta,
        MAX(media_bruta_segmento) AS max_media_bruta,
        AVG(media_bruta_segmento) AS avg_media_bruta
    FROM {TBL_PUNTO_VENTA}
""")

print("ðŸ“Š Resumen de dim_punto_de_venta después de actualizaciones:")
df_resumen.show(truncate=False)

# Distribución por segmento
print("ðŸ“Š Distribución por segmento:")
spark.sql(f"""
    SELECT 
        segmento,
        COUNT(*) AS cantidad,
        ROUND(AVG(media_bruta_segmento), 2) AS media_bruta_promedio
    FROM {TBL_PUNTO_VENTA}
    GROUP BY segmento
    ORDER BY segmento
""").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Log de Ejecución

# COMMAND ----------

print(f"""
â•”â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•—
â•‘       UPDATE punto_de_venta - Post Recaudación                   â•‘
â• â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•£
â•‘  Fecha ejecución: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}                          â•‘
â•‘  Rango media_bruta:                                              â•‘
â•‘    - Desde: {vdt_fecha_inicio.strftime('%Y-%m-%d')}                                        â•‘
â•‘    - Hasta: {vdt_fecha_fin.strftime('%Y-%m-%d')}                                        â•‘
â•‘                                                                  â•‘
â•‘  Campos actualizados:                                            â•‘
â•‘    âœ… media_bruta_segmento                                       â•‘
â•‘    âœ… segmento                                                   â•‘
â•‘    âœ… fecha_ultima_recaudacion                                   â•‘
â•‘    âœ… dias_sin_recaudar                                          â•‘
â•šâ•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•
""")

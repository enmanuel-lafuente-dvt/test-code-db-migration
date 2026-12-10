# Databricks notebook source
# MAGIC %md
# MAGIC # Carga de costes_gastos_generales_ccaa (Staging)
# MAGIC
# MAGIC Este notebook implementa la carga de la tabla `costes_gastos_generales_ccaa` en la capa de staging.
# MAGIC
# MAGIC **Lógica de Negocio:**
# MAGIC 1.  **Fuentes:** 
# MAGIC     *   `dv_silver_ibm.siccod.xtcostadqmaq` (Costes Adquisición Máquina)
# MAGIC     *   `dv_silver_ibm.siccod.xtcostestmaq` (Costes Máquina - Estructura)
# MAGIC     *   `dv_silver_ibm.siccod.atbolsaanual` (Bolsa Anual - Solo Tasa)
# MAGIC     *   `dv_silver_ibm.siccod.htgastosvarnegeop` (Gastos Variables Negocio)
# MAGIC     *   **NOTA:** El DTSX original tiene 4 UNION ALL Inputs activos
# MAGIC 2.  **Transformación:**
# MAGIC     *   UNION ALL de las 4 fuentes con sus respectivas transformaciones
# MAGIC     *   Cálculo de importe según tipo (sin agregación - **NO hay Aggregate en el flujo**)
# MAGIC     *   Generación de fechas desde/hasta según ejercicio
# MAGIC     *   Tipo de coste: Estructura, Máquina, Tasa, Cantidad Fija, % Interconexión, D.Fija Interconexión
# MAGIC 3.  **Carga (Overwrite):**
# MAGIC     *   **Mode: Overwrite** (TRUNCATE + INSERT - reemplaza todos los datos).
# MAGIC 4.  **Destino:** `dv_silver_staging.ibm.costes_gastos_generales_ccaa`.
# MAGIC
# MAGIC **Proceso ETL origen (DatosMaestros.dtsx):**
# MAGIC - Lee datos de 4 tablas silver diferentes
# MAGIC - Aplica Derived Columns para fechas y tipos
# MAGIC - UNION ALL de las 4 fuentes
# MAGIC - Derived Column para calcular importe según tipo (NO HAY AGGREGATE)
# MAGIC - Trunca [dbo].[costes_gastos_generales_ccaa] al inicio
# MAGIC - Carga directa con Fast Load, TABLOCK y CHECK_CONSTRAINTS

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.functions import col, lit, when, current_date, concat, sum as _sum
from pyspark.sql.window import Window

# Framework imports
from dbx_library.catalog import ensure_table, get_catalog_name
from dbx_library.utils import get_spark, get_dbutils
from dbx_library.readers import read_catalog
from dbx_library.writers import overwrite_table

# COMMAND ----------

spark = get_spark()
dbutils = get_dbutils(spark=spark)

from dbx_library.params import get_env
ENV = get_env()

# Source: Silver IBM (SICCOD)
BASE_SOURCE_CATALOG = "silver_ibm"
source_catalog = get_catalog_name(base_catalog=BASE_SOURCE_CATALOG, env=ENV)
source_schema = "siccod"

# Target: Staging
BASE_TARGET_CATALOG = "silver_staging"
target_catalog = get_catalog_name(base_catalog=BASE_TARGET_CATALOG, env=ENV)
target_schema = "ibm"
target_table_name = "costes_gastos_generales_ccaa"

# Setup logger and config

# Tablas Origen
source_bolsa_anual = f"{source_catalog}.{source_schema}.atbolsaanual"
source_costes_maq_estructura = f"{source_catalog}.{source_schema}.xtcostestmaq"
source_costes_adq_maq = f"{source_catalog}.{source_schema}.xtcostadqmaq"
source_gastos_var = f"{source_catalog}.{source_schema}.htgastosvarnegeop"

# Tabla Destino
target_table = f"{target_catalog}.{target_schema}.{target_table_name}"

print(f"País: ESP")
print(f"Env: {ENV}")
print(f"Origen 1 (Bolsa Anual): {source_bolsa_anual}")
print(f"Origen 2 (Costes Máquina Estructura): {source_costes_maq_estructura}")
print(f"Origen 3 (Costes Adquisición Máquina): {source_costes_adq_maq}")
print(f"Origen 4 (Gastos Variables): {source_gastos_var}")
print(f"Destino: {target_table}")

# COMMAND ----------

# 1. Lectura y transformación de la primera fuente: atbolsaanual (Bolsa Anual - Solo TASA)
print("=== Procesando Fuente 1: Bolsa Anual (TASA) ===")
try:

    df_bolsa = spark.read.table(source_bolsa_anual)
    print(f"Registros leídos de atbolsaanual: {df_bolsa.count()}")
    # Filtrar años válidos (>= 1900)
    df_bolsa = df_bolsa.filter(col("bauejer") >= 1900)
    print(f"Registros de atbolsaanual tras filtrar años inválidos: {df_bolsa.count()}")

    # Transformaciones:
    # - Crear fechas desde/hasta a partir del ejercicio (bauejer)
    # - Calcular importe de TASA: bautasa
    # - tipo = "Tasa"
    # - tipo_importe = "Importe Anual"

    df_bolsa_transformed = df_bolsa.select(
        col("ugeid"),
        col("coaid"),
        # desde = año-01-01
        F.to_date(concat(col("bauejer").cast("string"), lit("-01-01")), "yyyy-MM-dd").alias("desde"),
        # hasta = año-12-31
        F.to_date(concat(col("bauejer").cast("string"), lit("-12-31")), "yyyy-MM-dd").alias("hasta"),
        lit(0).cast("decimal(12,4)").alias("importe_estructura"),
        lit(0).cast("decimal(12,4)").alias("importe_maquina"),
        col("bautasa").cast("decimal(12,4)").alias("importe_tasa"),
        lit(0).cast("decimal(12,2)").alias("importe_cfija"),
        lit(0).cast("decimal(12,2)").alias("fija_interconexion"),
        lit(0).cast("decimal(12,2)").alias("porc_interconexion"),
        lit("Tasa").alias("tipo"),
        lit("Importe Anual").alias("tipo_importe")
    )

    print(f"Registros transformados de Bolsa Anual (Tasa): {df_bolsa_transformed.count()}")
    
except Exception as e:
    print(f"ERROR al leer/transformar Bolsa Anual: {e}")
    raise

# COMMAND ----------

# 2. Lectura y transformación de la segunda fuente: xtcostestmaq (Costes Máquina Estructura)
print("=== Procesando Fuente 2: Costes Máquina Estructura ===")
try:
    df_costes_maq_est = spark.read.table(source_costes_maq_estructura)
    print(f"Registros leídos de xtcostestmaq: {df_costes_maq_est.count()}")
    
    # Transformaciones:
    # - Crear fechas desde/hasta a partir del ejercicio (cemejer)
    # - Calcular importe de máquina: cemimpte
    # - tipo = "Coste Estructura"
    # - tipo_importe = "Importe Diario"
    # - id_tipo_maquina = -1
    
    df_costes_maq_est_transformed = df_costes_maq_est.select(
        col("ugeid"),
        col("coaid"),
        # desde = año-01-01
        F.to_date(concat(col("cemejer").cast("string"), lit("-01-01")), "yyyy-MM-dd").alias("desde"),
        # hasta = año-12-31
        F.to_date(concat(col("cemejer").cast("string"), lit("-12-31")), "yyyy-MM-dd").alias("hasta"),
        col("cemimpte").cast("decimal(12,4)").alias("importe_estructura"),
        lit(0).cast("decimal(12,4)").alias("importe_maquina"),
        lit(0).cast("decimal(12,4)").alias("importe_tasa"),
        lit(0).cast("decimal(12,2)").alias("importe_cfija"),
        lit(0).cast("decimal(12,2)").alias("fija_interconexion"),
        lit(0).cast("decimal(12,2)").alias("porc_interconexion"),
        lit("Coste Estructura").alias("tipo"),
        lit("Importe Diario").alias("tipo_importe")
    )
    
    print(f"Registros transformados de Costes Máquina Estructura: {df_costes_maq_est_transformed.count()}")
    
except Exception as e:
    print(f"ERROR al leer/transformar Costes Máquina Estructura: {e}")
    raise

# COMMAND ----------

# 3. Lectura y transformación de la tercera fuente: xtcostadqmaq (Costes Adquisición Máquina)
print("=== Procesando Fuente 3: Costes Adquisición Máquina ===")
try:
    df_costes_adq_maq = spark.read.table(source_costes_adq_maq)
    print(f"Registros leídos de xtcostadqmaq: {df_costes_adq_maq.count()}")
    
    # Transformaciones:
    # - Crear fechas desde/hasta a partir del ejercicio (camejer)
    # - Calcular importe de máquina: camimpte
    # - tipo = "Coste Máquina"
    # - tipo_importe = "Importe Diario"
    # - id_tipo_maquina = -1
    
    df_costes_adq_maq_transformed = df_costes_adq_maq.select(
        col("ugeid"),
        col("coaid"),
        # desde = año-01-01
        F.to_date(concat(col("camejer").cast("string"), lit("-01-01")), "yyyy-MM-dd").alias("desde"),
        # hasta = año-12-31
        F.to_date(concat(col("camejer").cast("string"), lit("-12-31")), "yyyy-MM-dd").alias("hasta"),
        lit(0).cast("decimal(12,4)").alias("importe_estructura"),
        col("camimpte").cast("decimal(12,4)").alias("importe_maquina"),
        lit(0).cast("decimal(12,4)").alias("importe_tasa"),
        lit(0).cast("decimal(12,2)").alias("importe_cfija"),
        lit(0).cast("decimal(12,2)").alias("fija_interconexion"),
        lit(0).cast("decimal(12,2)").alias("porc_interconexion"),
        lit("Coste Máquina").alias("tipo"),
        lit("Importe Diario").alias("tipo_importe")
    )
    
    print(f"Registros transformados de Costes Adquisición Máquina: {df_costes_adq_maq_transformed.count()}")
    
except Exception as e:
    print(f"ERROR al leer/transformar Costes Adquisición Máquina: {e}")
    raise

# COMMAND ----------

# DIAGNÓSTICO: Verificar valores de tilid existentes
print("=== DIAGNÓSTICO: Valores de tilid en htgastosvarnegeop ===")
df_tilid_check = spark.read.table(source_gastos_var)
print("Valores únicos de tilid y su cantidad:")
df_tilid_check.groupBy("tilid").count().orderBy("tilid").show()

# COMMAND ----------

# 4. Lectura y transformación de la cuarta fuente: htgastosvarnegeop (Gastos Variables)
print("=== Procesando Fuente 4: Gastos Variables Negocio ===")
try:
    df_gastos_var = spark.read.table(source_gastos_var)
    print(f"Registros leídos de htgastosvarnegeop: {df_gastos_var.count()}")
    
    # Transformaciones según DTSX:
    # - Fechas desde/hasta vienen de fecha_inicio y fecha_fin
    # - tipo según tilid (VALORES REALES EN DATOS):
    #   * tilid = 100 â†’ tipo = "Cantidad Fija", importe_cfija = importe (28 registros)
    #   * tilid = 101 â†’ tipo = "% Interconexión", porc_interconexion = importe (1 registro)
    #   * tilid = 102 â†’ tipo = "D.Fija Interconexión", fija_interconexion = importe (1 registro)
    #   * tilid = 111 â†’ DESCONOCIDO (1 registro) - NO MAPEADO, verificar con negocio qué es
    # - tipo_importe según tipoimporte: "IMPD" â†’ "Importe Día", otro â†’ "Porcentaje"
    # - id_tipo_maquina = 1 (constante en DTSX)
    #
    # NOTA: El campo "Tasa" (tilid = 103?) NO EXISTE en los datos actuales de htgastosvarnegeop
    
    df_gastos_var_transformed = df_gastos_var.select(
        col("ugeid"),
        col("coaid"),
        col("fecha_inicio").alias("desde"),
        col("fecha_fin").alias("hasta"),
        lit(0).cast("decimal(12,4)").alias("importe_estructura"),
        lit(0).cast("decimal(12,4)").alias("importe_maquina"),
        lit(0).cast("decimal(12,4)").alias("importe_tasa"),  # Siempre 0 - no hay tilid = 103
        # tilid = 100 â†’ Cantidad Fija
        when(col("tilid") == 100, col("importe")).otherwise(lit(0)).cast("decimal(12,2)").alias("importe_cfija"),
        # tilid = 102 â†’ Fija Interconexión
        when(col("tilid") == 102, col("importe")).otherwise(lit(0)).cast("decimal(12,2)").alias("fija_interconexion"),
        # tilid = 101 â†’ % Interconexión
        when(col("tilid") == 101, col("importe")).otherwise(lit(0)).cast("decimal(12,2)").alias("porc_interconexion"),
        # Tipo según tilid
        when(col("tilid") == 100, lit("Cantidad Fija"))
        .when(col("tilid") == 101, lit("% Interconexión"))
        .when(col("tilid") == 102, lit("D.Fija Interconexión"))
        # TODO: Verificar qué es tilid = 111 con el área de negocio
        # .when(col("tilid") == 111, lit("???"))
        .otherwise(lit("Desconocido")).alias("tipo"),
        # Tipo de importe según tipoimporte
        when(col("tipoimporte") == "IMPD", lit("Importe Día"))
        .otherwise(lit("Porcentaje")).alias("tipo_importe")
    )
    
    print(f"Registros transformados de Gastos Variables: {df_gastos_var_transformed.count()}")
    
except Exception as e:
    print(f"ERROR al leer/transformar Gastos Variables: {e}")
    raise

# COMMAND ----------

# 5. UNION ALL de las 4 fuentes
print("=== Ejecutando UNION ALL de las 4 fuentes ===")
df_union = df_bolsa_transformed \
    .unionByName(df_costes_maq_est_transformed) \
    .unionByName(df_costes_adq_maq_transformed) \
    .unionByName(df_gastos_var_transformed)

print(f"Total registros después de UNION ALL: {df_union.count()}")

# Mostrar muestra
print("--- Muestra de datos después de UNION ALL (primeras 10 filas) ---")
df_union.show(10, truncate=False)

# COMMAND ----------

# 6. REPLACENULL en campos numéricos y calcular id_tipo_maquina = 1
print("=== Aplicando REPLACENULL y calculando id_tipo_maquina ===")
# El DTSX después del UNION ALL:
# 1. Aplica REPLACENULL(campo, 0) a todos los campos numéricos
# 2. Calcula id_tipo_maquina = 1 (constante para todos los registros)

df_with_tipo_maquina = df_union.select(
    col("ugeid"),
    col("coaid"),
    col("desde"),
    col("hasta"),
    lit(1).cast("int").alias("id_tipo_maquina"),  # Constante 1 para TODOS los registros
    col("tipo"),
    col("tipo_importe"),
    F.coalesce(col("importe_estructura"), lit(0)).alias("importe_estructura"),
    F.coalesce(col("importe_maquina"), lit(0)).alias("importe_maquina"),
    F.coalesce(col("importe_tasa"), lit(0)).alias("importe_tasa"),
    F.coalesce(col("importe_cfija"), lit(0)).alias("importe_cfija"),
    F.coalesce(col("fija_interconexion"), lit(0)).alias("fija_interconexion"),
    F.coalesce(col("porc_interconexion"), lit(0)).alias("porc_interconexion")
)

# 7. Calcular importe según el campo tipo (lógica del DTSX: Derived Column)
print("=== Calculando importe según tipo ===")
# El DTSX calcula el importe según el valor de tipo:
# - tipo = "Cantidad Fija" â†’ importe = importe_cfija
# - tipo = "% Interconexión" â†’ importe = porc_interconexion
# - tipo = "D.Fija Interconexión" â†’ importe = fija_interconexion
# - tipo = "Tasa" â†’ importe = importe_tasa
# - tipo = "Coste Estructura" â†’ importe = importe_estructura
# - tipo = "Coste Máquina" â†’ importe = importe_maquina
# - otro â†’ importe = 0

df_final = df_with_tipo_maquina.select(
    col("id_tipo_maquina"),
    col("ugeid").alias("id_delegacion"),
    col("coaid").alias("id_comunidad"),
    col("desde"),
    col("hasta"),
    col("tipo"),
    col("tipo_importe"),
    when(col("tipo") == "Cantidad Fija", col("importe_cfija"))
    .when(col("tipo") == "% Interconexión", col("porc_interconexion"))
    .when(col("tipo") == "D.Fija Interconexión", col("fija_interconexion"))
    .when(col("tipo") == "Tasa", col("importe_tasa"))
    .when(col("tipo") == "Coste Estructura", col("importe_estructura"))
    .when(col("tipo") == "Coste Máquina", col("importe_maquina"))
    .otherwise(lit(0))
    .cast("decimal(12,4)")
    .alias("importe")
)

# 8. Generar cosgasgenccaaid (PK secuencial) y fcreacion (timestamp actual)
print("=== Generando cosgasgenccaaid (PK) y fcreacion ===")
# En Databricks, debemos generar manualmente estos campos que en SQL Server son IDENTITY y DEFAULT
from pyspark.sql.window import Window

# Generar ID secuencial usando row_number()
window_spec = Window.orderBy(F.monotonically_increasing_id())
df_final_with_pk = df_final.withColumn("cosgasgenccaaid", F.row_number().over(window_spec).cast("bigint")) \
                            .withColumn("fcreacion", F.current_timestamp())

# Reordenar columnas para que cosgasgenccaaid sea la primera
df_final_with_pk = df_final_with_pk.select(
    "cosgasgenccaaid",
    "id_tipo_maquina",
    "id_delegacion",
    "id_comunidad",
    "desde",
    "hasta",
    "tipo",
    "importe",
    "tipo_importe",
    "fcreacion"
)

# Mostrar esquema final
print("--- Esquema tabla destino ---")
df_final_with_pk.printSchema()

# Mostrar muestra
print("--- Muestra de datos finales (primeras 10 filas) ---")
df_final_with_pk.show(10, truncate=False)

# COMMAND ----------

# 9. Ensure target table exists
print(f"Verificando tabla {target_table}...")
ensure_table(
    spark=spark,
    catalog_name=target_catalog,
    schema_name=target_schema,
    table_name=target_table_name,
    schema=df_final_with_pk.schema,
)
print(f"Tabla destino verificada: {target_table}")

# COMMAND ----------

# 10. Escritura a la tabla destino
print(f"Cargando datos a {target_table}...")
print("Modo: Overwrite (TRUNCATE + INSERT)")

try:
    # Contar registros a insertar
    count_final = df_final_with_pk.count()
    print(f"Total registros a cargar: {count_final}")
    
    # Escribir a tabla destino
    result = overwrite_table(
        df=df_final_with_pk,
        catalog_name=target_catalog,
        schema_name=target_schema,
        table_name=target_table_name,
        writer_options={"overwriteSchema": "true"}
    )
    
    print(f"âœ… {result}")
    print(f"âœ“ Carga completada exitosamente en {target_table}")
    print(f"âœ“ Registros cargados: {count_final}")
    
except Exception as e:
    print(f"ERROR al escribir a tabla destino: {e}")
    raise

# COMMAND ----------

# 11. Validación de carga
print("=== VALIDACIÓN DE CARGA ===")
df_check = spark.read.table(target_table)
count_destino = df_check.count()

# Calcular total esperado
count_union = df_union.count()

print(f"Registros en UNION ALL: {count_union}")
print(f"Registros en destino: {count_destino}")

if count_union == count_destino:
    print("âœ“ Validación OK: El conteo de registros coincide")
else:
    print(f"âœ— Advertencia: Diferencia de {abs(count_union - count_destino)} registros")

# Mostrar muestra final
print("--- Muestra tabla destino (primeras 5 filas) ---")
df_check.show(5, truncate=False)

# Mostrar estadísticas por tipo
print("--- Estadísticas por tipo de coste ---")
df_check.groupBy("tipo").count().orderBy("tipo").show()

print("--- Estadísticas por tipo de importe ---")
df_check.groupBy("tipo_importe").count().orderBy("tipo_importe").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Resumen de la Carga
# MAGIC
# MAGIC - **Origen 1:** `atbolsaanual` (Bolsa Anual - Costes Estructura)
# MAGIC - **Origen 2:** `xtcostestmaq` (Costes Máquina Estructura)
# MAGIC - **Origen 3:** `xtcostadqmaq` (Costes Adquisición Máquina)
# MAGIC - **Origen 4:** `htgastosvarnegeop` (Gastos Variables Negocio)
# MAGIC - **Destino:** `costes_gastos_generales_ccaa` (Staging)
# MAGIC - **Columnas:** 10 (id_tipo_maquina, id_delegacion, id_comunidad, desde, hasta, tipo, tipo_importe, importe, fcreacion)
# MAGIC - **Transformaciones:** 
# MAGIC   - UNION ALL de 4 fuentes
# MAGIC   - Cálculo de fechas desde/hasta basado en ejercicio
# MAGIC   - Cálculo de importe según tipo (sin agregación, lógica DTSX exacta)
# MAGIC - **Filtros:** Años >= 1900 en atbolsaanual
# MAGIC - **Modo:** Overwrite (TRUNCATE + INSERT)

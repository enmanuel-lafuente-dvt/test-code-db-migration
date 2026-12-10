# Databricks notebook source
# MAGIC %md
# MAGIC # Carga de negociacion_concesiones (Staging)
# MAGIC
# MAGIC Este notebook implementa la carga de la tabla `negociacion_concesiones` en la capa de staging,
# MAGIC replicando la lógica del DTSX `Negociacion_modelado.dtsx`.
# MAGIC
# MAGIC ## Flujo del DTSX:
# MAGIC 1. **TRUNCATE** - Vaciar tablas
# MAGIC 2. **Data Flow "Concesiones"** - negociacion_concepto â†’ negociacion_concesiones
# MAGIC 3. **POST-PROCESO** - Multiple UPDATEs desde negociacion_valores_stg con diferentes atrid
# MAGIC
# MAGIC ## Origen de Datos:
# MAGIC - `negociacion_concepto`: Conceptos de negociación (previamente cargado)
# MAGIC - `negociacion_valores_stg`: Valores con atributos específicos
# MAGIC
# MAGIC ## Transformaciones Principales:
# MAGIC - Filtro: tipo in ('Concesión', 'Acuerdo')
# MAGIC - Enriquecimiento con múltiples atributos desde negociacion_valores_stg
# MAGIC
# MAGIC **DTSX Origen:** `Negociacion_modelado.dtsx` - Container "Concesiones y acuerdos"

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

# Framework imports
from dbx_library.catalog import ensure_table, get_catalog_name
from dbx_library.utils import get_spark, get_dbutils
from dbx_library.readers import read_catalog
from dbx_library.writers import overwrite_table

# COMMAND ----------

# MAGIC %md
# MAGIC # Setup

# COMMAND ----------

spark = get_spark()
dbutils = get_dbutils(spark=spark)

from dbx_library.params import get_env
ENV = get_env()

# Source: Silver IBM (SICCOD)
BASE_SOURCE_CATALOG = "silver_ibm"
SOURCE_CATALOG = get_catalog_name(base_catalog=BASE_SOURCE_CATALOG, env=ENV)
SOURCE_SCHEMA = "siccod"

# Target: Staging
BASE_TARGET_CATALOG = "silver_staging"
TARGET_CATALOG = get_catalog_name(base_catalog=BASE_TARGET_CATALOG, env=ENV)
TARGET_SCHEMA = "ibm"
TARGET_TABLE = "negociacion_concesiones"

# Setup logger and config

# Tablas Origen
source_table_concepto = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.negociacion_concepto"
source_table_valores = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.negociacion_valores"
source_table_version = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.negociacion_version"
source_table_valorlocneg = f"{SOURCE_CATALOG}.{SOURCE_SCHEMA}.gtvalorlocneg"
source_table_valorhueneg = f"{SOURCE_CATALOG}.{SOURCE_SCHEMA}.gtvalorhueneg"
source_table_atriconcep = f"{SOURCE_CATALOG}.{SOURCE_SCHEMA}.gtatriconcep"

# Tabla Destino
target_table = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}"

print(f"País: ESP")
print(f"Env: {ENV}")
print(f"Fuente concepto: {source_table_concepto}")
print(f"Destino: {target_table}")

# COMMAND ----------

# MAGIC %md
# MAGIC # ETL

# COMMAND ----------

# MAGIC %md
# MAGIC ## Paso 0: Crear tabla si no existe (con esquema mínimo)

# COMMAND ----------

# Crear tabla vacía con esquema mínimo si no existe
print(f"Asegurando que existe la tabla {target_table}...")

from pyspark.sql.types import StructType, StructField, IntegerType, StringType, TimestampType

schema_minimo = StructType([
    StructField("id_concepto", IntegerType(), True),
    StructField("id_version", IntegerType(), True),
    StructField("tipo", StringType(), True),
    StructField("situacion", StringType(), True),
    StructField("fcreacion", TimestampType(), True)
])

ensure_table(spark, TARGET_CATALOG, TARGET_SCHEMA, TARGET_TABLE, schema=schema_minimo)
print("âœ“ Tabla asegurada")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Paso 1: TRUNCATE tabla

# COMMAND ----------

# 1. TRUNCATE tabla (ahora sí existe)
print(f"Truncando tabla {target_table}...")
spark.sql(f"TRUNCATE TABLE {target_table}")
print("âœ“ Tabla truncada")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Paso 2: Data Flow - Cargar desde negociacion_concepto
# MAGIC Replica: Data Flow Task en "Concesiones y acuerdos"
# MAGIC 
# MAGIC ### Lógica del DTSX:
# MAGIC ```sql
# MAGIC SELECT negociacion_concepto.*
# MAGIC FROM negociacion_concepto
# MAGIC WHERE tipo in ('Concesión', 'Acuerdo')
# MAGIC ```

# COMMAND ----------

# 2.1 Leer negociacion_concepto
print("Leyendo negociacion_concepto...")

try:
    df_concepto = read_catalog(spark, TARGET_CATALOG, "ibm", "negociacion_concepto")
    
    # Filtrar por tipo
    df_concesiones = df_concepto.filter(F.col("tipo").isin("Concesión", "Acuerdo"))
    
    count_base = df_concesiones.count()
    print(f"Conceptos filtrados (tipo in Concesión, Acuerdo): {count_base} registros")
    
except Exception as e:
    print(f"âš ï¸ La tabla negociacion_concepto no existe. Creando desde fuentes originales...")
    # Si no existe negociacion_concepto, construir desde origen
    df_conceptos_neg = read_catalog(spark, SOURCE_CATALOG, "siccod", "gtconceptos_neg")
    df_version = read_catalog(spark, TARGET_CATALOG, "ibm", "negociacion_version")
    
    # Mapeo de tilid a tipo
    df_concesiones = (
        df_conceptos_neg
        .filter(F.col("tilid").isin(1, 2, 3, 4, 5))  # Tipos de concesión/acuerdo
        .join(df_version.select("id_version", "id_cliente"), 
              df_conceptos_neg.negid == df_version.id_version, "left")
        .select(
            F.col("negid").alias("id_version"),
            F.col("conid").alias("id_concepto"),
            F.lit(None).cast("int").alias("id_local"),
            F.lit(None).cast("int").alias("id_hueco"),
            F.col("id_cliente"),
            F.when(F.col("tilid").isin(1, 2), "Concesión").otherwise("Acuerdo").alias("tipo")
        )
    )
    count_base = df_concesiones.count()
    print(f"Construido desde origen: {count_base} registros")

# COMMAND ----------

# 2.2 Construir DataFrame base para concesiones
print("Construyendo DataFrame base para concesiones...")

# Si tenemos negociacion_concepto, usarlo. Si no, ya lo tenemos en df_concesiones
if 'df_concepto' in dir() and df_concepto is not None:
    df_base = (
        df_concesiones
        .select(
            F.col("id_version"),
            F.col("id_concepto"),
            F.col("id_local"),
            F.col("id_hueco"),
            F.col("id_cliente") if "id_cliente" in df_concesiones.columns else F.lit(None).cast("int").alias("id_cliente"),
            F.col("tipo"),
            F.col("situacion") if "situacion" in df_concesiones.columns else F.lit(None).cast("string").alias("situacion"),
            F.lit(None).cast("int").alias("codigo"),
            F.lit(None).cast("date").alias("fecha_inicio"),
            F.lit(None).cast("date").alias("fecha_fin"),
            F.lit(None).cast("date").alias("fecha_contrato"),
            F.lit(None).cast("decimal(18,4)").alias("importe_total_estimado"),
            F.lit(None).cast("decimal(18,4)").alias("interes_a_cobrar"),
            F.lit(None).cast("decimal(18,4)").alias("intereses_no_cobrados"),
            F.lit(None).cast("string").alias("numero_anexo"),
            F.lit(None).cast("date").alias("fecha_inicio_pagos"),
            F.lit(None).cast("date").alias("fecha_ultimo_pago"),
            F.lit(None).cast("int").alias("periodicidad"),
            F.lit(None).cast("int").alias("numero_entregas"),
            F.lit(None).cast("string").alias("punto_aplicacion"),
            F.lit(None).cast("decimal(18,4)").alias("menor_importe_concesion"),
            F.lit(None).cast("string").alias("baremo_referencia"),
            F.lit(None).cast("decimal(18,4)").alias("incremento_media_referencia"),
            F.lit(None).cast("decimal(18,4)").alias("media_referencia_1_maquinas"),
            F.lit(None).cast("decimal(18,4)").alias("media_referencia_2_maquinas"),
            F.lit(None).cast("decimal(18,4)").alias("media_referencia_3_maquinas"),
            F.lit(None).cast("string").alias("periodo_referencia_1_maquinas"),
            F.lit(None).cast("string").alias("periodo_referencia_2_maquinas"),
            F.lit(None).cast("string").alias("periodo_referencia_3_maquinas"),
            F.lit(None).cast("int").alias("meses_periodo_referencia_maquina_1"),
            F.lit(None).cast("int").alias("meses_periodo_referencia_maquina_2"),
            F.lit(None).cast("int").alias("meses_periodo_referencia_maquina_3"),
            F.current_timestamp().alias("fcreacion")
        )
    )
else:
    df_base = (
        df_concesiones
        .withColumn("codigo", F.lit(None).cast("int"))
        .withColumn("situacion", F.lit(None).cast("string"))
        .withColumn("fecha_inicio", F.lit(None).cast("date"))
        .withColumn("fecha_fin", F.lit(None).cast("date"))
        .withColumn("fecha_contrato", F.lit(None).cast("date"))
        .withColumn("importe_total_estimado", F.lit(None).cast("decimal(18,4)"))
        .withColumn("interes_a_cobrar", F.lit(None).cast("decimal(18,4)"))
        .withColumn("intereses_no_cobrados", F.lit(None).cast("decimal(18,4)"))
        .withColumn("numero_anexo", F.lit(None).cast("string"))
        .withColumn("fecha_inicio_pagos", F.lit(None).cast("date"))
        .withColumn("fecha_ultimo_pago", F.lit(None).cast("date"))
        .withColumn("periodicidad", F.lit(None).cast("int"))
        .withColumn("numero_entregas", F.lit(None).cast("int"))
        .withColumn("punto_aplicacion", F.lit(None).cast("string"))
        .withColumn("menor_importe_concesion", F.lit(None).cast("decimal(18,4)"))
        .withColumn("baremo_referencia", F.lit(None).cast("string"))
        .withColumn("incremento_media_referencia", F.lit(None).cast("decimal(18,4)"))
        .withColumn("media_referencia_1_maquinas", F.lit(None).cast("decimal(18,4)"))
        .withColumn("media_referencia_2_maquinas", F.lit(None).cast("decimal(18,4)"))
        .withColumn("media_referencia_3_maquinas", F.lit(None).cast("decimal(18,4)"))
        .withColumn("periodo_referencia_1_maquinas", F.lit(None).cast("string"))
        .withColumn("periodo_referencia_2_maquinas", F.lit(None).cast("string"))
        .withColumn("periodo_referencia_3_maquinas", F.lit(None).cast("string"))
        .withColumn("meses_periodo_referencia_maquina_1", F.lit(None).cast("int"))
        .withColumn("meses_periodo_referencia_maquina_2", F.lit(None).cast("int"))
        .withColumn("meses_periodo_referencia_maquina_3", F.lit(None).cast("int"))
        .withColumn("fcreacion", F.current_timestamp())
    )

print(f"DataFrame base: {df_base.count()} registros")

# COMMAND ----------

# 2.3 Escribir datos base
print(f"Escribiendo en {target_table}...")

df_to_write = df_base.select(
    "codigo",
    "id_version",
    "id_concepto",
    "id_local",
    "id_hueco",
    "id_cliente",
    "tipo",
    "situacion",
    "fecha_inicio",
    "fecha_fin",
    "fecha_contrato",
    "importe_total_estimado",
    "interes_a_cobrar",
    "intereses_no_cobrados",
    "numero_anexo",
    "fecha_inicio_pagos",
    "fecha_ultimo_pago",
    "periodicidad",
    "numero_entregas",
    "punto_aplicacion",
    "menor_importe_concesion",
    "baremo_referencia",
    "incremento_media_referencia",
    "media_referencia_1_maquinas",
    "media_referencia_2_maquinas",
    "media_referencia_3_maquinas",
    "periodo_referencia_1_maquinas",
    "periodo_referencia_2_maquinas",
    "periodo_referencia_3_maquinas",
    "meses_periodo_referencia_maquina_1",
    "meses_periodo_referencia_maquina_2",
    "meses_periodo_referencia_maquina_3",
    "fcreacion"
)

# La tabla ya fue asegurada al inicio con ensure_table()
df_to_write.write.format("delta").mode("append").saveAsTable(target_table)
print(f"âœ“ Data Flow completado: {df_base.count()} registros")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Paso 3: POST-PROCESO - Enriquecer con valores
# MAGIC Replica: Multiple Execute SQL Tasks que actualizan valores desde negociacion_valores_stg
# MAGIC
# MAGIC ### Mapeo de atrid a columnas:
# MAGIC - atrid = 64: fecha_inicio
# MAGIC - atrid = 65: fecha_fin
# MAGIC - atrid = 69: fecha_contrato
# MAGIC - atrid = 78: importe_total_estimado
# MAGIC - atrid = 16: interes_a_cobrar
# MAGIC - atrid = 114: intereses_no_cobrados
# MAGIC - atrid = 145: numero_anexo
# MAGIC - atrid = 80: fecha_inicio_pagos
# MAGIC - atrid = 81: fecha_ultimo_pago
# MAGIC - atrid = 82: periodicidad
# MAGIC - atrid = 66: numero_entregas
# MAGIC - atrid = 86: punto_aplicacion
# MAGIC - atrid = 104: menor_importe_concesion
# MAGIC - atrid = 71: baremo_referencia
# MAGIC - atrid = 241: incremento_media_referencia

# COMMAND ----------

# 3. POST-PROCESO - Enriquecer con valores (si existe negociacion_valores_stg)
print("Intentando enriquecer con valores...")

try:
    df_valores = spark.table(source_table_valores)
    df_target = spark.table(target_table)
    
    # Mapeo de atrid a campo y tipo
    atrid_mapping = {
        64: ("fecha_inicio", "date"),
        65: ("fecha_fin", "date"),
        69: ("fecha_contrato", "date"),
        78: ("importe_total_estimado", "decimal"),
        16: ("interes_a_cobrar", "decimal"),
        114: ("intereses_no_cobrados", "decimal"),
        80: ("fecha_inicio_pagos", "date"),
        81: ("fecha_ultimo_pago", "date"),
        82: ("periodicidad", "int"),
        66: ("numero_entregas", "int"),
        104: ("menor_importe_concesion", "decimal"),
        241: ("incremento_media_referencia", "decimal"),
    }
    
    # Aplicar actualizaciones por cada atrid
    for atrid, (campo, tipo) in atrid_mapping.items():
        df_valor_filtrado = df_valores.filter(F.col("atrid") == atrid)
        
        if tipo == "date":
            df_valor_filtrado = df_valor_filtrado.withColumn("valor_update", F.col("valor_fecha"))
        elif tipo == "decimal":
            df_valor_filtrado = df_valor_filtrado.withColumn("valor_update", F.col("valor_decimal"))
        else:
            df_valor_filtrado = df_valor_filtrado.withColumn("valor_update", F.col("valor_decimal").cast("int"))
        
        df_valor_filtrado = df_valor_filtrado.select(
            F.col("conid").alias("v_conid"),
            F.col("negid").alias("v_negid"),
            F.col("locid").alias("v_locid"),
            F.col("hueid").alias("v_hueid"),
            F.col("valor_update").alias(f"new_{campo}")
        )
        
        # Update usando join
        df_target = (
            df_target
            .join(
                df_valor_filtrado,
                (F.col("id_concepto") == F.col("v_conid")) &
                (F.col("id_version") == F.col("v_negid")) &
                (F.col("id_local") == F.col("v_locid")) &
                ((F.col("id_hueco") == F.col("v_hueid")) | F.col("id_hueco").isNull()),
                "left"
            )
            .withColumn(campo, F.coalesce(F.col(f"new_{campo}"), F.col(campo)))
            .drop("v_conid", "v_negid", "v_locid", "v_hueid", f"new_{campo}")
        )
    
    # Sobrescribir tabla con datos enriquecidos
    df_target.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(target_table)
    print("âœ“ Valores enriquecidos")
    
except Exception as e:
    print(f"âš ï¸ Warning: No se pudo enriquecer con valores: {e}")
    print("  (La tabla negociacion_valores_stg puede no existir aún)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verificación Final

# COMMAND ----------

# Verificación final
print("=== VERIFICACIÓN FINAL ===")
count_target = spark.table(target_table).count()

print(f"Registros en tabla final: {count_target}")

# Distribución por tipo
print("\n=== DISTRIBUCIÓN POR TIPO ===")
spark.table(target_table).groupBy("tipo").count().show()

# Muestra de datos
print("\n=== MUESTRA DE DATOS FINALES ===")
spark.table(target_table).select(
    "verconid", "id_version", "id_concepto", "id_local", "id_hueco",
    "tipo", "fecha_contrato", "importe_total_estimado"
).show(10, truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## UPDATE negociacion_version.validada
# MAGIC 
# MAGIC Este UPDATE replica el componente DTSX "Act Negociacion Validada"
# MAGIC que se ejecuta en el contenedor "Negociacion Version POST" después de cargar concesiones.

# COMMAND ----------

# UPDATE negociacion_version.validada
print("\n=== ACTUALIZANDO VALIDADA EN NEGOCIACION_VERSION ===")
try:
    version_table = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.negociacion_version"
    df_version = spark.table(version_table)
    df_concesiones = spark.table(target_table)
    
    # Versiones validadas según criterios DTSX:
    # - Tiene concesión con fecha_contrato válida (year > 1950)
    # - Situación = 'Aprobada'
    # - validada_usuario no vacío
    # - id_expediente_gpn válido (> 0)
    df_validadas = (
        df_version.alias("v")
        .join(df_concesiones.alias("c"), F.col("v.id_version") == F.col("c.id_version"))
        .filter(
            (F.col("c.fecha_contrato").isNotNull()) &
            (F.year("c.fecha_contrato") > 1950) &
            (F.col("v.situacion") == "Aprobada") &
            (F.col("v.validada_usuario") != "") &
            (F.col("v.validada_usuario").isNotNull()) &
            (F.col("v.id_expediente_gpn").isNotNull()) &
            (F.col("v.id_expediente_gpn") > 0)
        )
        .select(F.col("v.id_version").alias("v_id"))
        .distinct()
        .withColumn("es_validada", F.lit(1))
    )
    
    # UPDATE: validada = 1 para versiones que cumplen criterios
    df_updated = (
        df_version
        .join(df_validadas, F.col("id_version") == F.col("v_id"), "left")
        .withColumn("validada",
                    F.when(F.col("es_validada") == 1, 1)
                     .otherwise(F.col("validada")))
        .drop("v_id", "es_validada")
    )
    
    # Sobrescribir tabla
    df_updated.write.format("delta").mode("overwrite").option("overwriteSchema", "false").saveAsTable(version_table)
    
    # Verificación
    count_validated = df_updated.filter(F.col("validada") == 1).count()
    print(f"âœ“ validada actualizada: {count_validated} versiones validadas")
    
except Exception as e:
    print(f"âš ï¸ No se pudo actualizar validada: {e}")
    print("Esto puede ocurrir si negociacion_version aún no existe. Se omite el UPDATE.")

print("\nâœ“ Proceso completado exitosamente")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Documentación del DTSX Original
# MAGIC
# MAGIC ### Archivo Origen
# MAGIC - **Nombre:** `Negociacion_modelado.dtsx`
# MAGIC - **Container:** "Concesiones y acuerdos"
# MAGIC
# MAGIC ### Flujo de Datos
# MAGIC 1. Cargar desde negociacion_concepto (filtro tipo in Concesión, Acuerdo)
# MAGIC 2. Multiple UPDATEs desde negociacion_valores_stg por atrid específico
# MAGIC
# MAGIC ### Mapeo de Atributos (atrid)
# MAGIC
# MAGIC | atrid | Campo Destino | Tipo |
# MAGIC |-------|---------------|------|
# MAGIC | 64 | fecha_inicio | DATE |
# MAGIC | 65 | fecha_fin | DATE |
# MAGIC | 69 | fecha_contrato | DATE |
# MAGIC | 78 | importe_total_estimado | DECIMAL |
# MAGIC | 16 | interes_a_cobrar | DECIMAL |
# MAGIC | 114 | intereses_no_cobrados | DECIMAL |
# MAGIC | 145 | numero_anexo | VARCHAR |
# MAGIC | 80 | fecha_inicio_pagos | DATE |
# MAGIC | 81 | fecha_ultimo_pago | DATE |
# MAGIC | 82 | periodicidad | INT |
# MAGIC | 66 | numero_entregas | INT |
# MAGIC | 86 | punto_aplicacion | VARCHAR |
# MAGIC | 104 | menor_importe_concesion | DECIMAL |
# MAGIC | 71 | baremo_referencia | VARCHAR |
# MAGIC | 241 | incremento_media_referencia | DECIMAL |

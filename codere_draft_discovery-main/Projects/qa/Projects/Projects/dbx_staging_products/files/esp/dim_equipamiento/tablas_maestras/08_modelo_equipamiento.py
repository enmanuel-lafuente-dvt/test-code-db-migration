# Databricks notebook source
# MAGIC %md
# MAGIC # Tabla Maestra: Modelo Equipamiento
# MAGIC
# MAGIC **Fuente SSIS:** integracion dimensiones.dtsx
# MAGIC
# MAGIC ## Flujo DTSX Analizado:
# MAGIC
# MAGIC ### Paso 1: Contenedor "modelo" - Carga en BISTGESP (Staging)
# MAGIC 1. **TRUNCATE** `modelo_equipamiento`
# MAGIC 2. **Data Flow "modelo siebel a modelo"**: Carga inicial desde SIEBEL
# MAGIC 3. **Data Flow "completar datos modelo siccod"**: UPDATE con datos SICCOD
# MAGIC    - Source: `at modelo stg` (SICCOD)
# MAGIC    - Lookup: `fabricante` (obtiene nombre fabricante)
# MAGIC    - UPDATE: `modelo_equipamiento SET id_fabricante, carga, porcentaje_reparto, fabricante WHERE id_modelo`
# MAGIC
# MAGIC ### Paso 2: Contenedor "bi a dm" - PromociÃ³n a BIDMESP (DataMart)
# MAGIC 1. **TRUNCATE** tablas dimensionales
# MAGIC 2. **Data Flow "BISTGESP a BIDMESP"**: 
# MAGIC    - Source: `modelo_equipamiento` con LEFT JOIN a `cdr_modelo` (BICESSATESP)
# MAGIC    - Filtro: `WHERE cdr_idsiccod <> 225`
# MAGIC    - Derived Column transformation
# MAGIC    - Destino: `dim_modelo_equipamiento`
# MAGIC
# MAGIC ## OrÃ­genes:
# MAGIC - **Base**: `ibm.modelo_siebel` (Staging - datos SIEBEL CRM)
# MAGIC - **Enriquecimiento**: `siccod.atmodelo` (Silver Layer - carga, porcentaje_reparto)
# MAGIC - **LOOKUP**: `ibm.fabricante` (Staging - nombre fabricante)
# MAGIC
# MAGIC ## Mapeo de campos atmodelo (UPDATE):
# MAGIC - `tmoid` â†’ `id_modelo` (clave de JOIN)
# MAGIC - `fypidfab` â†’ `id_fabricante`
# MAGIC - `tmocarini` â†’ `carga`
# MAGIC - `tmoporini` â†’ `porcentaje_reparto`
# MAGIC
# MAGIC ## Campos del modelo final:
# MAGIC - `modelo_id` (VARCHAR 15) - ID Siebel
# MAGIC - `id_modelo` / `id_modelo_siccod` (INT) - ID SICCOD
# MAGIC - `id_modelo_siebel` (VARCHAR 15)
# MAGIC - `modelo` (VARCHAR 100)
# MAGIC - `id_tipo_maquina` (INT)
# MAGIC - `tipo_maquina` (VARCHAR 35)
# MAGIC - `material_sap` (VARCHAR 30)
# MAGIC - `id_fabricante` (INT)
# MAGIC - `fabricante` (VARCHAR 35)
# MAGIC - `carga` (NUMERIC 12,2)
# MAGIC - `porcentaje_reparto` (NUMERIC 5,2)
# MAGIC - `tipo_modelo` (VARCHAR 30)
# MAGIC - `numero_puestos` (INT)
# MAGIC - `multipuesto` (INT)
# MAGIC - `linea_negocio` (VARCHAR 100)
# MAGIC - `till_slot` (VARCHAR 30)
# MAGIC - `jerarquia_productos_negocio` (VARCHAR 30)
# MAGIC - `jerarquia_productos_grupo` (VARCHAR 30)
# MAGIC - `jerarquia_productos_subgrupo` (VARCHAR 30)
# MAGIC - `fcreacion` (TIMESTAMP)
# MAGIC
# MAGIC **Destino:** `dv_silver_staging.ibm.modelo_equipamiento`

# COMMAND ----------

from pyspark.sql import functions as F
from datetime import datetime

from dbx_library.catalog import ensure_table, get_catalog_name
from dbx_library.utils import get_spark, get_dbutils
from dbx_library.readers import read_catalog
from dbx_library.writers import overwrite_table

# COMMAND ----------

spark = get_spark()
dbutils = get_dbutils(spark=spark)
from dbx_library.params import get_env
ENV = get_env()

SOURCE_CATALOG = get_catalog_name(base_catalog="silver_ibm", env=ENV)
TARGET_CATALOG = get_catalog_name(base_catalog="silver_staging", env=ENV)
SOURCE_SCHEMA_SICCOD = "siccod"
TARGET_SCHEMA = "ibm"

# Tablas origen
SOURCE_TABLE_SICCOD = "atmodelo"
SOURCE_TABLE_SIEBEL = "modelo_siebel"
SOURCE_TABLE_FABRICANTE = "fabricante"
TARGET_TABLE = "modelo_equipamiento"


source_table_siccod = f"{SOURCE_CATALOG}.{SOURCE_SCHEMA_SICCOD}.{SOURCE_TABLE_SICCOD}"
source_table_siebel = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{SOURCE_TABLE_SIEBEL}"
source_table_fabricante = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{SOURCE_TABLE_FABRICANTE}"
target_full = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}"
fecha_ejecucion = datetime.now()
print(f"ðŸ“… Fecha: {fecha_ejecucion} | Env: {ENV}")
print(f"ðŸ“‚ Origen SIEBEL (base): {source_table_siebel}")
print(f"ðŸ“‚ Origen SICCOD (enriquecimiento): {source_table_siccod}")
print(f"ðŸ” LOOKUP Fabricante: {source_table_fabricante}")
print(f"ðŸŽ¯ Destino: {target_full}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## DDL - Crear tabla si no existe

# COMMAND ----------

print(f"ðŸ”§ Verificando tabla {target_full}...")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {target_full} (
    -- Identificadores
    modelo_id STRING COMMENT 'ID del modelo en SIEBEL (integration_id)',
    id_modelo INT NOT NULL COMMENT 'ID del modelo SICCOD (tmoid / id_modelo_siccod)',
    id_modelo_siebel STRING COMMENT 'ID del modelo en SIEBEL (row_id)',
    
    -- DescripciÃ³n del modelo
    modelo STRING COMMENT 'Nombre del modelo',
    
    -- Tipo de mÃ¡quina
    id_tipo_maquina INT COMMENT 'ID tipo mÃ¡quina',
    tipo_maquina STRING COMMENT 'DescripciÃ³n tipo mÃ¡quina',
    
    -- Fabricante
    id_fabricante INT COMMENT 'ID fabricante (fypidfab)',
    fabricante STRING COMMENT 'Nombre del fabricante (LOOKUP desde fabricante)',
    id_fabricante_siebel STRING COMMENT 'ID fabricante en SIEBEL',
    
    -- Material SAP
    material_sap STRING COMMENT 'Material SAP',
    
    -- Campos UPDATE desde SICCOD (Data Flow "completar datos modelo siccod")
    carga DECIMAL(12,2) COMMENT 'Carga inicial (tmocarini)',
    porcentaje_reparto DECIMAL(5,2) COMMENT 'Porcentaje reparto inicial (tmoporini)',
    
    -- CaracterÃ­sticas del modelo
    tipo_modelo STRING COMMENT 'Tipo de modelo (x_tipo_modelo)',
    numero_puestos INT COMMENT 'NÃºmero de puestos',
    multipuesto INT COMMENT 'Es multipuesto: 1=SÃ­, 0=No',
    linea_negocio STRING COMMENT 'LÃ­nea de negocio',
    
    -- ClasificaciÃ³n de producto
    till_slot STRING COMMENT 'Till/Slot (x_modelo_till)',
    id_jerarquia_productos_negocio STRING COMMENT 'ID jerarquÃ­a productos negocio',
    id_jerarquia_productos_grupo STRING COMMENT 'ID jerarquÃ­a productos grupo',
    id_jerarquia_productos_subgrupo STRING COMMENT 'ID jerarquÃ­a productos subgrupo',
    jerarquia_productos_negocio STRING COMMENT 'DescripciÃ³n jerarquÃ­a productos negocio',
    jerarquia_productos_grupo STRING COMMENT 'DescripciÃ³n jerarquÃ­a productos grupo',
    jerarquia_productos_subgrupo STRING COMMENT 'DescripciÃ³n jerarquÃ­a productos subgrupo',
    
    -- AuditorÃ­a
    source_system STRING COMMENT 'Sistema origen',
    fcreacion TIMESTAMP DEFAULT current_timestamp() COMMENT 'Fecha de creaciÃ³n',
    fmodificacion TIMESTAMP COMMENT 'Fecha de modificaciÃ³n',
    
    CONSTRAINT PK_modelo_equipamiento PRIMARY KEY (id_modelo)
) USING DELTA
TBLPROPERTIES (
    'delta.feature.allowColumnDefaults' = 'supported',
    'delta.enableChangeDataFeed' = 'true'
)
""")

print("âœ… Tabla asegurada")

# COMMAND ----------

# MAGIC %md
# MAGIC ## ExtracciÃ³n y TransformaciÃ³n
# MAGIC
# MAGIC ### Flujo segÃºn DTSX:
# MAGIC 1. **Paso 1**: Carga base desde SIEBEL (`modelo siebel a modelo`)
# MAGIC 2. **Paso 2**: UPDATE con datos SICCOD (`completar datos modelo siccod`)
# MAGIC    - Lookup fabricante para obtener nombre
# MAGIC    - UPDATE SET id_fabricante, carga, porcentaje_reparto, fabricante WHERE id_modelo

# COMMAND ----------

print("=" * 70)
print("ðŸ”„ PASO 1: Carga base desde SIEBEL (modelo siebel a modelo)")
print("=" * 70)

try:
    # Leer tabla modelo_siebel (ya procesada en staging)
    df_modelo_siebel = spark.table(source_table_siebel)
    
    # Seleccionar campos base desde SIEBEL segÃºn DTSX
    df_modelo_base = df_modelo_siebel.select(
        F.col("modelo").alias("modelo_id"),                          # integration_id
        F.col("id_modelo").cast("int").alias("id_modelo"),              # ID SICCOD (attrib_07)
        F.col("id_modelo_siebel").alias("id_modelo_siebel"),            # row_id
        F.col("modelo").alias("modelo"),                                 # name
        F.col("id_fabricante_siebel").alias("id_fabricante_siebel"),    # vendr_ou_id
        F.col("material_sap").alias("material_sap"),                     # desde SIEBEL
        F.col("tipo_modelo").alias("tipo_modelo"),                       # x_tipo_modelo
        F.col("numero_puestos").cast("int").alias("numero_puestos"),
        F.col("multipuesto").cast("int").alias("multipuesto"),
        F.col("linea_negocio").alias("linea_negocio"),
        F.col("till_slot").alias("till_slot"),                           # x_modelo_till
        F.col("id_jerarquia_productos_negocio"),
        F.col("id_jerarquia_productos_grupo"),
        F.col("id_jerarquia_productos_subgrupo"),
        F.col("jerarquia_productos_negocio"),
        F.col("jerarquia_productos_grupo"),
        F.col("jerarquia_productos_subgrupo")
    )
    
    # Filtrar registros con id_modelo vÃ¡lido (necesario para JOIN con SICCOD)
    df_modelo_base = df_modelo_base.filter(F.col("id_modelo").isNotNull())
    
    count_siebel = df_modelo_base.count()
    print(f"âœ… Registros base SIEBEL: {count_siebel:,}")
    
except Exception as e:
    print(f"âŒ Error leyendo modelo_siebel: {e}")
    raise

# COMMAND ----------

print("=" * 70)
print("ðŸ”„ PASO 2: Enriquecimiento desde SICCOD (completar datos modelo siccod)")
print("=" * 70)

try:
    # Leer tabla atmodelo de SICCOD
    df_atmodelo = read_catalog(spark, SOURCE_CATALOG, SOURCE_SCHEMA_SICCOD, SOURCE_TABLE_SICCOD)
    
    # Seleccionar campos de UPDATE segÃºn DTSX
    # UPDATE modelo_equipamiento SET id_fabricante = ?, carga = ?, porcentaje_reparto = ?, fabricante = ? WHERE id_modelo = ?
    df_siccod_update = df_atmodelo.select(
        F.col("tmoid").cast("int").alias("id_modelo"),
        F.col("tmaid").cast("int").alias("id_tipo_maquina"),            # Tipo mÃ¡quina
        F.col("fypidfab").cast("int").alias("id_fabricante"),           # ID fabricante
        F.col("tmocarini").cast("decimal(12,2)").alias("carga"),        # Carga inicial
        F.col("tmoporini").cast("decimal(5,2)").alias("porcentaje_reparto")  # Porcentaje reparto
    )
    
    count_siccod = df_siccod_update.count()
    print(f"âœ… Registros SICCOD para UPDATE: {count_siccod:,}")
    
except Exception as e:
    print(f"âŒ Error leyendo atmodelo (SICCOD): {e}")
    raise

# COMMAND ----------

print("ðŸ”„ Aplicando LOOKUP fabricante...")

try:
    # LOOKUP fabricante - obtener nombre segÃºn DTSX
    df_fabricante = spark.table(source_table_fabricante).select(
        F.col("id_fabricante"),
        F.col("fabricante").alias("fabricante")
    )
    
    # Join para obtener nombre fabricante
    df_siccod_con_fabricante = df_siccod_update.join(
        df_fabricante,
        "id_fabricante",
        "left"
    )
    
    con_fabricante = df_siccod_con_fabricante.filter(F.col("fabricante").isNotNull()).count()
    print(f"âœ… LOOKUP fabricante aplicado: {con_fabricante:,} modelos con nombre fabricante")
    
except Exception as e:
    print(f"âš ï¸ No se pudo aplicar LOOKUP fabricante: {e}")
    print("   Continuando sin nombre fabricante...")
    df_siccod_con_fabricante = df_siccod_update.withColumn("fabricante", F.lit(None).cast("string"))

# COMMAND ----------

print("ðŸ”„ Simulando UPDATE (JOIN SIEBEL + SICCOD)...")

# En Spark, simulamos el UPDATE con un LEFT JOIN
# SIEBEL es la base, SICCOD aporta id_fabricante, carga, porcentaje_reparto, fabricante

df_modelo_final = df_modelo_base.alias("base").join(
    df_siccod_con_fabricante.alias("siccod"),
    F.col("base.id_modelo") == F.col("siccod.id_modelo"),
    "left"
).select(
    # Campos de SIEBEL (base)
    F.col("base.modelo_id"),
    F.col("base.id_modelo"),
    F.col("base.id_modelo_siebel"),
    F.col("base.modelo"),
    
    # Campos UPDATE desde SICCOD
    F.col("siccod.id_tipo_maquina"),
    F.col("siccod.id_fabricante"),
    F.col("siccod.fabricante").alias("fabricante"),
    F.col("base.id_fabricante_siebel"),
    F.col("base.material_sap"),
    F.col("siccod.carga"),
    F.col("siccod.porcentaje_reparto"),
    
    # Campos de SIEBEL (caracterÃ­sticas)
    F.col("base.tipo_modelo"),
    F.col("base.numero_puestos"),
    F.col("base.multipuesto"),
    F.col("base.linea_negocio"),
    F.col("base.till_slot"),
    
    # JerarquÃ­as de productos (SIEBEL)
    F.col("base.id_jerarquia_productos_negocio"),
    F.col("base.id_jerarquia_productos_grupo"),
    F.col("base.id_jerarquia_productos_subgrupo"),
    F.col("base.jerarquia_productos_negocio"),
    F.col("base.jerarquia_productos_grupo"),
    F.col("base.jerarquia_productos_subgrupo")
)

# Obtener tipo_maquina descripciÃ³n (si existe tabla disponible)
try:
    source_table_tipo_maquina = f"dv_silver_ibm.siccod.xttipomaquina"
    df_tipo_maquina = spark.table(source_table_tipo_maquina).select(
        F.col("tmaid").cast("int").alias("id_tipo_maquina"),
        F.col("tmadescri").alias("tipo_maquina")
    )
    
    df_modelo_final = df_modelo_final.join(
        df_tipo_maquina,
        "id_tipo_maquina",
        "left"
    )
    print("âœ… DescripciÃ³n tipo_maquina agregada")
except Exception as e:
    print(f"âš ï¸ No se pudo cargar tipo_maquina: {e}")
    df_modelo_final = df_modelo_final.withColumn("tipo_maquina", F.lit(None).cast("string"))

count_final = df_modelo_final.count()
print(f"âœ… Registros despuÃ©s de UPDATE simulado: {count_final:,}")

# COMMAND ----------

print("ðŸ”„ Agregando auditorÃ­a y valores por defecto...")

# Aplicar valores por defecto donde hay NULL
df_modelo_final = df_modelo_final.withColumn(
    "numero_puestos",
    F.coalesce(F.col("numero_puestos"), F.lit(1))
).withColumn(
    "multipuesto",
    F.coalesce(F.col("multipuesto"), F.lit(0))
).withColumn(
    "linea_negocio",
    F.coalesce(F.col("linea_negocio"), F.lit("DESCONOCIDO"))
)

# Agregar columnas de auditorÃ­a
df_modelo_final = df_modelo_final.withColumn("source_system", F.lit("SIEBEL+SICCOD")) \
                                 .withColumn("fcreacion", F.current_timestamp()) \
                                 .withColumn("fmodificacion", F.lit(None).cast("timestamp"))

# Reordenar columnas segÃºn DDL
df_modelo_final = df_modelo_final.select(
    "modelo_id",
    "id_modelo",
    "id_modelo_siebel",
    "modelo",
    "id_tipo_maquina",
    "tipo_maquina",
    "id_fabricante",
    "fabricante",
    "id_fabricante_siebel",
    "material_sap",
    "carga",
    "porcentaje_reparto",
    "tipo_modelo",
    "numero_puestos",
    "multipuesto",
    "linea_negocio",
    "till_slot",
    "id_jerarquia_productos_negocio",
    "id_jerarquia_productos_grupo",
    "id_jerarquia_productos_subgrupo",
    "jerarquia_productos_negocio",
    "jerarquia_productos_grupo",
    "jerarquia_productos_subgrupo",
    "source_system",
    "fcreacion",
    "fmodificacion"
)

count_final = df_modelo_final.count()
print(f"âœ… PreparaciÃ³n completada: {count_final:,} registros")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Carga (Overwrite)

# COMMAND ----------

print("ðŸ’¾ Escribiendo en tabla destino (OVERWRITE)...")

try:
    ensure_table(
        spark=spark,
        catalog_name=TARGET_CATALOG,
        schema_name=TARGET_SCHEMA,
        table_name=TARGET_TABLE,
        schema=df_modelo_final.schema
    )
    
    overwrite_table(
        df=df_modelo_final,
        catalog_name=TARGET_CATALOG,
        schema_name=TARGET_SCHEMA,
        table_name=TARGET_TABLE
    )
    
    count_cargado = spark.table(target_full).count()
    print(f"âœ… Carga completada: {count_cargado:,} registros")
    
except Exception as e:
    print(f"âŒ Error en la carga: {e}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validaciones

# COMMAND ----------

print("\nðŸ” Validaciones de calidad:")

df_final = spark.table(target_full)

# 1. Verificar PKs nulos
null_pks = df_final.filter(F.col("id_modelo").isNull()).count()
print(f"{'âœ…' if null_pks == 0 else 'âŒ'} PKs nulos: {null_pks}")

# 2. Verificar nombres vacÃ­os
vacios = df_final.filter(
    F.col("modelo").isNull() | 
    (F.trim(F.col("modelo")) == "")
).count()
print(f"{'âœ…' if vacios == 0 else 'âš ï¸'} Nombres vacÃ­os/null: {vacios}")

# 3. Verificar duplicados
duplicados = df_final.groupBy("id_modelo").count().filter(F.col("count") > 1).count()
print(f"{'âœ…' if duplicados == 0 else 'âŒ'} Duplicados en id_modelo: {duplicados}")

# 4. DistribuciÃ³n por lÃ­nea de negocio
print("\nðŸ“Š DistribuciÃ³n por lÃ­nea de negocio:")
df_final.groupBy("linea_negocio") \
        .count() \
        .orderBy(F.col("count").desc()) \
        .show(20, truncate=False)

# 5. DistribuciÃ³n por tipo_modelo
print("\nðŸ“Š DistribuciÃ³n por tipo_modelo:")
df_final.groupBy("tipo_modelo") \
        .count() \
        .orderBy(F.col("count").desc()) \
        .show(20, truncate=False)

# 6. DistribuciÃ³n por multipuesto
print("\nðŸ“Š DistribuciÃ³n por multipuesto:")
df_final.groupBy("multipuesto") \
        .count() \
        .show(truncate=False)

# 7. DistribuciÃ³n por nÃºmero de puestos
print("\nðŸ“Š DistribuciÃ³n por nÃºmero de puestos:")
df_final.groupBy("numero_puestos") \
        .count() \
        .orderBy("numero_puestos") \
        .show(20, truncate=False)

# 8. Modelos sin enriquecimiento SIEBEL
sin_enriquecer = df_final.filter(F.col("linea_negocio") == "DESCONOCIDO").count()
total = df_final.count()
pct_sin_enriquecer = (sin_enriquecer / total * 100) if total > 0 else 0
print(f"\nðŸ“Š Modelos sin lÃ­nea de negocio: {sin_enriquecer:,} ({pct_sin_enriquecer:.1f}%)")

# 9. Top 10 fabricantes (ahora con nombre)
print("\nðŸ“Š Top 10 fabricantes por nÃºmero de modelos:")
df_final.groupBy("id_fabricante", "fabricante") \
        .count() \
        .orderBy(F.col("count").desc()) \
        .show(10, truncate=False)

# 10. Validar campos UPDATE desde SICCOD (carga y porcentaje_reparto)
print("\nðŸ“Š Campos UPDATE desde SICCOD (carga y porcentaje_reparto):")
campos_dtsx = df_final.agg(
    F.count("*").alias("total"),
    F.sum(F.when(F.col("carga").isNotNull(), 1).otherwise(0)).alias("con_carga"),
    F.sum(F.when(F.col("porcentaje_reparto").isNotNull(), 1).otherwise(0)).alias("con_porcentaje"),
    F.sum(F.when(F.col("fabricante").isNotNull(), 1).otherwise(0)).alias("con_fabricante"),
    F.sum(F.when(F.col("id_tipo_maquina").isNotNull(), 1).otherwise(0)).alias("con_tipo_maquina"),
    F.sum(F.when(F.col("tipo_maquina").isNotNull(), 1).otherwise(0)).alias("con_tipo_maquina_desc"),
    F.sum(F.when(F.col("till_slot").isNotNull(), 1).otherwise(0)).alias("con_till_slot")
).first()
print(f"   - Modelos con carga: {campos_dtsx['con_carga']:,} / {campos_dtsx['total']:,}")
print(f"   - Modelos con porcentaje_reparto: {campos_dtsx['con_porcentaje']:,} / {campos_dtsx['total']:,}")
print(f"   - Modelos con nombre fabricante: {campos_dtsx['con_fabricante']:,} / {campos_dtsx['total']:,}")
print(f"   - Modelos con id_tipo_maquina: {campos_dtsx['con_tipo_maquina']:,} / {campos_dtsx['total']:,}")
print(f"   - Modelos con desc tipo_maquina: {campos_dtsx['con_tipo_maquina_desc']:,} / {campos_dtsx['total']:,}")
print(f"   - Modelos con till_slot: {campos_dtsx['con_till_slot']:,} / {campos_dtsx['total']:,}")

# 11. Verificar jerarquÃ­as de productos
print("\nðŸ“Š JerarquÃ­as de productos:")
jerarquias = df_final.agg(
    F.sum(F.when(F.col("jerarquia_productos_negocio").isNotNull(), 1).otherwise(0)).alias("con_negocio"),
    F.sum(F.when(F.col("jerarquia_productos_grupo").isNotNull(), 1).otherwise(0)).alias("con_grupo"),
    F.sum(F.when(F.col("jerarquia_productos_subgrupo").isNotNull(), 1).otherwise(0)).alias("con_subgrupo")
).first()
print(f"   - Con jerarquÃ­a negocio: {jerarquias['con_negocio']:,}")
print(f"   - Con jerarquÃ­a grupo: {jerarquias['con_grupo']:,}")
print(f"   - Con jerarquÃ­a subgrupo: {jerarquias['con_subgrupo']:,}")

# 12. Muestra de datos completos
print("\nðŸ“Š Muestra de modelos (campos principales):")
df_final.select(
    "id_modelo", "modelo_id", "modelo", "tipo_modelo", 
    "fabricante", "carga", "porcentaje_reparto", "till_slot"
).orderBy("id_modelo").show(10, truncate=False)

# COMMAND ----------

print("=" * 70)
print("âœ… MODELO_EQUIPAMIENTO - CARGA COMPLETADA")
print("=" * 70)
print(f"Total de registros: {count_cargado:,}")
print(f"Tabla: {target_full}")
print("=" * 70)
print("""
ðŸ“‹ RESUMEN DEL FLUJO DTSX IMPLEMENTADO:

1. PASO 1 (modelo siebel a modelo):
   - Base cargada desde modelo_siebel (SIEBEL CRM)
   - Campos: modelo_id, id_modelo_siebel, modelo, tipo_modelo,
             numero_puestos, multipuesto, linea_negocio, till_slot,
             jerarquÃ­as de productos

2. PASO 2 (completar datos modelo siccod):
   - UPDATE simulado con JOIN a atmodelo (SICCOD)
   - Campos actualizados: id_fabricante, carga, porcentaje_reparto
   - LOOKUP fabricante aplicado para obtener nombre

3. Campos adicionales:
   - tipo_maquina (descripciÃ³n) desde attipomaquina
   - Valores por defecto aplicados donde hay NULL
""")

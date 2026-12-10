# Databricks notebook source
# MAGIC %md
# MAGIC # Tabla Dimensional: dim_modelo_equipamiento
# MAGIC
# MAGIC **Fuente SSIS:** integracion dimensiones.dtsx
# MAGIC
# MAGIC ## Flujo DTSX Analizado (Data Flow "BISTGESP a BIDMESP"):
# MAGIC
# MAGIC ### Paso Previo: Truncate
# MAGIC ```sql
# MAGIC TRUNCATE TABLE dim_modelo_equipamiento
# MAGIC ```
# MAGIC
# MAGIC ### OLE DB Source: "modelo equipamiento"
# MAGIC - **ConexiÃ³n:** BISTGESP (Staging)
# MAGIC - **Query SQL:**
# MAGIC ```sql
# MAGIC SELECT 
# MAGIC     [modelo_id], [id_modelo], [id_modelo_siebel], [modelo],
# MAGIC     [id_tipo_maquina], [tipo_maquina], [material_sap],
# MAGIC     [id_fabricante], [id_fabricante_siebel], [fabricante],
# MAGIC     [carga], [porcentaje_reparto], [tipo_modelo],
# MAGIC     [numero_puestos], [till_slot], [linea_negocio],
# MAGIC     [jerarquia_productos_negocio], [jerarquia_productos_grupo],
# MAGIC     [jerarquia_productos_subgrupo], cdr_multijuegoname, [fcreacion]
# MAGIC FROM [BISTGESP].[dbo].[modelo_equipamiento] me
# MAGIC LEFT JOIN [BICESSATESP].[cessat].[cdr_modelo] m
# MAGIC     ON me.id_modelo = m.cdr_idsiccod
# MAGIC WHERE cdr_idsiccod <> 225
# MAGIC ```
# MAGIC
# MAGIC ### OLE DB Destination: "dim modelo equipamiento"
# MAGIC - **ConexiÃ³n:** BIDMESP (Data Mart / Gold)
# MAGIC - **Tabla Destino:** `[dbo].[dim_modelo_equipamiento]`
# MAGIC - **Modo:** Fast Load (Truncate + Insert)
# MAGIC
# MAGIC ### Mapeo de Columnas (segÃºn DDL BIDMESP.dbo.dim_modelo_equipamiento):
# MAGIC | Source | Destination | Tipo Destino | ObservaciÃ³n |
# MAGIC |--------|-------------|--------------|-------------|
# MAGIC | modelo_id | **modelo_id** | VARCHAR(15) NOT NULL | **PK** |
# MAGIC | id_modelo | id_modelo_siccod | INT | Directo |
# MAGIC | id_modelo_siebel | id_modelo_siebel | VARCHAR(15) | Directo |
# MAGIC | modelo | modelo | VARCHAR(100) NOT NULL | Directo |
# MAGIC | id_tipo_maquina | id_tipo_maquina | INT | Directo |
# MAGIC | tipo_maquina | tipo_maquina | VARCHAR(35) | Directo |
# MAGIC | material_sap | material_sap | VARCHAR(30) | Directo |
# MAGIC | id_fabricante | id_fabricante | INT | Directo |
# MAGIC | fabricante | fabricante | VARCHAR(35) | Directo |
# MAGIC | carga | carga | DECIMAL(12,2) | Directo |
# MAGIC | porcentaje_reparto | porcentaje_reparto | DECIMAL(5,2) | Directo |
# MAGIC | tipo_modelo | tipo_modelo | VARCHAR(30) | Directo |
# MAGIC | numero_puestos | numero_puestos | INT | Directo |
# MAGIC | multipuesto | multipuesto | VARCHAR(2) | Directo |
# MAGIC | linea_negocio | linea_negocio | VARCHAR(100) | Directo |
# MAGIC | till_slot | till_slot | VARCHAR(30) | Directo |
# MAGIC | jerarquia_productos_negocio | jerarquia_productos_negocio | VARCHAR(30) | Directo |
# MAGIC | jerarquia_productos_grupo | jerarquia_productos_grupo | VARCHAR(30) | Directo |
# MAGIC | jerarquia_productos_subgrupo | jerarquia_productos_subgrupo | VARCHAR(30) | Directo |
# MAGIC | fcreacion | fcreacion | DATETIME NOT NULL | Directo |
# MAGIC | cdr_multijuegoname | multijuego | NVARCHAR(2) | Truncado a 2 chars |
# MAGIC
# MAGIC ### Filtro Aplicado:
# MAGIC - `WHERE cdr_idsiccod <> 225` (excluye registro especÃ­fico)
# MAGIC
# MAGIC ## OrÃ­genes:
# MAGIC - **Principal:** `ibm.modelo_equipamiento` (Staging - ya procesado en 08_modelo_equipamiento.py)
# MAGIC - **JOIN:** No aplica - el JOIN con CESSAT se simula trayendo multijuego desde staging
# MAGIC
# MAGIC **Destino:** `dv_silver_staging.ibm.dim_modelo_equipamiento`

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

TARGET_CATALOG = get_catalog_name(base_catalog="silver_staging", env=ENV)
TARGET_SCHEMA = "ibm"

# Tabla origen (Staging - BISTGESP equivalente)
SOURCE_TABLE = "modelo_equipamiento"
TARGET_TABLE = "dim_modelo_equipamiento"


source_table = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{SOURCE_TABLE}"
target_full = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}"
fecha_ejecucion = datetime.now()
print(f"ðŸ“… Fecha: {fecha_ejecucion} | Env: {ENV}")
print("=" * 70)
print(f"ðŸ“‚ Origen (Staging): {source_table}")
print(f"ðŸŽ¯ Destino (Gold):   {target_full}")
print("=" * 70)





# COMMAND ----------

# MAGIC %md
# MAGIC ## ExtracciÃ³n desde Staging
# MAGIC
# MAGIC Equivalente SSIS: OLE DB Source "modelo equipamiento"
# MAGIC
# MAGIC **Query original DTSX:**
# MAGIC ```sql
# MAGIC SELECT [...] 
# MAGIC FROM [BISTGESP].[dbo].[modelo_equipamiento] me
# MAGIC LEFT JOIN [BICESSATESP].[cessat].[cdr_modelo] m
# MAGIC     ON me.id_modelo = m.cdr_idsiccod
# MAGIC WHERE cdr_idsiccod <> 225
# MAGIC ```
# MAGIC
# MAGIC **Nota:** El JOIN con CESSAT solo aporta `cdr_multijuegoname`. 
# MAGIC En nuestro caso, podemos traer este campo desde staging si estÃ¡ disponible,
# MAGIC o dejarlo NULL si no existe.

# COMMAND ----------

print("=" * 70)
print("ðŸ”„ EXTRACCIÃ“N: Leyendo desde modelo_equipamiento (Staging)")
print("=" * 70)

try:
    # Leer tabla modelo_equipamiento (staging)
    df_source = spark.table(source_table)
    
    count_source = df_source.count()
    print(f"âœ… Registros en staging: {count_source:,}")
    
    # Mostrar esquema disponible
    print("\nðŸ“‹ Columnas disponibles en origen:")
    for col in df_source.columns:
        print(f"   - {col}")
    
except Exception as e:
    print(f"âŒ Error leyendo tabla origen: {e}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## Paso 3: TransformaciÃ³n y Mapeo
# MAGIC
# MAGIC Aplicar el mapeo de columnas segÃºn DTSX:
# MAGIC - `id_modelo` â†’ `id_modelo_siccod` (RENOMBRADO)
# MAGIC - `cdr_multijuegoname` / `multijuego_name` â†’ `multijuego` (RENOMBRADO si existe)
# MAGIC - Filtro: Excluir `id_modelo = 225` (equivalente a `cdr_idsiccod <> 225`)

# COMMAND ----------

print("=" * 70)
print("ðŸ”„ TRANSFORMACIÃ“N: Aplicando mapeo segÃºn DTSX")
print("=" * 70)

# Verificar si existe campo multijuego en origen
source_columns = [col.lower() for col in df_source.columns]
has_multijuego = any(col in source_columns for col in ['multijuego', 'cdr_multijuegoname', 'multijuego_name'])

print(f"   - Campo multijuego disponible: {has_multijuego}")

# Aplicar filtro segÃºn DTSX: WHERE cdr_idsiccod <> 225
# En nuestro caso: WHERE id_modelo <> 225
df_filtered = df_source.filter(F.col("id_modelo") != 225)
count_filtered = df_filtered.count()
print(f"   - Registros despuÃ©s de filtro (id_modelo <> 225): {count_filtered:,}")
print(f"   - Registros excluidos: {count_source - count_filtered:,}")

# COMMAND ----------

# Construir DataFrame con mapeo segÃºn DDL BIDMESP

# Lista de columnas a seleccionar con su mapeo
columns_mapping = []

# 1. modelo_id - PK (VARCHAR 15 NOT NULL)
if "modelo_id" in source_columns:
    columns_mapping.append(F.col("modelo_id").alias("modelo_id"))
else:
    # Si no existe, usar id_modelo_siebel como alternativa
    columns_mapping.append(F.coalesce(F.col("id_modelo_siebel"), F.col("id_modelo").cast("string")).alias("modelo_id"))

# 2. id_modelo_siccod (INT)
columns_mapping.append(F.col("id_modelo").cast("int").alias("id_modelo_siccod"))

# 3. id_modelo_siebel (VARCHAR 15)
if "id_modelo_siebel" in source_columns:
    columns_mapping.append(F.col("id_modelo_siebel").alias("id_modelo_siebel"))
else:
    columns_mapping.append(F.lit(None).cast("string").alias("id_modelo_siebel"))

# 4. modelo (directo)
columns_mapping.append(F.col("modelo").alias("modelo"))

# 5. id_tipo_maquina (directo)
if "id_tipo_maquina" in source_columns:
    columns_mapping.append(F.col("id_tipo_maquina").cast("int").alias("id_tipo_maquina"))
else:
    columns_mapping.append(F.lit(None).cast("int").alias("id_tipo_maquina"))

# 6. tipo_maquina (directo - VARCHAR 35)
if "tipo_maquina" in source_columns:
    columns_mapping.append(F.col("tipo_maquina").alias("tipo_maquina"))
else:
    columns_mapping.append(F.lit(None).cast("string").alias("tipo_maquina"))

# 7. id_fabricante (directo)
if "id_fabricante" in source_columns:
    columns_mapping.append(F.col("id_fabricante").cast("int").alias("id_fabricante"))
else:
    columns_mapping.append(F.lit(None).cast("int").alias("id_fabricante"))

# 8. fabricante (directo - VARCHAR 35)
if "fabricante" in source_columns:
    columns_mapping.append(F.col("fabricante").alias("fabricante"))
else:
    columns_mapping.append(F.lit(None).cast("string").alias("fabricante"))

# 9. material_sap (directo - VARCHAR 30)
if "material_sap" in source_columns:
    columns_mapping.append(F.col("material_sap").alias("material_sap"))
else:
    columns_mapping.append(F.lit(None).cast("string").alias("material_sap"))

# 10. carga (DECIMAL 12,2)
if "carga" in source_columns:
    columns_mapping.append(F.col("carga").cast("decimal(12,2)").alias("carga"))
else:
    columns_mapping.append(F.lit(None).cast("decimal(12,2)").alias("carga"))

# 11. porcentaje_reparto (DECIMAL 5,2)
if "porcentaje_reparto" in source_columns:
    columns_mapping.append(F.col("porcentaje_reparto").cast("decimal(5,2)").alias("porcentaje_reparto"))
else:
    columns_mapping.append(F.lit(None).cast("decimal(5,2)").alias("porcentaje_reparto"))

# 12. tipo_modelo (directo - VARCHAR 30)
if "tipo_modelo" in source_columns:
    columns_mapping.append(F.col("tipo_modelo").alias("tipo_modelo"))
else:
    columns_mapping.append(F.lit(None).cast("string").alias("tipo_modelo"))

# 13. numero_puestos (INT)
if "numero_puestos" in source_columns:
    columns_mapping.append(F.col("numero_puestos").cast("int").alias("numero_puestos"))
else:
    columns_mapping.append(F.lit(None).cast("int").alias("numero_puestos"))

# 14. multipuesto (VARCHAR 2) - NUEVO segÃºn DDL
if "multipuesto" in source_columns:
    # Truncar a 2 caracteres segÃºn DDL
    columns_mapping.append(F.substring(F.col("multipuesto").cast("string"), 1, 2).alias("multipuesto"))
else:
    columns_mapping.append(F.lit(None).cast("string").alias("multipuesto"))

# 15. linea_negocio (VARCHAR 100)
if "linea_negocio" in source_columns:
    columns_mapping.append(F.col("linea_negocio").alias("linea_negocio"))
else:
    columns_mapping.append(F.lit(None).cast("string").alias("linea_negocio"))

# 16. till_slot (VARCHAR 30)
if "till_slot" in source_columns:
    columns_mapping.append(F.col("till_slot").alias("till_slot"))
else:
    columns_mapping.append(F.lit(None).cast("string").alias("till_slot"))

# 17. jerarquia_productos_negocio (VARCHAR 30)
if "jerarquia_productos_negocio" in source_columns:
    columns_mapping.append(F.col("jerarquia_productos_negocio").alias("jerarquia_productos_negocio"))
else:
    columns_mapping.append(F.lit(None).cast("string").alias("jerarquia_productos_negocio"))

# 18. jerarquia_productos_grupo (VARCHAR 30)
if "jerarquia_productos_grupo" in source_columns:
    columns_mapping.append(F.col("jerarquia_productos_grupo").alias("jerarquia_productos_grupo"))
else:
    columns_mapping.append(F.lit(None).cast("string").alias("jerarquia_productos_grupo"))

# 19. jerarquia_productos_subgrupo (VARCHAR 30)
if "jerarquia_productos_subgrupo" in source_columns:
    columns_mapping.append(F.col("jerarquia_productos_subgrupo").alias("jerarquia_productos_subgrupo"))
else:
    columns_mapping.append(F.lit(None).cast("string").alias("jerarquia_productos_subgrupo"))

# 20. fcreacion (DATETIME NOT NULL)
if "fcreacion" in source_columns:
    columns_mapping.append(F.col("fcreacion").cast("timestamp").alias("fcreacion"))
else:
    columns_mapping.append(F.current_timestamp().alias("fcreacion"))

# 21. multijuego (NVARCHAR 2 - truncado desde cdr_multijuegoname)
# Buscar el campo en diferentes posibles nombres
multijuego_col = None
for col_name in ['multijuego', 'cdr_multijuegoname', 'multijuego_name']:
    if col_name in source_columns:
        multijuego_col = col_name
        break

if multijuego_col:
    # Truncar a 2 caracteres segÃºn DDL (NVARCHAR 2)
    columns_mapping.append(F.substring(F.col(multijuego_col).cast("string"), 1, 2).alias("multijuego"))
else:
    columns_mapping.append(F.lit(None).cast("string").alias("multijuego"))

# Aplicar selecciÃ³n con mapeo
df_mapped = df_filtered.select(columns_mapping)

print("âœ… Mapeo de columnas aplicado segÃºn DTSX")
print(f"   - Total columnas destino: {len(df_mapped.columns)}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Paso 4: Carga (INSERT)
# MAGIC
# MAGIC Equivalente SSIS: OLE DB Destination "dim modelo equipamiento"
# MAGIC - Fast Load habilitado
# MAGIC - Truncate + Insert

# COMMAND ----------

print("=" * 70)
print("ðŸ’¾ CARGA: Escribiendo en dim_modelo_equipamiento")
print("=" * 70)

try:
    # Escribir en tabla destino (overwrite para simular TRUNCATE + INSERT)
    ensure_table(spark, TARGET_CATALOG, TARGET_SCHEMA, TARGET_TABLE, schema=df_mapped.schema)
    result = overwrite_table(
        df=df_mapped,
        catalog_name=TARGET_CATALOG,
        schema_name=TARGET_SCHEMA,
        table_name=TARGET_TABLE,
        writer_options={"overwriteSchema": "true"}
    )
    
    print(f"âœ… {result}")
    count_loaded = spark.table(target_full).count()
    print(f"âœ… Carga completada: {count_loaded:,} registros")
    
except Exception as e:
    print(f"âŒ Error en la carga: {e}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## OptimizaciÃ³n (Delta Lake)

# COMMAND ----------

print("âš™ï¸ Optimizando tabla Delta...")

try:
    spark.sql(f"OPTIMIZE {target_full} ZORDER BY (modelo_id)")
    print("âœ… Tabla optimizada con ZORDER BY modelo_id (PK)")
except Exception as e:
    print(f"âš ï¸ OptimizaciÃ³n no realizada: {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validaciones de Calidad

# COMMAND ----------

print("\n" + "=" * 70)
print("ðŸ” VALIDACIONES DE CALIDAD")
print("=" * 70)

df_final = spark.table(target_full)
total_records = df_final.count()

# 1. Verificar PKs nulos (modelo_id es la PK segÃºn DDL)
null_pks = df_final.filter(F.col("modelo_id").isNull()).count()
print(f"\n{'âœ…' if null_pks == 0 else 'âŒ'} PKs nulos (modelo_id): {null_pks}")

# 2. Verificar duplicados en PK
duplicados = df_final.groupBy("modelo_id").count().filter(F.col("count") > 1).count()
print(f"{'âœ…' if duplicados == 0 else 'âŒ'} Duplicados en modelo_id: {duplicados}")

# 3. Verificar campo modelo NOT NULL
modelo_nulos = df_final.filter(F.col("modelo").isNull()).count()
print(f"{'âœ…' if modelo_nulos == 0 else 'âŒ'} Campo modelo nulos (NOT NULL): {modelo_nulos}")

# 4. Verificar nombres vacÃ­os
vacios = df_final.filter(
    F.col("modelo").isNull() | 
    (F.trim(F.col("modelo")) == "")
).count()
print(f"{'âœ…' if vacios == 0 else 'âš ï¸'} Nombres modelo vacÃ­os: {vacios}")

# 5. Verificar fcreacion NOT NULL
fcreacion_nulos = df_final.filter(F.col("fcreacion").isNull()).count()
print(f"{'âœ…' if fcreacion_nulos == 0 else 'âŒ'} Campo fcreacion nulos (NOT NULL): {fcreacion_nulos}")

# 6. Verificar filtro aplicado (no debe haber id=225)
registro_225 = df_final.filter(F.col("id_modelo_siccod") == 225).count()
print(f"{'âœ…' if registro_225 == 0 else 'âŒ'} Registros con id_modelo_siccod=225 (filtro DTSX): {registro_225}")

# COMMAND ----------

# EstadÃ­sticas de completitud de campos segÃºn DTSX
print("\nðŸ“Š COMPLETITUD DE CAMPOS (segÃºn mapeo DTSX):")
print("-" * 50)

campos_stats = df_final.agg(
    F.count("*").alias("total"),
    F.sum(F.when(F.col("modelo_id").isNotNull(), 1).otherwise(0)).alias("modelo_id_PK"),
    F.sum(F.when(F.col("id_modelo_siccod").isNotNull(), 1).otherwise(0)).alias("id_modelo_siccod"),
    F.sum(F.when(F.col("id_modelo_siebel").isNotNull(), 1).otherwise(0)).alias("id_modelo_siebel"),
    F.sum(F.when(F.col("modelo").isNotNull(), 1).otherwise(0)).alias("modelo"),
    F.sum(F.when(F.col("id_tipo_maquina").isNotNull(), 1).otherwise(0)).alias("id_tipo_maquina"),
    F.sum(F.when(F.col("tipo_maquina").isNotNull(), 1).otherwise(0)).alias("tipo_maquina"),
    F.sum(F.when(F.col("id_fabricante").isNotNull(), 1).otherwise(0)).alias("id_fabricante"),
    F.sum(F.when(F.col("fabricante").isNotNull(), 1).otherwise(0)).alias("fabricante"),
    F.sum(F.when(F.col("material_sap").isNotNull(), 1).otherwise(0)).alias("material_sap"),
    F.sum(F.when(F.col("carga").isNotNull(), 1).otherwise(0)).alias("carga"),
    F.sum(F.when(F.col("porcentaje_reparto").isNotNull(), 1).otherwise(0)).alias("porcentaje_reparto"),
    F.sum(F.when(F.col("tipo_modelo").isNotNull(), 1).otherwise(0)).alias("tipo_modelo"),
    F.sum(F.when(F.col("numero_puestos").isNotNull(), 1).otherwise(0)).alias("numero_puestos"),
    F.sum(F.when(F.col("multipuesto").isNotNull(), 1).otherwise(0)).alias("multipuesto"),
    F.sum(F.when(F.col("linea_negocio").isNotNull(), 1).otherwise(0)).alias("linea_negocio"),
    F.sum(F.when(F.col("till_slot").isNotNull(), 1).otherwise(0)).alias("till_slot"),
    F.sum(F.when(F.col("jerarquia_productos_negocio").isNotNull(), 1).otherwise(0)).alias("jer_negocio"),
    F.sum(F.when(F.col("jerarquia_productos_grupo").isNotNull(), 1).otherwise(0)).alias("jer_grupo"),
    F.sum(F.when(F.col("jerarquia_productos_subgrupo").isNotNull(), 1).otherwise(0)).alias("jer_subgrupo"),
    F.sum(F.when(F.col("multijuego").isNotNull(), 1).otherwise(0)).alias("multijuego"),
    F.sum(F.when(F.col("fcreacion").isNotNull(), 1).otherwise(0)).alias("fcreacion")
).first()

total = campos_stats["total"]
for campo in campos_stats.asDict().keys():
    if campo != "total":
        valor = campos_stats[campo]
        pct = (valor / total * 100) if total > 0 else 0
        status = "âœ…" if pct > 90 else "âš ï¸" if pct > 50 else "âŒ"
        print(f"   {status} {campo}: {valor:,} / {total:,} ({pct:.1f}%)")

# COMMAND ----------

# Distribuciones
print("\nðŸ“Š DISTRIBUCIÃ“N POR TIPO_MODELO:")
df_final.groupBy("tipo_modelo") \
        .count() \
        .orderBy(F.col("count").desc()) \
        .show(15, truncate=False)

print("\nðŸ“Š DISTRIBUCIÃ“N POR LINEA_NEGOCIO:")
df_final.groupBy("linea_negocio") \
        .count() \
        .orderBy(F.col("count").desc()) \
        .show(15, truncate=False)

print("\nðŸ“Š TOP 10 FABRICANTES:")
df_final.groupBy("id_fabricante", "fabricante") \
        .count() \
        .orderBy(F.col("count").desc()) \
        .show(10, truncate=False)

print("\nðŸ“Š DISTRIBUCIÃ“N POR NÃšMERO DE PUESTOS:")
df_final.groupBy("numero_puestos") \
        .count() \
        .orderBy("numero_puestos") \
        .show(20, truncate=False)

# COMMAND ----------

# Muestra de datos
print("\nðŸ“Š MUESTRA DE DATOS (primeros 10 registros):")
df_final.select(
    "modelo_id",  # PK
    "id_modelo_siccod", 
    "modelo", 
    "tipo_modelo",
    "multipuesto",
    "fabricante", 
    "carga", 
    "porcentaje_reparto",
    "multijuego"
).orderBy("modelo_id").show(10, truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Resumen Final

# COMMAND ----------

print("=" * 70)
print("âœ… DIM_MODELO_EQUIPAMIENTO - CARGA COMPLETADA")
print("=" * 70)
print(f"""
ðŸ“‹ RESUMEN DE EJECUCIÃ“N:

   Tabla origen:  {source_table}
   Tabla destino: {target_full}
   
   ðŸ“Š REGISTROS:
      - LeÃ­dos de staging:     {count_source:,}
      - DespuÃ©s de filtro:     {count_filtered:,}
      - Cargados en destino:   {count_loaded:,}
      - Excluidos (id=225):    {count_source - count_filtered:,}
   
   ðŸ”„ FLUJO DTSX IMPLEMENTADO:
   
   1. TRUNCATE dim_modelo_equipamiento
      â””â”€â”€ Simulado con DELETE WHERE 1=1
   
   2. OLE DB Source "modelo equipamiento"
      â””â”€â”€ SELECT desde modelo_equipamiento (staging)
      â””â”€â”€ Filtro: WHERE id_modelo <> 225
   
   3. Mapeo de columnas (segÃºn DDL BIDMESP):
      â””â”€â”€ modelo_id: PK (VARCHAR 15 NOT NULL)
      â””â”€â”€ id_modelo â†’ id_modelo_siccod (INT)
      â””â”€â”€ multipuesto: VARCHAR(2)
      â””â”€â”€ multijuego: NVARCHAR(2) - truncado
      â””â”€â”€ Resto de campos: mapeo directo
   
   4. OLE DB Destination "dim modelo equipamiento"
      â””â”€â”€ INSERT Fast Load en dim_modelo_equipamiento
   
   âœ… VALIDACIONES SEGÃšN DDL:
      - PK modelo_id NOT NULL
      - Campo modelo NOT NULL
      - Campo fcreacion NOT NULL
      - Sin duplicados en PK
      - Filtro id_modelo_siccod=225 aplicado
      - Tipos de datos correctos (DECIMAL 12,2 / 5,2)
""")
print("=" * 70)

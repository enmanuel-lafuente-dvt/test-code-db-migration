# Databricks notebook source
# MAGIC %md
# MAGIC # Carga: Modelo_Siebel (Staging)
# MAGIC
# MAGIC Este notebook replica la lógica de carga de la tabla `modelo_siebel` desde el paquete SSIS **Siebel.dtsx**.
# MAGIC
# MAGIC **Fuente:** `s_prod_int` + `s_prod_int_x` + `s_lst_of_val` (SIEBEL CRM - Silver Layer)
# MAGIC
# MAGIC **Lógica:**
# MAGIC - Lee productos (modelos) desde SIEBEL CRM
# MAGIC - Enriquece con listas de valores (jerarquías de productos)
# MAGIC - Lookup contra `tipo_maquina_mapeo` para obtener tipomaquina y linea_negocio
# MAGIC - Calcula multipuesto según número de puestos
# MAGIC - Genera material_sap desde `divn_cd`
# MAGIC
# MAGIC **Destino:** `bistgesp_staging.ibm.modelo_siebel`
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Flujo SSIS Original (Siebel.dtsx - "Cargar modelos siebel")
# MAGIC
# MAGIC ```
# MAGIC â”Œâ”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”
# MAGIC â”‚  STG S_PROD_INT (OLE DB Source)                                             â”‚
# MAGIC â”‚  - s_prod_int_stg + s_prod_int_x_stg                                        â”‚
# MAGIC â”‚  - Campos: id_modelo_siebel, modelo, tipo_modelo, till_slot,                â”‚
# MAGIC â”‚            jerarquias, numero_puestos, etc.                                 â”‚
# MAGIC â””â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”¬â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”˜
# MAGIC                                â”‚
# MAGIC                                â–¼
# MAGIC â”Œâ”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”
# MAGIC â”‚  LOOKUP "id tipo maquina mapeo"                                             â”‚
# MAGIC â”‚  - Tabla: BIMTO.tipo_maquina_mapeo                                          â”‚
# MAGIC â”‚  - Clave: jerarquia_productos_grupo = tipomaquina_siebel                    â”‚
# MAGIC â”‚  - Devuelve: id_tipomaquina_lk, tipomaquina_lk, linea_negocio_lk            â”‚
# MAGIC â””â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”¬â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”˜
# MAGIC                                â”‚
# MAGIC                                â–¼
# MAGIC â”Œâ”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”
# MAGIC â”‚  DERIVED COLUMN                                                             â”‚
# MAGIC â”‚  - numero_puestos_new = ISNULL(numero_puestos) ? 1 : numero_puestos         â”‚
# MAGIC â”‚  - id_tipomaquina = ISNULL(id_tipomaquina_lk) ? 0 : id_tipomaquina_lk       â”‚
# MAGIC â”‚  - tipomaquina = ISNULL(tipomaquina_lk) ? "" : tipomaquina_lk               â”‚
# MAGIC â”‚  - linea_negocio_new = ISNULL(linea_negocio_lk) ? "AVI" : linea_negocio_lk  â”‚
# MAGIC â””â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”¬â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”˜
# MAGIC                                â”‚
# MAGIC                                â–¼
# MAGIC â”Œâ”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”
# MAGIC â”‚  DERIVED COLUMN 1                                                           â”‚
# MAGIC â”‚  - multipuesto_new = numero_puestos_new > 1 ? 1 : 0                         â”‚
# MAGIC â””â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”¬â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”˜
# MAGIC                                â”‚
# MAGIC                                â–¼
# MAGIC â”Œâ”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”
# MAGIC â”‚  DESTINO: [siebel].[modelo_siebel]                                          â”‚
# MAGIC â”‚  Mapeo columnas origen â†’ destino:                                           â”‚
# MAGIC â”‚  - numero_puestos â†’ numero_puestos_origen                                   â”‚
# MAGIC â”‚  - numero_puestos_new â†’ numero_puestos                                      â”‚
# MAGIC â”‚  - multipuesto_new â†’ multipuesto                                            â”‚
# MAGIC â”‚  - linea_negocio_new â†’ linea_negocio                                        â”‚
# MAGIC â””â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”˜
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC # Imports

# COMMAND ----------

from pyspark.sql import functions as F
from datetime import datetime
from dbx_library.catalog import get_catalog_name, ensure_table
from dbx_library.readers import read_catalog
from dbx_library.writers import overwrite_table
from dbx_library.utils import get_spark, get_dbutils

# COMMAND ----------

# MAGIC %md
# MAGIC # Configuración

# COMMAND ----------

spark = get_spark()
dbutils = get_dbutils(spark=spark)

from dbx_library.params import get_env
ENV = get_env()

# Configuración
BASE_SOURCE_CATALOG_SIEBEL = "silver_siebel"
SOURCE_CATALOG = get_catalog_name(base_catalog=BASE_SOURCE_CATALOG_SIEBEL, env=ENV)
SOURCE_SCHEMA = "psieapesp"

BASE_TARGET_CATALOG = "silver_staging"
TARGET_CATALOG = get_catalog_name(base_catalog=BASE_TARGET_CATALOG, env=ENV)
TARGET_SCHEMA = "ibm"
TARGET_TABLE = "modelo_siebel"
TARGET_QUALIFIED = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}"

# Tablas origen
SOURCE_TABLE_PROD_INT = f"{SOURCE_CATALOG}.{SOURCE_SCHEMA}.s_prod_int"
SOURCE_TABLE_PROD_INT_X = f"{SOURCE_CATALOG}.{SOURCE_SCHEMA}.s_prod_int_x"
SOURCE_TABLE_LST_VAL = f"{SOURCE_CATALOG}.{SOURCE_SCHEMA}.s_lst_of_val"
 
# Tabla de mapeo para tipomaquina y linea_negocio
LOOKUP_TIPO_MAQUINA_CATALOG = "dv_silver_staging"
LOOKUP_TIPO_MAQUINA_SCHEMA = "ibm"
LOOKUP_TIPO_MAQUINA_TABLE = "tipo_maquina_mapeo"
LOOKUP_TIPO_MAQUINA_QUALIFIED = f"{LOOKUP_TIPO_MAQUINA_CATALOG}.{LOOKUP_TIPO_MAQUINA_SCHEMA}.{LOOKUP_TIPO_MAQUINA_TABLE}"

print(f"ðŸ“… Ejecutando carga de modelo_siebel: {datetime.now()}")
print(f"ðŸ“‚ Origen S_PROD_INT: {SOURCE_TABLE_PROD_INT}")
print(f"ðŸ“‚ Origen S_PROD_INT_X: {SOURCE_TABLE_PROD_INT_X}")
print(f"ðŸ“‚ Origen S_LST_OF_VAL: {SOURCE_TABLE_LST_VAL}")
print(f"ðŸ“‚ Lookup tipo_maquina_mapeo: {LOOKUP_TIPO_MAQUINA_QUALIFIED}")
print(f"ðŸŽ¯ Destino: {TARGET_QUALIFIED}")

# COMMAND ----------

# MAGIC %md
# MAGIC # Schema Definition

# COMMAND ----------

from pyspark.sql.types import StructType, StructField, IntegerType, StringType

target_schema = StructType([
    StructField("id_modelo_siebel", StringType(), True),
    StructField("id_modelo", IntegerType(), True),
    StructField("modelo", StringType(), True),
    StructField("id_fabricante_siebel", StringType(), True),
    StructField("material_sap", StringType(), True),
    StructField("tipo_modelo", StringType(), True),
    StructField("numero_puestos_origen", StringType(), True),
    StructField("numero_puestos", IntegerType(), True),
    StructField("multipuesto", IntegerType(), True),
    StructField("id_tipomaquina", IntegerType(), True),
    StructField("tipomaquina", StringType(), True),
    StructField("linea_negocio", StringType(), True),
    StructField("till_slot", StringType(), True),
    StructField("id_jerarquia_productos_negocio", StringType(), True),
    StructField("id_jerarquia_productos_grupo", StringType(), True),
    StructField("id_jerarquia_productos_subgrupo", StringType(), True),
    StructField("jerarquia_productos_negocio", StringType(), True),
    StructField("jerarquia_productos_grupo", StringType(), True),
    StructField("jerarquia_productos_subgrupo", StringType(), True)
])

ensure_table(
    spark=spark,
    catalog_name=TARGET_CATALOG,
    schema_name=TARGET_SCHEMA,
    table_name=TARGET_TABLE,
    schema=target_schema
)
print("Tabla destino lista.")


# COMMAND ----------

# MAGIC %md
# MAGIC # Read Source & Transformations

# COMMAND ----------

print("=" * 70)
print("ðŸ”„ INICIANDO CARGA DE MODELO_SIEBEL")
print("=" * 70)

try:
    # Leer tablas principales de productos
    print("ðŸ”„ Leyendo tablas de productos...")
    df_prod_int = read_catalog(spark, SOURCE_CATALOG, SOURCE_SCHEMA, "s_prod_int")
    df_prod_int_x = read_catalog(spark, SOURCE_CATALOG, SOURCE_SCHEMA, "s_prod_int_x")
    
    # Join entre s_prod_int y s_prod_int_x
    print("ðŸ”„ Realizando JOIN entre S_PROD_INT y S_PROD_INT_X...")
    df_modelos = df_prod_int.alias("p").join(
        df_prod_int_x.alias("px"),
        F.col("p.row_id") == F.col("px.par_row_id"),
        "inner"
    ).select(
        F.col("p.row_id").alias("id_modelo_siebel"),
        F.col("p.name").alias("modelo"),
        F.col("p.vendr_ou_id").alias("id_fabricante_siebel"),
        F.col("p.divn_cd").alias("material_sap"),  # SSIS: p.divn_cd as material_sap
        F.col("px.attrib_07").alias("id_modelo"),  # ID SICCOD
        F.col("px.x_modelo_till").alias("till_slot"),
        F.col("px.x_tipo_modelo").alias("tipo_modelo"),
        F.col("px.x_tipo_puesto").alias("numero_puestos_origen"),
        F.col("px.attrib_04").alias("id_jerarquia_productos_negocio"),
        F.col("px.x_attrib_61").alias("id_jerarquia_productos_grupo"),
        F.col("px.attrib_37").alias("id_jerarquia_productos_subgrupo")
    )
    
    # Leer lista de valores para jerarquías
    print("ðŸ”„ Cargando listas de valores (s_lst_of_val)...")
    df_lst_val = read_catalog(spark, SOURCE_CATALOG, SOURCE_SCHEMA, "s_lst_of_val").filter(
        F.col("active_flg") == "Y"
    )
    
    # Filtrar por tipos de jerarquía
    df_val_negocio = df_lst_val.filter(F.col("type") == "BIR_JERARQUIA_PRODUCTOS_NEGOCI") \
        .select(F.col("name").alias("name_negocio"), F.col("val").alias("val_negocio"))
    
    df_val_grupo = df_lst_val.filter(F.col("type") == "BIR_JERARQUIA_PRODUCTOS_GRUPO") \
        .select(F.col("name").alias("name_grupo"), F.col("val").alias("val_grupo"))
    
    df_val_subgrupo = df_lst_val.filter(F.col("type") == "BIR_JERARQUIA_PRODUCTOS_SUBGRU") \
        .select(F.col("name").alias("name_subgrupo"), F.col("val").alias("val_subgrupo"))
    
    # Enriquecer con descripciones de jerarquías
    print("ðŸ”„ Enriqueciendo con jerarquías de productos...")
    df_modelos = df_modelos.alias("m") \
        .join(df_val_negocio.alias("vn"), 
              F.col("m.id_jerarquia_productos_negocio") == F.col("vn.name_negocio"), 
              "left") \
        .join(df_val_grupo.alias("vg"), 
              F.col("m.id_jerarquia_productos_grupo") == F.col("vg.name_grupo"), 
              "left") \
        .join(df_val_subgrupo.alias("vs"), 
              F.col("m.id_jerarquia_productos_subgrupo") == F.col("vs.name_subgrupo"), 
              "left") \
        .select(
            "m.*",
            F.col("vn.val_negocio").alias("jerarquia_productos_negocio"),
            F.col("vg.val_grupo").alias("jerarquia_productos_grupo"),
            F.col("vs.val_subgrupo").alias("jerarquia_productos_subgrupo")
        )
    
    # LOOKUP: tipo_maquina_mapeo (SSIS: "id tipo maquina mapeo")
    # Clave: jerarquia_productos_grupo = tipomaquina_siebel
    # Devuelve: id_tipomaquina, tipomaquina, linea_negocio
    # NOTA: SSIS Lookup con TreatDuplicateKeysAsError=false devuelve solo el primer registro
    #       cuando hay duplicados. Replicamos ese comportamiento con dropDuplicates.
    print("ðŸ”„ Aplicando Lookup a tipo_maquina_mapeo...")
    df_tipo_maquina = spark.table(LOOKUP_TIPO_MAQUINA_QUALIFIED).select(
        F.col("tipomaquina_siebel"),
        F.col("id_tipomaquina").alias("id_tipomaquina_lk"),
        F.col("tipomaquina").alias("tipomaquina_lk"),
        F.col("linea_negocio").alias("linea_negocio_lk")
    ).dropDuplicates(['tipomaquina_siebel'])  # Replica comportamiento SSIS Lookup

    df_modelos = df_modelos.join(
        df_tipo_maquina,
        df_modelos["jerarquia_productos_grupo"] == df_tipo_maquina["tipomaquina_siebel"],
        "left"
    ).drop("tipomaquina_siebel")
    
    # Calcular campos derivados (SSIS: Derived Column + Derived Column 1)
    print("ðŸ”„ Calculando campos derivados...")
    df_modelos = df_modelos.withColumn(
        # SSIS: ISNULL(numero_puestos) ? 1 : numero_puestos
        "numero_puestos",
        F.coalesce(F.col("numero_puestos_origen"), F.lit(1))
    ).withColumn(
        # SSIS: numero_puestos_new > 1 ? 1 : 0
        "multipuesto",
        F.when(F.col("numero_puestos") > 1, 1).otherwise(0)
    ).withColumn(
        # SSIS: ISNULL(id_tipomaquina_lk) ? 0 : id_tipomaquina_lk
        "id_tipomaquina",
        F.coalesce(F.col("id_tipomaquina_lk"), F.lit(0))
    ).withColumn(
        # SSIS: ISNULL(tipomaquina_lk) ? "" : tipomaquina_lk
        "tipomaquina",
        F.coalesce(F.col("tipomaquina_lk"), F.lit(""))
    ).withColumn(
        # SSIS: ISNULL(linea_negocio_lk) ? "AVI" : linea_negocio_lk
        "linea_negocio",
        F.coalesce(F.col("linea_negocio_lk"), F.lit("AVI"))
    )
    
    # Selección final de campos (según destino SSIS: [siebel].[modelo_siebel])
    df_modelo_siebel = df_modelos.select(
        "id_modelo_siebel",
        "id_modelo",
        "modelo",
        "id_fabricante_siebel",
        "material_sap",
        "tipo_modelo",
        "numero_puestos_origen",
        "numero_puestos",
        "multipuesto",
        "id_tipomaquina",
        "tipomaquina",
        "linea_negocio",
        "till_slot",
        "id_jerarquia_productos_negocio",
        "id_jerarquia_productos_grupo",
        "id_jerarquia_productos_subgrupo",
        "jerarquia_productos_negocio",
        "jerarquia_productos_grupo",
        "jerarquia_productos_subgrupo"
    )
    
    # Validar que hay datos para cargar
    print("ðŸ” Validando datos a cargar...")
    count_to_load = df_modelo_siebel.count()
    if count_to_load == 0:
        raise ValueError("âš ï¸ No hay datos para cargar. El JOIN no retornó registros.")
    
    print(f"âœ… Registros a cargar: {count_to_load:,}")
    df_modelo_siebel = df_modelo_siebel.dropDuplicates()
    
except Exception as e:
    print(f"âŒ ERROR EN CARGA DE MODELO_SIEBEL:")
    print(f"Tipo: {type(e).__name__}")
    print(f"Mensaje: {str(e)}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC # Write Target

# COMMAND ----------

try:
    print(f"Escribiendo en {TARGET_QUALIFIED} (modo overwrite)...")
    
    overwrite_table(
        df=df_modelo_siebel,
        catalog_name=TARGET_CATALOG,
        schema_name=TARGET_SCHEMA,
        table_name=TARGET_TABLE
    )
    
    count_final = spark.table(TARGET_QUALIFIED).count()
    print(f"âœ… Carga completada: {count_final:,} registros")
    
    
except Exception as e:
    print(f"âŒ Error escribiendo tabla: {e}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC # Validations

# COMMAND ----------

print("=" * 70)
print("ðŸ” VALIDACIONES DE CALIDAD")
print("=" * 70)

try:
    df_target = spark.table(TARGET_QUALIFIED)
    total_records = df_target.count()
    
    print(f"ðŸ“Š Total de registros: {total_records:,}")
    
    # 1. ID nulos
    null_ids = df_target.filter(F.col("id_modelo_siebel").isNull()).count()
    print(f"{'âœ…' if null_ids == 0 else 'âŒ'} ID nulos: {null_ids}")
    
    # 2. Duplicados
    duplicados = df_target.groupBy("id_modelo_siebel") \
        .count() \
        .filter(F.col("count") > 1) \
        .count()
    print(f"{'âœ…' if duplicados == 0 else 'âŒ'} Duplicados: {duplicados}")
    
    # 3. Modelos con id_modelo (SICCOD)
    con_siccod = df_target.filter(F.col("id_modelo").isNotNull()).count()
    sin_siccod = total_records - con_siccod
    print(f"ðŸ“Š Modelos con/sin ID SICCOD:")
    print(f"   Total: {total_records:,}")
    print(f"   Con ID SICCOD: {con_siccod:,} ({100*con_siccod/total_records:.1f}%)")
    print(f"   Sin ID SICCOD: {sin_siccod:,} ({100*sin_siccod/total_records:.1f}%)")
    
    print("" + "=" * 70)
    print("âœ… CARGA DE MODELO_SIEBEL COMPLETADA EXITOSAMENTE")
    print("=" * 70)
    
except Exception as e:
    print(f"âŒ ERROR EN VALIDACIONES:")
    print(f"Tipo: {type(e).__name__}")
    print(f"Mensaje: {str(e)}")
    raise


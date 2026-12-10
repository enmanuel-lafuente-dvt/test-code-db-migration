# Databricks notebook source
# MAGIC %md
# MAGIC # Carga: Maquina_Siebel (Staging)
# MAGIC
# MAGIC **Framework:** dbx_library
# MAGIC
# MAGIC Este notebook replica la lógica de carga de la tabla `maquina_siebel` desde el paquete SSIS **Siebel.dtsx**.
# MAGIC
# MAGIC **Data Flow:** `Carga Maquinas siebel y activos`
# MAGIC
# MAGIC **Fuentes:**
# MAGIC - `S_ASSET` (siebel.s_asset_stg) - Tabla principal de activos
# MAGIC - `S_ASSET_X` (siebel.s_asset_x_stg) - Tabla de extensión con ATTRIB_XX
# MAGIC
# MAGIC **Lookups:**
# MAGIC - `modelo_siebel` â†’ por PROD_ID â†’ id_modelo, material_sap, jerarquias, etc.
# MAGIC - `delegacion` â†’ por BU_ID â†’ id_delegacion
# MAGIC - `tipomaquina` â†’ por jerarquia_productos_grupo â†’ id_tipo_maquina, tipo_maquina, linea_negocio
# MAGIC
# MAGIC **Derived Columns (del DTSX):**
# MAGIC - `id_maquina` = ATTRIB_34 (convertido a INT, 0 si NULL)
# MAGIC - `anyo` = ATTRIB_14 (convertido a INT)
# MAGIC - `id_comunidad` = extraído de ATTRIB_45 (segundo segmento entre "/")
# MAGIC - `campo2_codigo_maquina` = extraído de ATTRIB_45 (formateado a 2 dígitos)
# MAGIC - `numero_explotacion` = SUBSTRING(ATTRIB_39, 1, 20)
# MAGIC - `codigo_maquina` = lógica compleja con codmaq + campo2
# MAGIC - `expedicion` = INSTALL_DT
# MAGIC - `fecha_fabricacion` = MFGD_DT
# MAGIC
# MAGIC **Conditional Split (filtro):**
# MAGIC - jerarquia_productos_negocio IN ('MAQUINAS RECREATIVAS', 'ACTIVOS AADD')
# MAGIC - OR jerarquia_productos_grupo IN ('NODO AADD', 'COMUNICACIONES', 'PANTALLAS')
# MAGIC
# MAGIC **Destino:** `siebel.maquina_siebel`

# COMMAND ----------

# MAGIC %md
# MAGIC # Imports

# COMMAND ----------

from pyspark.sql.functions import (
    col, current_timestamp, when, lit, coalesce, trim,
    to_date, year, month, datediff, current_date,
    substring, instr, lpad, concat, expr, regexp_replace
)
from pyspark.sql.types import IntegerType, StringType, DateType, DecimalType
from datetime import datetime
from dbx_library.catalog import get_catalog_name
from dbx_library.readers import read_catalog
from dbx_library.writers import overwrite_table
from dbx_library.utils import get_spark, get_dbutils

# COMMAND ----------

# MAGIC %md
# MAGIC # Configuración

# COMMAND ----------

spark = get_spark()
dbutils = get_dbutils(spark=spark)

# ===================================
# Widgets de Configuración
# ===================================

from dbx_library.params import get_env
ENV = get_env()

# ===================================
# Source (Silver Siebel)
# ===================================
BASE_SOURCE_CATALOG_SIEBEL = "silver_siebel"
SOURCE_CATALOG_SIEBEL = get_catalog_name(base_catalog=BASE_SOURCE_CATALOG_SIEBEL, env=ENV)
SOURCE_SCHEMA_SIEBEL = "psieapesp"

# ===================================
# Target (Staging)
# ===================================
BASE_TARGET_CATALOG = "silver_staging"
TARGET_CATALOG = get_catalog_name(base_catalog=BASE_TARGET_CATALOG, env=ENV)
TARGET_SCHEMA_IBM = "ibm"
TARGET_TABLE = "maquina_siebel"
TARGET_QUALIFIED = f"{TARGET_CATALOG}.{TARGET_SCHEMA_IBM}.{TARGET_TABLE}"

# ===================================
# Tablas Origen
# ===================================
SOURCE_TABLE_ASSET = f"{SOURCE_CATALOG_SIEBEL}.{SOURCE_SCHEMA_SIEBEL}.s_asset"
SOURCE_TABLE_ASSET_X = f"{SOURCE_CATALOG_SIEBEL}.{SOURCE_SCHEMA_SIEBEL}.s_asset_x"

# ===================================
# Tablas Lookup (en staging)
# ===================================
LOOKUP_MODELO_SIEBEL = f"{TARGET_CATALOG}.{TARGET_SCHEMA_IBM}.modelo_siebel"
LOOKUP_DELEGACION = f"{TARGET_CATALOG}.{TARGET_SCHEMA_IBM}.dim_delegacion"
LOOKUP_TIPOMAQUINA = f"{TARGET_CATALOG}.{TARGET_SCHEMA_IBM}.dim_tipomaquina"

print(f"ðŸ“… Ejecutando carga de maquina_siebel: {datetime.now()}")
print(f"Origen S_ASSET: {SOURCE_TABLE_ASSET}")
print(f"Origen S_ASSET_X: {SOURCE_TABLE_ASSET_X}")
print(f"Lookup modelo_siebel: {LOOKUP_MODELO_SIEBEL}")
print(f"Lookup delegacion: {LOOKUP_DELEGACION}")
print(f"Lookup tipomaquina: {LOOKUP_TIPOMAQUINA}")
print(f"Destino: {TARGET_QUALIFIED}")
print(f"Entorno: {ENV}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## DDL - Crear Tabla Destino

# COMMAND ----------

print(f"Verificando/Creando tabla {TARGET_QUALIFIED}...")
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {TARGET_QUALIFIED} (
    -- Identificadores principales
    id_maquina INT,                              -- Derivado de S_ASSET_X.ATTRIB_34
    id_maquina_siebel VARCHAR(15) NOT NULL,      -- S_ASSET.ROW_ID
    codigo_maquina VARCHAR(45),                  -- Derivado: codmaq + campo2_codigo_maquina
    
    -- Lookups de delegación (por BU_ID en dbo.delegacion)
    id_delegacion INT,                           -- Lookup delegacion â†’ id_delegacion
    id_delegacion_siebel VARCHAR(15),            -- S_ASSET.BU_ID (BRANCH_ID)
    
    -- Lookups de modelo (por PROD_ID en siebel.modelo_siebel)
    id_modelo INT,                               -- Lookup modelo_siebel â†’ id_modelo
    id_modelo_siebel VARCHAR(15),                -- S_ASSET.PROD_ID
    modelo VARCHAR(100),                         -- Lookup modelo_siebel â†’ modelo
    tipo_modelo VARCHAR(30),                     -- Lookup modelo_siebel â†’ tipo_modelo
    numero_puestos_origen INT,                   -- Lookup modelo_siebel â†’ numero_puestos_origen
    numero_puestos INT,                          -- Lookup modelo_siebel â†’ numero_puestos
    multipuesto INT,                             -- Lookup modelo_siebel â†’ multipuesto
    till_slot VARCHAR(30),                       -- Lookup modelo_siebel â†’ till_slot
    
    -- Lookups de tipo máquina (por jerarquia_productos_grupo)
    id_tipo_maquina INT,                         -- Lookup tipomaquina â†’ id_tipomaquina
    tipo_maquina VARCHAR(35),                    -- Lookup tipomaquina â†’ tipomaquina
    linea_negocio VARCHAR(100),                  -- Lookup tipomaquina â†’ linea_negocio (default 'AVI')
    
    -- Campos derivados de ATTRIB_XX
    anyo INT,                                    -- Derivado de ATTRIB_14
    id_comunidad INT,                            -- Derivado de ATTRIB_45 (segundo segmento entre "/")
    campo2_codigo_maquina VARCHAR(2),            -- Derivado de ATTRIB_45
    numero_serie VARCHAR(100),                   -- S_ASSET.SERIAL_NUM (trimmed)
    material_sap VARCHAR(30),                    -- Lookup modelo_siebel â†’ material_sap
    id_equipo_sap INT,                           -- â“ NO ENCONTRADO EN DTSX - origen desconocido
    
    -- Campos de circulación
    guia_circulacion VARCHAR(12),                -- â“ NO ENCONTRADO EN DTSX - origen desconocido
    numero_explotacion VARCHAR(20),              -- Derivado: SUBSTRING(ATTRIB_39, 1, 20)
    
    -- Relaciones
    id_fabricante INT,                           -- â“ NO ENCONTRADO EN DTSX - origen desconocido
    id_proveedor INT,                            -- â“ NO ENCONTRADO EN DTSX - origen desconocido
    
    -- Fechas
    fecha_fabricacion DATE,                      -- S_ASSET.MFGD_DT
    expedicion DATE,                             -- S_ASSET.INSTALL_DT
    
    -- Flags y estados
    seguimiento_especial VARCHAR(1),             -- â“ NO ENCONTRADO EN DTSX - origen desconocido
    transformada VARCHAR(1),                     -- â“ NO ENCONTRADO EN DTSX - origen desconocido
    
    -- Campos numéricos de carga
    carga_eo DECIMAL(12,4),                      -- â“ NO ENCONTRADO EN DTSX - origen desconocido
    carga_local DECIMAL(12,4),                   -- â“ NO ENCONTRADO EN DTSX - origen desconocido
    carga_terceros DECIMAL(12,4),                -- â“ NO ENCONTRADO EN DTSX - origen desconocido
    carga_recaudacion DECIMAL(12,4),             -- â“ NO ENCONTRADO EN DTSX - origen desconocido
    porcentaje_premios DECIMAL(7,4),             -- â“ NO ENCONTRADO EN DTSX - origen desconocido
    
    -- Fechas adicionales
    vencimiento_inspeccion DATE,                 -- â“ NO ENCONTRADO EN DTSX - origen desconocido
    homologacion VARCHAR(10),                    -- â“ NO ENCONTRADO EN DTSX - origen desconocido
    situacion_fisica VARCHAR(25),                -- â“ NO ENCONTRADO EN DTSX - origen desconocido
    ultima_recaudacion DATE,                     -- â“ NO ENCONTRADO EN DTSX - origen desconocido
    
    -- Sociedades
    id_sociedad_facturacion INT,                 -- â“ NO ENCONTRADO EN DTSX - origen desconocido
    id_sociedad_propietaria INT,                 -- â“ NO ENCONTRADO EN DTSX - origen desconocido
    id_sociedad_documental INT,                  -- â“ NO ENCONTRADO EN DTSX - origen desconocido
    
    -- Jerarquías de productos (de modelo_siebel)
    jerarquia_productos_negocio VARCHAR(30),     -- Lookup modelo_siebel
    jerarquia_productos_grupo VARCHAR(30),       -- Lookup modelo_siebel
    jerarquia_productos_subgrupo VARCHAR(30),    -- Lookup modelo_siebel
    
    -- Local actual
    local_actual_siebel VARCHAR(15),             -- S_ASSET.OWNER_ACCNT_ID
    
    -- Auditoría
    fcreacion TIMESTAMP DEFAULT current_timestamp(),
    
    CONSTRAINT PK_maquina_siebel PRIMARY KEY (id_maquina_siebel)
) USING DELTA
TBLPROPERTIES ('delta.feature.allowColumnDefaults' = 'supported')
""")
print(f"âœ… Tabla {TARGET_QUALIFIED} creada/verificada.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Paso 1: Carga Base desde S_ASSET + S_ASSET_X (Merge Join del DTSX)

# COMMAND ----------

print("ðŸ”„ Paso 1: Cargando desde SIEBEL (s_asset + s_asset_x)...")

# Validar existencia de tablas
print("ðŸ” Validando existencia de tablas...")
if not spark.catalog.tableExists(SOURCE_TABLE_ASSET):
    raise ValueError(f"âŒ Tabla S_ASSET no existe: {SOURCE_TABLE_ASSET}")
if not spark.catalog.tableExists(SOURCE_TABLE_ASSET_X):
    raise ValueError(f"âŒ Tabla S_ASSET_X no existe: {SOURCE_TABLE_ASSET_X}")
print("âœ… Ambas tablas existen")

# Leer tablas principales
df_asset = read_catalog(spark, SOURCE_CATALOG_SIEBEL, SOURCE_SCHEMA_SIEBEL, "s_asset")
df_asset_x = read_catalog(spark, SOURCE_CATALOG_SIEBEL, SOURCE_SCHEMA_SIEBEL, "s_asset_x")

print(f"Registros en S_ASSET: {df_asset.count():,}")
print(f"Registros en S_ASSET_X: {df_asset_x.count():,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Merge Join: S_ASSET (Left) + S_ASSET_X (Right) por ROW_ID = PAR_ROW_ID

# COMMAND ----------

# Join entre S_ASSET y S_ASSET_X (según DTSX: Left Join por ROW_ID = PAR_ROW_ID)
print("ðŸ”„ Realizando Merge Join: a.row_id = ax.par_row_id...")
df_joined = df_asset.alias("a").join(
    df_asset_x.alias("ax"),
    col("a.row_id") == col("ax.par_row_id"),
    "left"  # DTSX usa Left Outer Join
)

print(f"Registros después del Join: {df_joined.count():,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Paso 2: Derived Columns (transformaciones del DTSX)
# MAGIC
# MAGIC **Derived Column 1 (sobre S_ASSET_X):**
# MAGIC - id_maquina = ATTRIB_34 (INT, 0 si NULL/vacío)
# MAGIC - anyo = ATTRIB_14 (INT)
# MAGIC - id_comunidad = segundo segmento de ATTRIB_45 entre "/"
# MAGIC - campo2_codigo_maquina = segundo segmento de ATTRIB_45, 2 dígitos
# MAGIC - id_maquina_sap = RIGHT(X_ATTRIB_49, 8)
# MAGIC
# MAGIC **Derived Column 2 (después del Merge):**
# MAGIC - fecha_fabricacion = MFGD_DT
# MAGIC - expedicion = INSTALL_DT
# MAGIC - numero_explotacion = SUBSTRING(ATTRIB_39, 1, 20)
# MAGIC - codigo_maquina = lógica compleja

# COMMAND ----------

# Derived Column 1: Transformaciones de ATTRIB_XX
print("ðŸ”„ Paso 2: Aplicando Derived Columns...")

# Función auxiliar para extraer el segundo segmento de un string con "/"
# ATTRIB_45 tiene formato: "XXX/YY/ZZZ/..."
# id_comunidad = segundo segmento (YY), campo2 = YY formateado a 2 dígitos

df_derived = df_joined.withColumn(
    # id_maquina: ATTRIB_34 convertido a INT, 0 si NULL o vacío
    # DTSX: (DT_I4)(ISNULL(ATTRIB_34) || RTRIM(ATTRIB_34) == "" ? "0" : ATTRIB_34)
    "id_maquina",
    when(
        col("ax.attrib_34").isNull() | (trim(col("ax.attrib_34")) == ""),
        lit(0)
    ).otherwise(
        expr("try_cast(ax.attrib_34 as int)")
    )
).withColumn(
    # anyo: ATTRIB_14 convertido a INT
    # DTSX: (DT_I4)ATTRIB_14
    "anyo",
    expr("try_cast(ax.attrib_14 as int)")
).withColumn(
    # Extraer segundo segmento de ATTRIB_45 para id_comunidad
    # DTSX: SUBSTRING(ATTRIB_45, FINDSTRING(ATTRIB_45,"/",1)+1, FINDSTRING(ATTRIB_45,"/",2)-FINDSTRING(ATTRIB_45,"/",1)-1)
    # Si > 99, poner 0
    "_pos_slash1",
    instr(col("ax.attrib_45"), "/")
).withColumn(
    "_pos_slash2",
    expr("instr(substring(ax.attrib_45, _pos_slash1 + 1, 100), '/') + _pos_slash1")
).withColumn(
    "_segundo_segmento",
    when(
        col("_pos_slash1") > 0,
        expr("substring(ax.attrib_45, _pos_slash1 + 1, _pos_slash2 - _pos_slash1 - 1)")
    ).otherwise(lit("0"))
).withColumn(
    "id_comunidad",
    when(
        expr("try_cast(_segundo_segmento as int)") > 99,
        lit(0)
    ).otherwise(
        coalesce(expr("try_cast(_segundo_segmento as int)"), lit(0))
    )
).withColumn(
    # campo2_codigo_maquina: segundo segmento formateado a 2 dígitos
    # DTSX: RIGHT("00" + segundo_segmento, 2)
    "campo2_codigo_maquina",
    lpad(coalesce(col("_segundo_segmento"), lit("0")), 2, "0")
).withColumn(
    # id_maquina_sap: últimos 8 caracteres de X_ATTRIB_49
    # DTSX: RIGHT(X_ATTRIB_49, 8)
    "id_maquina_sap",
    expr("right(ax.x_attrib_49, 8)")
)

# COMMAND ----------

# Derived Column 2: Después del Merge Join
df_derived2 = df_derived.withColumn(
    # fecha_fabricacion: MFGD_DT convertido a DATE
    "fecha_fabricacion",
    to_date(col("a.mfgd_dt"))
).withColumn(
    # expedicion: INSTALL_DT convertido a DATE
    "expedicion",
    to_date(col("a.install_dt"))
).withColumn(
    # numero_explotacion: SUBSTRING(ATTRIB_39, 1, 20)
    "numero_explotacion",
    substring(col("ax.attrib_39"), 1, 20)
).withColumn(
    # numero_serie: SERIAL_NUM trimmed
    "numero_serie",
    trim(col("a.serial_num"))
).withColumn(
    # id_maquina_siebel: ROW_ID
    "id_maquina_siebel",
    col("a.row_id")
).withColumn(
    # id_modelo_siebel: PROD_ID
    "id_modelo_siebel",
    col("a.prod_id")
).withColumn(
    # id_delegacion_siebel: BU_ID (usado para lookup delegacion)
    "id_delegacion_siebel",
    col("a.bu_id")
).withColumn(
    # local_actual_siebel: OWNER_ACCNT_ID
    "local_actual_siebel",
    col("a.owner_accnt_id")
)

# Limpiar columnas temporales
df_derived2 = df_derived2.drop("_pos_slash1", "_pos_slash2", "_segundo_segmento")

print(f"âœ… Derived Columns aplicados: {df_derived2.count():,} registros")    

# COMMAND ----------

# MAGIC     
# MAGIC %md
# MAGIC ## Paso 3: Lookup modelo_siebel (por PROD_ID)
# MAGIC
# MAGIC DTSX: `select * from [siebel].[modelo_siebel] where id_modelo_siebel = ?`
# MAGIC
# MAGIC Campos obtenidos: id_modelo, modelo, tipo_modelo, material_sap, numero_puestos, numero_puestos_origen, multipuesto, till_slot, jerarquias

# COMMAND ----------

print("ðŸ”„ Paso 3: Lookup modelo_siebel...")

if spark.catalog.tableExists(LOOKUP_MODELO_SIEBEL):
    df_modelo = read_catalog(spark, TARGET_CATALOG, TARGET_SCHEMA_IBM, "modelo_siebel").select(
        col("id_modelo_siebel").alias("lk_id_modelo_siebel"),
        col("id_modelo"),
        col("modelo"),
        col("tipo_modelo"),
        col("material_sap"),
        col("numero_puestos_origen"),
        col("numero_puestos"),
        col("multipuesto"),
        col("till_slot"),
        col("jerarquia_productos_negocio"),
        col("jerarquia_productos_grupo"),
        col("jerarquia_productos_subgrupo"), 
        col("linea_negocio")
    )
    
    df_con_modelo = df_derived2.join(
        df_modelo,
        df_derived2["id_modelo_siebel"] == df_modelo["lk_id_modelo_siebel"],
        "left"
    ).drop("lk_id_modelo_siebel")
    
    print(f"âœ… Lookup modelo_siebel completado")
else:
    print(f"âš ï¸ Tabla {LOOKUP_MODELO_SIEBEL} no existe. Agregando NULLs...")
    df_con_modelo = df_derived2 \
        .withColumn("id_modelo", lit(None).cast(IntegerType())) \
        .withColumn("modelo", lit(None).cast(StringType())) \
        .withColumn("tipo_modelo", lit(None).cast(StringType())) \
        .withColumn("material_sap", lit(None).cast(StringType())) \
        .withColumn("numero_puestos_origen", lit(None).cast(IntegerType())) \
        .withColumn("numero_puestos", lit(None).cast(IntegerType())) \
        .withColumn("multipuesto", lit(None).cast(IntegerType())) \
        .withColumn("till_slot", lit(None).cast(StringType())) \
        .withColumn("jerarquia_productos_negocio", lit(None).cast(StringType())) \
        .withColumn("jerarquia_productos_grupo", lit(None).cast(StringType())) \
        .withColumn("jerarquia_productos_subgrupo", lit(None).cast(StringType()))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Paso 4: Lookup delegacion (por BU_ID)
# MAGIC
# MAGIC DTSX: `select * from [dbo].[delegacion] where id_delegacion_siebel = ?`
# MAGIC
# MAGIC Campo obtenido: id_delegacion

# COMMAND ----------

print("ðŸ”„ Paso 4: Lookup delegacion...")

if spark.catalog.tableExists(LOOKUP_DELEGACION):
    df_delegacion = read_catalog(spark, TARGET_CATALOG, TARGET_SCHEMA_IBM, "dim_delegacion").select(
        col("id_delegacion_siebel").alias("lk_del_siebel"),
        col("id_delegacion").alias("id_delegacion_lk")
    )
    
    df_con_delegacion = df_con_modelo.join(
        df_delegacion,
        df_con_modelo["id_delegacion_siebel"] == df_delegacion["lk_del_siebel"],
        "left"
    ).withColumn(
        # DTSX: ISNULL(id_delegacion_lk) ? 0 : id_delegacion_lk
        "id_delegacion",
        coalesce(col("id_delegacion_lk"), lit(0))
    ).drop("lk_del_siebel", "id_delegacion_lk")
    
    print(f"âœ… Lookup delegacion completado")
else:
    print(f"âš ï¸ Tabla {LOOKUP_DELEGACION} no existe. Poniendo id_delegacion = 0...")
    df_con_delegacion = df_con_modelo.withColumn("id_delegacion", lit(0))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Paso 5: Lookup tipomaquina (por jerarquia_productos_grupo)
# MAGIC
# MAGIC DTSX: Lookup por jerarquia_productos_grupo para obtener id_tipo_maquina, tipo_maquina, linea_negocio

# COMMAND ----------

print("ðŸ”„ Paso 5: Lookup tipomaquina...")
try: 
    if spark.catalog.tableExists(LOOKUP_TIPOMAQUINA):
        df_tipomaq = read_catalog(spark, TARGET_CATALOG, TARGET_SCHEMA_IBM, "dim_tipomaquina")
        
        df_con_tipo = df_con_delegacion.join(
            df_tipomaq,
            df_con_delegacion["jerarquia_productos_grupo"] == df_tipomaq["tipomaquina"],
            "left"
        ).withColumn(
            # DTSX: ISNULL(id_tipomaquina_lk) ? 0 : id_tipomaquina_lk
            "id_tipo_maquina",
            coalesce(col("id_tipomaquina"), lit(0))
        ).withColumn(
            # DTSX: ISNULL(tipomaquina_lk) ? "" : tipomaquina_lk
            "tipo_maquina",
            coalesce(col("tipomaquina"), lit(""))
        ).withColumn(
            # DTSX: ISNULL(linea_negocio_lk) ? "AVI" : linea_negocio_lk
            "linea_negocio",
            coalesce(col("linea_negocio"), lit("AVI"))
        )#.drop("lk_jer_grupo", "id_tipomaquina_lk", "tipomaquina_lk", "linea_negocio_lk")
        
        print(f"âœ… Lookup tipomaquina completado")
    else:
        print(f"âš ï¸ Tabla {lookup_tipomaquina} no existe. Poniendo defaults...")
        df_con_tipo = df_con_delegacion \
            .withColumn("id_tipo_maquina", lit(0)) \
            .withColumn("tipo_maquina", lit("")) \
            .withColumn("linea_negocio", lit("AVI"))
except Exception as e:
    print(f"âŒ Error en lookup tipomaquina: {e}")
    raise e

# COMMAND ----------

df_con_tipo = df_con_delegacion.join(
            df_tipomaq,
            df_con_delegacion["jerarquia_productos_grupo"] == df_tipomaq["tipomaquina"],
            "left"
        ).withColumn(
            # DTSX: ISNULL(id_tipomaquina_lk) ? 0 : id_tipomaquina_lk
            "id_tipo_maquina",
            coalesce(col("id_tipomaquina"), lit(0))
        ).withColumn(
            # DTSX: ISNULL(tipomaquina_lk) ? "" : tipomaquina_lk
            "tipo_maquina",
            coalesce(col("tipomaquina"), lit(""))
        )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Paso 6: Derived Column 2 - codigo_maquina
# MAGIC
# MAGIC DTSX: Lógica compleja para construir codigo_maquina

# COMMAND ----------

# codigo_maquina: lógica del DTSX
# DTSX: SUBSTRING(codmaq,8,1)=="/") && (SUBSTRING(codmaq,9,1)=="/") 
#       ? SUBSTRING(codmaq,1,8) + campo2_codigo_maquina + SUBSTRING(codmaq,9,36) 
#       : codmaq
# Primero necesitamos construir 'codmaq' del Merge Join (viene del Derived Column en ASSET)
# Por ahora usamos asset_num como base (esto puede necesitar ajuste)

df_con_codigo = df_con_tipo.withColumn(
    "codigo_maquina",
    when(
        (substring(col("a.asset_num"), 8, 1) == "/") & (substring(col("a.asset_num"), 9, 1) == "/"),
        concat(
            substring(col("a.asset_num"), 1, 7),
            col("campo2_codigo_maquina"),
            substring(col("a.asset_num"), 9, 36)
        )
    ).otherwise(
        substring(col("a.asset_num"), 1, 45)
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Paso 7: Conditional Split - Filtro de jerarquías
# MAGIC
# MAGIC DTSX filtra solo registros donde:
# MAGIC - jerarquia_productos_negocio IN ('MAQUINAS RECREATIVAS', 'ACTIVOS AADD')
# MAGIC - OR jerarquia_productos_grupo IN ('NODO AADD', 'COMUNICACIONES', 'PANTALLAS')

# COMMAND ----------

print("ðŸ”„ Paso 7: Aplicando Conditional Split (filtro de jerarquías)...")

# Condición del DTSX
df_filtrado = df_con_codigo.filter(
    (col("jerarquia_productos_negocio").isNotNull()) & 
    (
        (col("jerarquia_productos_negocio") == "MAQUINAS RECREATIVAS") |
        (col("jerarquia_productos_negocio") == "ACTIVOS AADD") |
        (col("jerarquia_productos_grupo") == "NODO AADD") |
        (col("jerarquia_productos_grupo") == "COMUNICACIONES") |
        (col("jerarquia_productos_grupo") == "PANTALLAS")
    )
)

registros_antes = df_con_codigo.count()
registros_despues = df_filtrado.count()
print(f"Registros antes del filtro: {registros_antes:,}")
print(f"Registros después del filtro: {registros_despues:,}")
print(f"Registros filtrados: {registros_antes - registros_despues:,}")
    

# COMMAND ----------

# MAGIC     
# MAGIC %md
# MAGIC ## Paso 8: Selección Final de Campos y Escritura

# COMMAND ----------

print("ðŸ”„ Paso 8: Preparando DataFrame final...")

# Seleccionar solo los campos que van a la tabla destino
# Usar expr("try_cast(...)") para evitar errores con valores malformados
df_final = df_filtrado.select(
    # Identificadores
    expr("try_cast(id_maquina as int)").alias("id_maquina"),
    col("id_maquina_siebel").cast(StringType()),
    col("codigo_maquina").cast(StringType()),
    
    # Delegación
    expr("try_cast(id_delegacion as int)").alias("id_delegacion"),
    col("id_delegacion_siebel").cast(StringType()),
    
    # Modelo
    expr("try_cast(id_modelo as int)").alias("id_modelo"),
    col("id_modelo_siebel").cast(StringType()),
    col("modelo").cast(StringType()),
    col("tipo_modelo").cast(StringType()),
    expr("try_cast(numero_puestos_origen as int)").alias("numero_puestos_origen"),
    expr("try_cast(numero_puestos as int)").alias("numero_puestos"),
    expr("try_cast(multipuesto as int)").alias("multipuesto"),
    col("till_slot").cast(StringType()),
    
    # Tipo máquina
    expr("try_cast(id_tipo_maquina as int)").alias("id_tipo_maquina"),
    col("tipo_maquina").cast(StringType()),
    col("linea_negocio").cast(StringType()),
    
    # Campos derivados de ATTRIB
    expr("try_cast(anyo as int)").alias("anyo"),
    expr("try_cast(id_comunidad as int)").alias("id_comunidad"),
    col("campo2_codigo_maquina").cast(StringType()),
    col("numero_serie").cast(StringType()),
    col("material_sap").cast(StringType()),
    
    # â“ CAMPOS SIN ORIGEN CONOCIDO EN DTSX - se dejan como NULL
    lit(None).cast(IntegerType()).alias("id_equipo_sap"),
    lit(None).cast(StringType()).alias("guia_circulacion"),
    col("numero_explotacion").cast(StringType()),
    lit(None).cast(IntegerType()).alias("id_fabricante"),
    lit(None).cast(IntegerType()).alias("id_proveedor"),
    
    # Fechas
    col("fecha_fabricacion").cast(DateType()),
    col("expedicion").cast(DateType()),
    
    # â“ CAMPOS SIN ORIGEN CONOCIDO EN DTSX - se dejan como NULL
    lit(None).cast(StringType()).alias("seguimiento_especial"),
    lit(None).cast(StringType()).alias("transformada"),
    lit(None).cast(DecimalType(12,4)).alias("carga_eo"),
    lit(None).cast(DecimalType(12,4)).alias("carga_local"),
    lit(None).cast(DecimalType(12,4)).alias("carga_terceros"),
    lit(None).cast(DecimalType(12,4)).alias("carga_recaudacion"),
    lit(None).cast(DecimalType(7,4)).alias("porcentaje_premios"),
    lit(None).cast(DateType()).alias("vencimiento_inspeccion"),
    lit(None).cast(StringType()).alias("homologacion"),
    lit(None).cast(StringType()).alias("situacion_fisica"),
    lit(None).cast(DateType()).alias("ultima_recaudacion"),
    lit(None).cast(IntegerType()).alias("id_sociedad_facturacion"),
    lit(None).cast(IntegerType()).alias("id_sociedad_propietaria"),
    lit(None).cast(IntegerType()).alias("id_sociedad_documental"),
    
    # Jerarquías
    col("jerarquia_productos_negocio").cast(StringType()),
    col("jerarquia_productos_grupo").cast(StringType()),
    col("jerarquia_productos_subgrupo").cast(StringType()),
    
    # Local
    col("local_actual_siebel").cast(StringType()),
    
    # Auditoría
    current_timestamp().alias("fcreacion")
)

print(f"âœ… DataFrame final preparado: {df_final.count():,} registros")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Paso 9: Escritura en Delta Lake

# COMMAND ----------

print("ðŸ”„ Paso 9: Escribiendo en Delta Lake...")

# Escribir en tabla destino
overwrite_table(
        df=df_final,
        catalog_name=TARGET_CATALOG,
        schema_name=TARGET_SCHEMA_IBM,
        table_name=TARGET_TABLE,
        writer_options={"overwriteSchema": "true"}
    )

count_final = spark.table(TARGET_QUALIFIED).count()
print(f"âœ… maquina_siebel cargada: {count_final:,} registros")

# Mostrar muestra
print("ðŸ“Š Muestra de datos:")
display(spark.table(TARGET_QUALIFIED).limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validaciones

# COMMAND ----------

print("ðŸ” Validaciones de Calidad:")
print("="*60)

# 1. IDs nulos
nulos = spark.sql(f"""
    SELECT COUNT(*) as count
    FROM {TARGET_QUALIFIED}
    WHERE id_maquina_siebel IS NULL
""")
null_count = nulos.first()['count']
print(f"{'âœ…' if null_count == 0 else 'âŒ'} id_maquina_siebel nulos: {null_count}")

# 2. Duplicados
duplicados = spark.sql(f"""
    SELECT id_maquina_siebel, COUNT(*) as count
    FROM {TARGET_QUALIFIED}
    GROUP BY id_maquina_siebel
    HAVING COUNT(*) > 1
""")
dup_count = duplicados.count()
print(f"{'âœ…' if dup_count == 0 else 'âŒ'} Duplicados: {dup_count}")

# 3. id_maquina = 0 (no encontrado en ATTRIB_34)
sin_id_maq = spark.sql(f"""
    SELECT COUNT(*) as count
    FROM {TARGET_QUALIFIED}
    WHERE id_maquina = 0 OR id_maquina IS NULL
""")
sin_id_count = sin_id_maq.first()['count']
print(f"âš ï¸  Registros sin id_maquina (ATTRIB_34): {sin_id_count:,}")

# 4. Sin modelo
sin_modelo = spark.sql(f"""
    SELECT COUNT(*) as count
    FROM {TARGET_QUALIFIED}
    WHERE id_modelo IS NULL OR id_modelo = 0
""")
sin_modelo_count = sin_modelo.first()['count']
print(f"âš ï¸  Registros sin id_modelo: {sin_modelo_count:,}")

# 5. Sin delegación
sin_deleg = spark.sql(f"""
    SELECT COUNT(*) as count
    FROM {TARGET_QUALIFIED}
    WHERE id_delegacion = 0
""")
sin_deleg_count = sin_deleg.first()['count']
print(f"âš ï¸  Registros sin id_delegacion: {sin_deleg_count:,}")

print("" + "="*60)
print("ðŸ“Š Distribución por Jerarquía:")
print("="*60)

jerarquias = spark.sql(f"""
    SELECT 
        jerarquia_productos_negocio,
        jerarquia_productos_grupo,
        COUNT(*) as count
    FROM {TARGET_QUALIFIED}
    GROUP BY jerarquia_productos_negocio, jerarquia_productos_grupo
    ORDER BY count DESC
""")
display(jerarquias)

print("âœ… Carga de maquina_siebel completada")

# COMMAND ----------

# MAGIC %md
# MAGIC ## âš ï¸ CAMPOS PENDIENTES DE MAPEAR
# MAGIC
# MAGIC Los siguientes campos están en la tabla destino pero **NO encontré su origen en el DTSX**:
# MAGIC
# MAGIC | Campo | Estado |
# MAGIC |-------|--------|
# MAGIC | `guia_circulacion` | â“ Sin mapeo encontrado |
# MAGIC | `id_fabricante` | â“ Sin mapeo encontrado |
# MAGIC | `id_proveedor` | â“ Sin mapeo encontrado |
# MAGIC | `id_equipo_sap` | â“ Sin mapeo encontrado |
# MAGIC | `seguimiento_especial` | â“ Sin mapeo encontrado |
# MAGIC | `transformada` | â“ Sin mapeo encontrado |
# MAGIC | `carga_eo` | â“ Sin mapeo encontrado |
# MAGIC | `carga_local` | â“ Sin mapeo encontrado |
# MAGIC | `carga_terceros` | â“ Sin mapeo encontrado |
# MAGIC | `carga_recaudacion` | â“ Sin mapeo encontrado |
# MAGIC | `porcentaje_premios` | â“ Sin mapeo encontrado |
# MAGIC | `vencimiento_inspeccion` | â“ Sin mapeo encontrado |
# MAGIC | `homologacion` | â“ Sin mapeo encontrado |
# MAGIC | `situacion_fisica` | â“ Sin mapeo encontrado |
# MAGIC | `ultima_recaudacion` | â“ Sin mapeo encontrado |
# MAGIC | `id_sociedad_facturacion` | â“ Sin mapeo encontrado |
# MAGIC | `id_sociedad_propietaria` | â“ Sin mapeo encontrado |
# MAGIC | `id_sociedad_documental` | â“ Sin mapeo encontrado |
# MAGIC
# MAGIC **Estos campos podrían venir de:**
# MAGIC - Otro paquete SSIS
# MAGIC - Un proceso posterior de actualización
# MAGIC - Datos manuales
# MAGIC - Otros ATTRIB_XX de S_ASSET_X que no identifiqué

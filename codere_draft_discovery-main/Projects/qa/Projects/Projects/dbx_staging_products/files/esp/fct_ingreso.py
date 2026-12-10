# Databricks notebook source
# MAGIC %md
# MAGIC # Carga de fct_ingreso (Fact Table - Ingresos/Recaudaciones)
# MAGIC
# MAGIC Este notebook implementa la carga de la tabla de hechos `fct_ingreso` que contiene los datos de recaudaciones de máquinas.
# MAGIC
# MAGIC **Contexto SSIS:**
# MAGIC *   Paquete origen: `Recaudaciones Periodo Siccod.dtsx` + `Recaudaciones Periodo Calculo.dtsx`
# MAGIC *   Flujo: SICCOD â†’ siccod.recaudacion_stg â†’ fct_ingreso
# MAGIC *   Lógica original: DELETE por rango de fechas + INSERT
# MAGIC
# MAGIC **Lógica de Negocio:**
# MAGIC 1.  **Fuentes:**
# MAGIC     *   Principal: `siccod.htrecaudacion` (Silver Layer) - Histórico de recaudaciones
# MAGIC     *   Lookup: `siccod.htruta` (Silver Layer) - Rutas de recaudación
# MAGIC     *   Lookup: `siccod.atmaquina` (Silver Layer) - Datos de máquina
# MAGIC 2.  **Transformación:**
# MAGIC     *   Join entre htrecaudacion y htruta para obtener datos de ruta
# MAGIC     *   Mapeo de columnas según especificación SSIS
# MAGIC     *   Cálculo de campos derivados (dias_desde_ultima_recaudacion, etc.)
# MAGIC 3.  **Estrategia de Carga:**
# MAGIC     *   **Incremental por fechas:** DELETE registros del periodo + INSERT nuevos
# MAGIC     *   Alternativa: MERGE (Upsert) por clave primaria
# MAGIC 4.  **Destino:** `ibm.fct_ingreso`
# MAGIC
# MAGIC **Granularidad:** Una fila por recaudación (id_maquina + fecha_recaudacion + id_contador)

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import *
from pyspark.sql.window import Window
from datetime import datetime, timedelta
from delta.tables import DeltaTable

from dbx_library.catalog import ensure_table, get_catalog_name
from dbx_library.utils import get_spark, get_dbutils
from dbx_library.readers import read_catalog
from dbx_library.writers import overwrite_table

# COMMAND ----------

spark = get_spark()
dbutils = get_dbutils(spark=spark)
from dbx_library.params import get_env
ENV = get_env()

source_catalog = get_catalog_name(base_catalog="silver_ibm", env=ENV)
target_catalog = get_catalog_name(base_catalog="silver_staging", env=ENV)


# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuración de Variables

# COMMAND ----------

# Configuración de catálogos y esquemas
source_schema = "siccod"
target_schema = "ibm"

# Tablas Origen (Silver Layer - SICCOD replicado)
table_htrecaudacion = f"{source_catalog}.{source_schema}.htrecaudacion"
table_htruta = f"{source_catalog}.{source_schema}.htruta"
table_htliquidacion = f"{source_catalog}.{source_schema}.htliquidacion"
table_htcarga = f"{source_catalog}.{source_schema}.htcarga"
table_gtajushue = f"{source_catalog}.{source_schema}.gtajushue"
table_gtajusliq = f"{source_catalog}.{source_schema}.gtajusliq"
table_htsitmaq = f"{source_catalog}.{source_schema}.htsitmaq"
table_atmaquina = f"{source_catalog}.{source_schema}.atmaquina"

# Tablas dimensionales para lookups
table_dim_punto_de_venta = f"{target_catalog}.{target_schema}.dim_punto_de_venta"
table_dim_equipamiento = f"{target_catalog}.{target_schema}.dim_equipamiento"
table_gtmotivodif = f"{source_catalog}.{source_schema}.gtmotivodif"

# Tabla de contadores (para cálculo de incrementos)
# Esta tabla existe en BISTGESP.dbo.maquina_contadores - debe replicarse a Silver
table_maquina_contadores = f"{target_catalog}.{target_schema}.maquina_contadores"

# Tabla Destino
target_table = f"{target_catalog}.{target_schema}.fct_ingreso"

print(f"ðŸ“… Fecha ejecución: {datetime.now()}")
print(f"ðŸ”¹ Origen htrecaudacion: {table_htrecaudacion}")
print(f"ðŸ”¹ Origen htruta: {table_htruta}")
print(f"ðŸ”¹ Origen htliquidacion: {table_htliquidacion}")
print(f"ðŸ”¹ Origen htcarga: {table_htcarga}")
print(f"ðŸ”¹ Origen gtajushue: {table_gtajushue}")
print(f"ðŸ”¹ Origen gtajusliq: {table_gtajusliq}")
print(f"ðŸ”¹ Origen htsitmaq: {table_htsitmaq}")
print(f"ðŸ”¹ Destino: {target_table}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parámetros de Carga Incremental
# MAGIC 
# MAGIC Definir el rango de fechas para la carga. Por defecto, últimos 7 días.

# COMMAND ----------

# CARGA COMPLETA - Sin filtro de fechas
print("ðŸ“† Modo: CARGA COMPLETA (sin filtro de periodo)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## DDL - Crear Tabla Destino

# COMMAND ----------

# DDL eliminado - ensure_table() maneja la creación automática del schema

# COMMAND ----------

# DDL eliminado - ensure_table() maneja la creación automática del schema

# COMMAND ----------

# MAGIC %md
# MAGIC ## Paso 1: Lectura de Datos Origen

# COMMAND ----------

try:
    print("ðŸ“– Leyendo tablas origen...")
    
    # Tabla principal: htrecaudacion
    df_recaudacion = read_catalog(spark, source_catalog, "siccod", "htrecaudacion")
    print(f"   htrecaudacion: {df_recaudacion.count():,} registros totales")
    
    # Tabla lookup: htruta (rutas de recaudación)
    df_ruta = read_catalog(spark, source_catalog, "siccod", "htruta")
    print(f"   htruta: {df_ruta.count():,} registros")
    
    # Tabla: htliquidacion (datos de liquidación)
    df_liquidacion = read_catalog(spark, source_catalog, "siccod", "htliquidacion")
    print(f"   htliquidacion: {df_liquidacion.count():,} registros")
    
    # Tabla: htcarga (cargas de recaudación)
    df_carga = read_catalog(spark, source_catalog, "siccod", "htcarga")
    print(f"   htcarga: {df_carga.count():,} registros")
    
    # Tabla: gtajushue (ajustes de hueco)
    df_ajushue = read_catalog(spark, source_catalog, "siccod", "gtajushue")
    print(f"   gtajushue: {df_ajushue.count():,} registros")
    
    # Tabla: gtajusliq (ajustes de liquidación)
    df_ajusliq = read_catalog(spark, source_catalog, "siccod", "gtajusliq")
    print(f"   gtajusliq: {df_ajusliq.count():,} registros")
    
    # Tabla: htsitmaq (situación máquina para id_hueco)
    df_sitmaq = read_catalog(spark, source_catalog, "siccod", "htsitmaq")
    print(f"   htsitmaq: {df_sitmaq.count():,} registros")
    
    # Tabla lookup: atmaquina (datos de máquina para enriquecimiento)
    df_maquina = read_catalog(spark, source_catalog, "siccod", "atmaquina")
    print(f"   atmaquina: {df_maquina.count():,} registros")
    
    # Tablas dimensionales opcionales (con manejo de errores si no existen)
    try:
        df_punto_venta = read_catalog(spark, target_catalog, "ibm", "dim_punto_de_venta")
        print(f"   dim_punto_de_venta: {df_punto_venta.count():,} registros")
    except:
        df_punto_venta = None
        print("   âš ï¸ dim_punto_de_venta no disponible")
    
    try:
        df_equipamiento = read_catalog(spark, target_catalog, "ibm", "dim_equipamiento")
        print(f"   dim_equipamiento: {df_equipamiento.count():,} registros")
    except:
        df_equipamiento = None
        print("   âš ï¸ dim_equipamiento no disponible")
    
    try:
        df_motivo_dif = read_catalog(spark, source_catalog, "siccod", "gtmotivodif")
        print(f"   gtmotivodif: {df_motivo_dif.count():,} registros")
    except:
        df_motivo_dif = None
        print("   âš ï¸ gtmotivodif no disponible")
    
    # Tabla de contadores para cálculo de incrementos
    try:
        df_maquina_contadores = read_catalog(spark, target_catalog, "ibm", "maquina_contadores")
        print(f"   maquina_contadores: {df_maquina_contadores.count():,} registros")
    except:
        df_maquina_contadores = None
        print("   âš ï¸ maquina_contadores no disponible - incrementos serán NULL")
    
except Exception as e:
    print(f"âŒ Error leyendo tablas origen: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## Paso 2: Filtrado por Periodo de Carga

# COMMAND ----------

# Sin filtro de fechas - usar todos los registros
df_recaudacion_periodo = df_recaudacion

registros_total = df_recaudacion_periodo.count()
print(f"ðŸ“Š Total registros a procesar: {registros_total:,}")

if registros_total == 0:
    print("âš ï¸ No hay registros en htrecaudacion. Finalizando.")
    dbutils.notebook.exit("NO_DATA")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Paso 3: Transformaciones y Joins Completos (según SSIS)

# COMMAND ----------

try:
    print("ðŸ”„ Aplicando transformaciones...")
    
    # ============================================================
    # 3.1 PREPARAR LOOKUP DE RUTAS (htruta con filtro rutestado='LV')
    # ============================================================
    df_ruta_lookup = df_ruta.filter(
        F.col("rutestado") == "LV"  # Solo rutas liquidadas/validadas
    ).select(
        F.col("rutid").alias("lkp_rutid"),
        F.col("locid").alias("lkp_locid_ruta"),
        F.col("maqid").alias("lkp_maqid_ruta"),
        F.col("rutfecrut").alias("lkp_rutfecrut"),  # fecha_ruta_prevista
        F.col("rutfecpre").alias("lkp_rutfecpre"),  # fecha_ruta_programada
        F.coalesce(F.col("intidteo"), F.lit(-1)).alias("lkp_intidteo"),  # recaudador_teorico
        F.coalesce(F.col("intidpre"), F.lit(-1)).alias("lkp_intidpre"),  # recaudador_previsto
        F.coalesce(F.col("ugeid"), F.lit(0)).alias("lkp_ugeid"),  # delegacion
        F.coalesce(F.col("zonid"), F.lit(-1)).alias("lkp_zonid"),  # zona
        F.col("motid").alias("lkp_motid"),  # motivo_no_recaudacion
        F.col("ruttipo").alias("lkp_ruttipo"),  # tipo_ruta
        F.coalesce(F.col("ccostid"), F.lit(0)).alias("lkp_ccostid")  # centro_coste
    )
    print("   âœ“ Lookup htruta preparado")
    
    # ============================================================
    # 3.2 PREPARAR LOOKUP DE LIQUIDACIÓN (htliquidacion)
    # ============================================================
    df_liquidacion_lookup = df_liquidacion.select(
        F.col("liqid").alias("lkp_liqid"),
        F.col("locid").alias("lkp_locid_liq"),
        F.col("monid").alias("lkp_monid"),
        F.col("intid").alias("lkp_intid_liq"),
        F.col("liqfecliq").alias("lkp_liqfecliq"),  # fecha_liquidacion
        F.col("liqfecval").alias("lkp_liqfecval"),  # fecha_validacion
        F.col("liqfecter").alias("lkp_liqfecter"),  # fecha_liquidacion_tercero
        F.col("liqporloc").alias("lkp_liqporloc"),  # porcentaje_reparto_local
        F.col("liqdifrar").alias("lkp_liqdifrar"),  # diferencias_redondeo_antes_reparto
        F.col("liqdifrdr").alias("lkp_liqdifrdr"),  # diferencias_redondeo_despues_reparto
        F.col("liqtotloc").alias("lkp_liqtotloc"),  # neto_local_liquidacion
        F.col("liqtoteo").alias("lkp_liqtoteo"),    # neto_eo_liquidacion
        F.col("liqdeuda").alias("lkp_liqdeuda"),    # deuda_liquidacion
        F.col("liqcobro").alias("lkp_liqcobro"),    # cobro_liquidacion
        F.col("liqtajali").alias("lkp_liqtajali"),  # ajustes_antes_reparto_liq
        F.col("liqtajdeo").alias("lkp_liqtajdeo"),  # ajustes_liq_despues_reparto_eo
        F.col("liqtajdlo").alias("lkp_liqtajdlo"),  # ajustes_liq_despues_reparto_local
        F.col("liqttsliq").alias("lkp_liqttsliq"),  # total_tasa_liquidacion
        F.col("liqdiatran").alias("lkp_liqdiatran"), # dias_transcurridos_liquidacion
        F.col("liqfeccaj").alias("lkp_liqfeccaj")   # fecha_caja
    )
    print("   âœ“ Lookup htliquidacion preparado")
    
    # ============================================================
    # 3.3 AGREGAR SUBQUERIES DE htcarga (cargas por recid)
    # ============================================================
    df_carga_agg = df_carga.groupBy("recid").agg(
        F.first("carmodeo").alias("agg_carga_eo"),
        F.first("carmodloc").alias("agg_carga_local"),
        F.first("carmodter").alias("agg_carga_tercero"),
        F.first("carmodrec").alias("agg_carga_recaudacion")
    )
    print("   âœ“ Agregados htcarga preparados")
    
    # ============================================================
    # 3.4 AGREGAR SUBQUERIES DE gtajushue (ajustes de hueco por recid)
    # ============================================================
    df_ajushue_agg = df_ajushue.groupBy("recid").agg(
        # detraccion_tasa: tilid=3 y ajuimpreal>0
        F.sum(F.when((F.col("tilid") == 3) & (F.col("ajuimpreal") > 0), F.col("ajuimpreal")).otherwise(0)).alias("agg_detraccion_tasa"),
        # ajuste_bote_local: tilid=18 y ajuimpreal>0
        F.sum(F.when((F.col("tilid") == 18) & (F.col("ajuimpreal") > 0), F.col("ajuimpreal")).otherwise(0)).alias("agg_ajuste_bote_local"),
        # modulo_iva: tilid=28 y ajuimpreal>0
        F.sum(F.when((F.col("tilid") == 28) & (F.col("ajuimpreal") > 0), F.col("ajuimpreal")).otherwise(0)).alias("agg_modulo_iva"),
        # ajuste_cantidad: tilid=19 y ajuimpreal<>0
        F.sum(F.when((F.col("tilid") == 19) & (F.col("ajuimpreal") != 0), F.col("ajuimpreal")).otherwise(0)).alias("agg_ajuste_cantidad"),
        # gastos: tilid IN (3, 100, 101, 102)
        F.sum(F.when(F.col("tilid").isin(3, 100, 101, 102), F.col("ajuimpreal")).otherwise(0)).alias("agg_gastos"),
        # ajustes_hueco: SUM total
        F.sum("ajuimpreal").alias("agg_ajustes_hueco"),
        # cantidad_fija_hueco: tilid=100
        F.sum(F.when(F.col("tilid") == 100, F.col("ajuimpreal")).otherwise(0)).alias("agg_cantidad_fija_hueco"),
        # ajustes_antes_reparto: tilid NOT IN (3, 100, 101, 102)
        F.sum(F.when(~F.col("tilid").isin(3, 100, 101, 102), F.col("ajuimpreal")).otherwise(0)).alias("agg_ajustes_antes_reparto"),
        # tipo_gasto: max tilid para determinar 'Cantidad Fija' o 'Tasa'
        F.max(F.when(F.col("tilid").isin(3, 100), F.col("tilid"))).alias("agg_max_tilid_gasto")
    )
    print("   âœ“ Agregados gtajushue preparados")
    
    # ============================================================
    # 3.5 AGREGAR SUBQUERIES DE gtajusliq (ajustes de liquidación por liqid)
    # ============================================================
    df_ajusliq_agg = df_ajusliq.groupBy("liqid").agg(
        # ajustes_local: ajqpunapl='DL' y tilid NOT IN (3, 100)
        F.sum(F.when((F.col("ajqpunapl") == "DL") & (~F.col("tilid").isin(3, 100)), F.col("ajqimpreal")).otherwise(0)).alias("agg_ajustes_local"),
        # ajustes_eo: ajqpunapl='DE' y tilid IN (3, 100)
        F.sum(F.when((F.col("ajqpunapl") == "DE") & (F.col("tilid").isin(3, 100)), F.col("ajqimpreal")).otherwise(0)).alias("agg_ajustes_eo"),
        # ajustes_despues_reparto_eo: ajqpunapl='DE'
        F.sum(F.when(F.col("ajqpunapl") == "DE", F.col("ajqimpreal")).otherwise(0)).alias("agg_ajustes_despues_reparto_eo"),
        # ajustes_despues_reparto_local: ajqpunapl='DL'
        F.sum(F.when(F.col("ajqpunapl") == "DL", F.col("ajqimpreal")).otherwise(0)).alias("agg_ajustes_despues_reparto_local")
    )
    print("   âœ“ Agregados gtajusliq preparados")
    
    # ============================================================
    # 3.6 JOIN PRINCIPAL: htrecaudacion + htruta + htliquidacion
    # ============================================================
    df_joined = df_recaudacion_periodo.join(
        df_ruta_lookup,
        df_recaudacion_periodo["rutid"] == df_ruta_lookup["lkp_rutid"],
        "inner"  # Solo rutas con rutestado='LV'
    ).join(
        df_liquidacion_lookup,
        df_recaudacion_periodo["liqid"] == df_liquidacion_lookup["lkp_liqid"],
        "left"
    )
    print("   âœ“ Join htrecaudacion + htruta + htliquidacion completado")
    
    # ============================================================
    # 3.7 JOIN CON AGREGADOS DE SUBQUERIES
    # ============================================================
    df_joined = df_joined.join(
        df_carga_agg,
        df_joined["recid"] == df_carga_agg["recid"],
        "left"
    ).drop(df_carga_agg["recid"])
    
    df_joined = df_joined.join(
        df_ajushue_agg,
        df_joined["recid"] == df_ajushue_agg["recid"],
        "left"
    ).drop(df_ajushue_agg["recid"])
    
    df_joined = df_joined.join(
        df_ajusliq_agg,
        df_joined["liqid"] == df_ajusliq_agg["liqid"],
        "left"
    ).drop(df_ajusliq_agg["liqid"])
    
    print("   âœ“ Join con agregados completado")
    
    # ============================================================
    # 3.7b AGREGAR INCREMENTOS DESDE MAQUINA_CONTADORES
    # ============================================================
    # Lógica basada en SSIS: suma de incrementos de contadores
    # filtrados por entra_en_calculo='S' y tipo E_M según reccalele
    if df_maquina_contadores is not None:
        # Agregamos los incrementos por recaudación y tipo de cálculo
        df_contadores_agg = df_maquina_contadores.filter(
            F.col("entra_en_calculo") == "S"
        ).groupBy("id_recaudacion", "E_M").agg(
            F.sum(F.col("incrementoentrada").cast("bigint")).alias("sum_incrementoentrada"),
            F.sum(F.col("incrementosalida").cast("bigint")).alias("sum_incrementosalida"),
            F.sum(F.col("incrementodiferencia").cast("bigint")).alias("sum_incrementodiferencia"),
            # Precio partida: usamos el precio_partida del contador (promedio ponderado o max)
            F.max(F.col("precio_partida")).alias("max_precio_partida")
        )
        
        # Separamos por tipo ELECTRONICO y MECANICO
        df_contadores_elec = df_contadores_agg.filter(
            F.col("E_M") == "ELECTRONICO"
        ).select(
            F.col("id_recaudacion").alias("cnt_recid_e"),
            F.col("sum_incrementoentrada").alias("cnt_incr_entrada_e"),
            F.col("sum_incrementosalida").alias("cnt_incr_salida_e"),
            F.col("sum_incrementodiferencia").alias("cnt_incr_dif_e"),  # Para pasos/partidas
            F.col("max_precio_partida").alias("cnt_precio_partida_e")
        )
        
        df_contadores_mec = df_contadores_agg.filter(
            F.col("E_M") == "MECANICO"
        ).select(
            F.col("id_recaudacion").alias("cnt_recid_m"),
            F.col("sum_incrementoentrada").alias("cnt_incr_entrada_m"),
            F.col("sum_incrementosalida").alias("cnt_incr_salida_m"),
            F.col("sum_incrementodiferencia").alias("cnt_incr_dif_m"),  # Para pasos/partidas
            F.col("max_precio_partida").alias("cnt_precio_partida_m")
        )
        
        # Join con df_joined
        df_joined = df_joined.join(
            df_contadores_elec,
            df_joined["recid"] == df_contadores_elec["cnt_recid_e"],
            "left"
        ).join(
            df_contadores_mec,
            df_joined["recid"] == df_contadores_mec["cnt_recid_m"],
            "left"
        )
        
        print("   âœ“ Join con maquina_contadores (incrementos) completado")
    else:
        # Si no hay tabla de contadores, agregamos columnas NULL
        df_joined = df_joined \
            .withColumn("cnt_incr_entrada_e", F.lit(None).cast("bigint")) \
            .withColumn("cnt_incr_salida_e", F.lit(None).cast("bigint")) \
            .withColumn("cnt_incr_dif_e", F.lit(None).cast("bigint")) \
            .withColumn("cnt_precio_partida_e", F.lit(None).cast("decimal(10,4)")) \
            .withColumn("cnt_incr_entrada_m", F.lit(None).cast("bigint")) \
            .withColumn("cnt_incr_salida_m", F.lit(None).cast("bigint")) \
            .withColumn("cnt_incr_dif_m", F.lit(None).cast("bigint")) \
            .withColumn("cnt_precio_partida_m", F.lit(None).cast("decimal(10,4)"))
        print("   âš ï¸ Incrementos calculados como NULL (tabla maquina_contadores no disponible)")
    
    # ============================================================
    # 3.8 LOOKUP OPCIONAL: dim_punto_de_venta
    # ============================================================
    if df_punto_venta is not None:
        df_pv_lookup = df_punto_venta.select(
            F.col("id_local").alias("pv_id_local"),
            F.col("id_puntoventa").alias("pv_id_puntoventa")
        ).dropDuplicates(["pv_id_local"])
        
        df_joined = df_joined.join(
            df_pv_lookup,
            F.coalesce(df_joined["locid_d"], df_joined["lkp_locid_ruta"]) == df_pv_lookup["pv_id_local"],
            "left"
        )
        print("   âœ“ Lookup dim_punto_de_venta completado")
    else:
        df_joined = df_joined.withColumn("pv_id_puntoventa", F.lit(None).cast("int"))
    
    # ============================================================
    # 3.9 LOOKUP OPCIONAL: dim_equipamiento
    # ============================================================
    if df_equipamiento is not None:
        df_eq_lookup = df_equipamiento.select(
            F.col("id_maquina").alias("eq_id_maquina"),
            F.col("terminaljuego_id").alias("eq_terminaljuego_id"),
            F.col("id_tipo_maquina").alias("eq_id_tipo_maquina"),
            F.col("numero_puestos").alias("eq_numero_puestos")
        ).dropDuplicates(["eq_id_maquina"])
        
        df_joined = df_joined.join(
            df_eq_lookup,
            F.coalesce(df_joined["maqid_d"], df_joined["lkp_maqid_ruta"]) == df_eq_lookup["eq_id_maquina"],
            "left"
        )
        print("   âœ“ Lookup dim_equipamiento completado")
    else:
        df_joined = df_joined.withColumn("eq_terminaljuego_id", F.lit(None).cast("string"))
        df_joined = df_joined.withColumn("eq_id_tipo_maquina", F.lit(None).cast("int"))
        df_joined = df_joined.withColumn("eq_numero_puestos", F.lit(None).cast("int"))
    
    # ============================================================
    # 3.10 LOOKUP OPCIONAL: gtmotivodif (motivo diferencias)
    # ============================================================
    if df_motivo_dif is not None:
        df_motdif_lookup = df_motivo_dif.select(
            F.col("modifid").alias("md_modifid"),
            F.col("modifnombre").alias("md_motivo_diferencias")
        )
        
        df_joined = df_joined.join(
            df_motdif_lookup,
            df_joined["recmotdif"] == df_motdif_lookup["md_modifid"],
            "left"
        )
        print("   âœ“ Lookup gtmotivodif completado")
    else:
        df_joined = df_joined.withColumn("md_motivo_diferencias", F.lit(None).cast("string"))
    
    print("   âœ“ Todos los JOINs completados")

except Exception as e:
    print(f"âŒ Error en transformaciones: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## Paso 3b: Mapeo Completo de Columnas

# COMMAND ----------

try:
    print("ðŸ“‹ Mapeando columnas completas...")
    
    # Mapeo completo de columnas según SSIS
    df_mapped = df_joined.select(
        # === CLAVES E IDENTIFICADORES ===
        F.col("recid").cast("bigint").alias("id_recaudacion"),
        F.col("rutid").cast("int").alias("id_ruta"),
        F.coalesce(F.col("locid_d"), F.col("lkp_locid_ruta"), F.lit(0)).cast("int").alias("id_local"),
        F.coalesce(F.col("maqid_d"), F.col("lkp_maqid_ruta"), F.lit(0)).cast("int").alias("id_maquina"),
        F.lit(None).cast("int").alias("id_hueco"),  # Se calcula después con htsitmaq
        F.col("lkp_zonid").cast("int").alias("id_zona"),
        F.col("lkp_ugeid").cast("int").alias("id_delegacion"),
        F.col("lkp_ccostid").cast("int").alias("id_centro_coste"),
        F.col("liqid").cast("int").alias("id_liquidacion"),
        F.col("monid").cast("int").alias("id_moneda"),
        F.col("pv_id_puntoventa").cast("int").alias("id_puntoventa"),
        F.col("eq_terminaljuego_id").alias("terminaljuego_id"),
        F.col("eq_id_tipo_maquina").cast("int").alias("id_tipo_maquina"),
        F.col("ugeid_d").cast("int").alias("id_contador"),  # tcoid si existe
        
        # === FECHAS ===
        F.col("recfecrec").cast("date").alias("fecha_recaudacion"),
        F.col("recfecwhe").cast("timestamp").alias("hora_recaudacion"),
        F.col("lkp_rutfecrut").cast("date").alias("fecha_ruta_prevista"),
        F.col("lkp_rutfecpre").cast("date").alias("fecha_ruta_programada"),
        F.col("lkp_liqfecliq").cast("date").alias("fecha_liquidacion"),
        F.col("lkp_liqfecval").cast("date").alias("fecha_validacion"),
        F.col("lkp_liqfecter").cast("date").alias("fecha_liquidacion_tercero"),
        F.col("lkp_liqfeccaj").cast("date").alias("fecha_caja"),
        
        # === RECAUDADORES ===
        F.col("lkp_intidteo").cast("int").alias("id_recaudador_teorico"),
        F.col("lkp_intidpre").cast("int").alias("id_recaudador_previsto"),
        F.coalesce(F.col("intidreal"), F.lit(-1)).cast("int").alias("id_recaudador_real"),
        # UDFs sf_idinternos - se dejan NULL, requieren lógica adicional
        F.lit(-1).cast("int").alias("id_jefe_explotacion_estructura"),
        F.lit(-1).cast("int").alias("id_comercial_estructura"),
        F.lit(-1).cast("int").alias("id_recaudador_estructura"),
        
        # === SOCIEDADES (UDFs sf_sociedad_maq2 - se dejan NULL) ===
        F.lit(-1).cast("int").alias("id_sociedad_facturacion"),
        F.lit(-1).cast("int").alias("id_sociedad_documental"),
        F.lit(-1).cast("int").alias("id_sociedad_propietaria"),
        
        # === MÉTRICAS RECAUDACIÓN ===
        F.col("recrecrea").cast("decimal(12,4)").alias("recaudacion_real"),
        F.col("recrecteo").cast("decimal(12,4)").alias("recaudacion_teorica"),
        F.col("recreccon").cast("decimal(12,4)").alias("recaudacion_contadores"),
        F.col("rectcaran").cast("decimal(12,4)").alias("carga_anterior"),
        F.col("recdincaj").cast("decimal(12,4)").alias("dinero_en_cajon"),
        F.col("recttsahu").cast("decimal(12,4)").alias("recaudacion_tasa"),
        
        # === CONTADORES ===
        F.col("recconcon").cast("decimal(18,2)").alias("contador_actual"),
        F.lit(None).cast("decimal(18,2)").alias("contador_anterior"),
        F.col("recaltent").cast("decimal(18,2)").alias("diferencia_contador"),
        
        # === MÉTRICAS FINANCIERAS ADICIONALES ===
        F.col("recrecrea").cast("decimal(18,2)").alias("import_bruto"),
        F.col("recrecrea").cast("decimal(18,2)").alias("import_neto"),
        # partidas = SUM(incrementodiferencia) según SSIS (no pasosentrada)
        F.when(
            F.col("reccalele") == "S",
            F.coalesce(F.col("cnt_incr_dif_e"), F.lit(0))
        ).otherwise(
            F.coalesce(F.col("cnt_incr_dif_m"), F.lit(0))
        ).cast("bigint").alias("partidas"),
        F.lit(None).cast("decimal(18,2)").alias("premios"),
        F.lit(None).cast("decimal(18,2)").alias("recargas"),
        
        # === DIFERENCIAS (htrecaudacion) ===
        F.col("recaltent").cast("decimal(12,4)").alias("diferencias_contador"),
        F.col("recfmonst").cast("decimal(12,4)").alias("diferencias_justificadas_sat"),
        F.col("recfhopst").cast("decimal(12,4)").alias("diferencias_hopper_st"),
        F.col("recfmonda").cast("decimal(12,4)").alias("diferencias_no_justificadas"),
        F.col("recmfalda").cast("decimal(12,4)").alias("diferencias_monedas_falsas"),
        F.col("recmforda").cast("decimal(12,4)").alias("diferencias_robo"),
        F.col("recranda").cast("decimal(12,4)").alias("diferencias_redondeo_acumuladas"),
        F.col("recfallda").cast("decimal(12,4)").alias("diferencias_fallos"),
        F.col("lkp_liqdifrar").cast("decimal(12,4)").alias("diferencias_redondeo_antes_reparto"),
        F.col("lkp_liqdifrdr").cast("decimal(12,4)").alias("diferencias_redondeo_despues_reparto"),
        
        # === PORCENTAJES Y GASTOS ===
        F.col("recporcint").cast("decimal(12,2)").alias("porcentaje_interconexion"),
        F.col("recgasfint").cast("decimal(12,2)").alias("gasto_interconexion"),
        F.col("reccanfija").cast("decimal(12,2)").alias("cantidad_fija"),
        F.col("recdiatran").cast("int").alias("dias_transcurridos"),
        F.col("lkp_liqporloc").cast("decimal(6,3)").alias("porcentaje_reparto_local"),
        
        # === AJUSTES HUECO (gtajushue agregados) - con COALESCE para devolver 0 en lugar de NULL ===
        F.col("rectajahu").cast("decimal(12,4)").alias("total_ajustes_hueco"),
        F.coalesce(F.col("agg_detraccion_tasa"), F.lit(0)).cast("decimal(12,4)").alias("detraccion_tasa"),
        F.coalesce(F.col("agg_ajuste_bote_local"), F.lit(0)).cast("decimal(12,4)").alias("ajuste_bote_local"),
        F.coalesce(F.col("agg_modulo_iva"), F.lit(0)).cast("decimal(12,4)").alias("modulo_iva"),
        F.coalesce(F.col("agg_ajuste_cantidad"), F.lit(0)).cast("decimal(12,4)").alias("ajuste_cantidad"),
        F.coalesce(F.col("agg_ajustes_hueco"), F.lit(0)).cast("decimal(12,4)").alias("ajustes_hueco"),
        F.coalesce(F.col("agg_gastos"), F.lit(0)).cast("decimal(12,4)").alias("gastos"),
        F.coalesce(F.col("agg_ajustes_antes_reparto"), F.lit(0)).cast("decimal(12,4)").alias("ajustes_antes_reparto"),
        F.coalesce(F.col("agg_cantidad_fija_hueco"), F.lit(0)).cast("decimal(12,4)").alias("cantidad_fija_hueco"),
        
        # === AJUSTES LIQUIDACIÓN (gtajusliq agregados) - con COALESCE para devolver 0 en lugar de NULL ===
        F.coalesce(F.col("agg_ajustes_local"), F.lit(0)).cast("decimal(12,4)").alias("ajustes_local"),
        F.coalesce(F.col("agg_ajustes_eo"), F.lit(0)).cast("decimal(12,4)").alias("ajustes_eo"),
        F.coalesce(F.col("agg_ajustes_despues_reparto_local"), F.lit(0)).cast("decimal(12,4)").alias("ajustes_despues_reparto_local"),
        F.coalesce(F.col("agg_ajustes_despues_reparto_eo"), F.lit(0)).cast("decimal(12,4)").alias("ajustes_despues_reparto_eo"),
        F.coalesce(F.col("lkp_liqtajdeo"), F.lit(0)).cast("decimal(12,4)").alias("ajustes_liq_despues_reparto_eo"),
        F.coalesce(F.col("lkp_liqtajdlo"), F.lit(0)).cast("decimal(12,4)").alias("ajustes_liq_despues_reparto_local"),
        
        # === LIQUIDACIÓN - con COALESCE para devolver 0 en lugar de NULL ===
        F.coalesce(F.col("lkp_liqtotloc"), F.lit(0)).cast("decimal(12,4)").alias("neto_local_liquidacion"),
        F.coalesce(F.col("lkp_liqtoteo"), F.lit(0)).cast("decimal(12,4)").alias("neto_eo_liquidacion"),
        F.coalesce(F.col("lkp_liqdeuda"), F.lit(0)).cast("decimal(12,4)").alias("deuda_liquidacion"),
        F.coalesce(F.col("lkp_liqcobro"), F.lit(0)).cast("decimal(12,4)").alias("cobro_liquidacion"),
        F.coalesce(F.col("lkp_liqttsliq"), F.lit(0)).cast("decimal(12,4)").alias("total_tasa_liquidacion"),
        F.coalesce(F.col("lkp_liqdiatran"), F.lit(0)).cast("int").alias("dias_transcurridos_liquidacion"),
        
        # === CARGAS (htcarga agregados) - con COALESCE para devolver 0 en lugar de NULL ===
        F.coalesce(F.col("agg_carga_eo"), F.lit(0)).cast("decimal(12,4)").alias("carga_eo"),
        F.coalesce(F.col("agg_carga_local"), F.lit(0)).cast("decimal(12,4)").alias("carga_local"),
        F.coalesce(F.col("agg_carga_tercero"), F.lit(0)).cast("decimal(12,4)").alias("carga_tercero"),
        F.coalesce(F.col("agg_carga_recaudacion"), F.lit(0)).cast("decimal(12,4)").alias("carga_recaudacion"),
        
        # === SAT/SIEBEL ===
        F.col("recmantec").cast("decimal(12,4)").alias("pasos_sat"),
        F.col("recsatidrobo").alias("id_siebel_robo"),
        F.col("recsatiddifjus").alias("id_siebel_dif_justificadas_sat"),
        F.col("recsatpaso").alias("id_siebel_pasos_sat"),
        F.col("recsatdifcon").alias("id_siebel_diferencia_contador"),
        
        # === CAMPOS PARA TRANSFORMACIONES DERIVADAS ===
        F.col("recforrec").alias("_recforrec"),
        F.col("recconhop").alias("_recconhop"),
        F.col("lkp_ruttipo").alias("_ruttipo"),
        F.col("reccalele").alias("calculo_por_contadores_electronicos"),
        F.col("recinfroj").alias("lectura_por_infrarojos"),
        F.col("agg_max_tilid_gasto").alias("_max_tilid_gasto"),
        
        # === OTROS ===
        F.col("lkp_motid").cast("int").alias("motivo_no_recaudacion"),
        F.col("md_motivo_diferencias").alias("motivo_diferencias"),
        F.lit(None).cast("string").alias("contrato_participe"),
        F.lit(None).cast("string").alias("grupo_tercero"),
        F.lit("RECAUDACION").alias("origen"),
        F.lit(0).cast("int").alias("id_nodo"),
        F.col("rectpmodcuenta").cast("int").alias("num_veces_entrado_recaudacion"),
        F.col("rectpimpcuenta").cast("int").alias("num_veces_impreso_ticket_rec"),
        
        # === SITUACIONES/LOOKUPS (NULL por ahora) ===
        F.lit(None).cast("int").alias("id_situacion_cliente"),
        F.lit(None).cast("int").alias("id_situacion_mov_maquina"),
        F.lit(None).cast("int").alias("id_situacion_titular_facturacion"),
        F.lit(None).cast("int").alias("numero_maquinas_b_local"),
        F.col("eq_numero_puestos").cast("int").alias("numero_puestos"),
        
        # === PASOS/INCREMENTOS ===
        # Lógica SSIS: si reccalele='S' usar ELECTRONICO, sino MECANICO
        F.col("pasosentrada").cast("bigint").alias("pasos"),
        F.when(
            F.col("reccalele") == "S",
            F.coalesce(F.col("cnt_incr_entrada_e"), F.lit(0))
        ).otherwise(
            F.coalesce(F.col("cnt_incr_entrada_m"), F.lit(0))
        ).cast("bigint").alias("incrementoentrada"),
        F.when(
            F.col("reccalele") == "S",
            F.coalesce(F.col("cnt_incr_salida_e"), F.lit(0))
        ).otherwise(
            F.coalesce(F.col("cnt_incr_salida_m"), F.lit(0))
        ).cast("bigint").alias("incrementosalida"),
        F.lit(None).cast("int").alias("pasos_salida_producto"),
        
        # === COMPONENTES (NULL por ahora - requieren lookup adicional) ===
        F.lit(None).cast("string").alias("componente_nuevo_reglamento_fecrec"),
        F.lit(None).cast("date").alias("fecha_inicio_componente_nuevo_reglamento_fecrec"),
        F.lit(None).cast("string").alias("componente_placa_fecrec"),
        F.lit(None).cast("date").alias("fecha_inicio_componente_placa_fecrec"),
        F.lit(None).cast("string").alias("componente_kit_fecrec"),
        F.lit(None).cast("date").alias("fecha_inicio_componente_kit_fecrec"),
        F.lit(None).cast("string").alias("componente_material_seguridad_fecrec"),
        F.lit(None).cast("date").alias("fecha_inicio_componente_material_seguridad_fecrec"),
        F.lit(None).cast("string").alias("componente_canal_regalos_fecrec"),
        F.lit(None).cast("date").alias("fecha_inicio_componente_canal_regalos_fecrec"),
        F.lit(None).cast("string").alias("componente_juego_interconexion_fecrec"),
        F.lit(None).cast("date").alias("fecha_inicio_componente_juego_interconexion_fecrec"),
        F.lit(None).cast("string").alias("componente_interconexion_fecrec"),
        F.lit(None).cast("date").alias("fecha_inicio_componente_interconexion_fecrec"),
        # precio_partida_fecrec: usar precio_partida de maquina_contadores según tipo de cálculo
        F.when(
            F.col("reccalele") == "S",
            F.col("cnt_precio_partida_e")
        ).otherwise(
            F.col("cnt_precio_partida_m")
        ).cast("decimal(5,2)").alias("precio_partida_fecrec"),
        
        # === DIMENSIONES ADICIONALES (se actualizarán post-carga) ===
        F.lit(None).cast("int").alias("id_tipo_recaudacion"),
        
        # === AUDITORÍA ===
        F.lit("SICCOD").alias("source_system"),
        F.current_timestamp().alias("fcreacion")
    )
    
    print("   âœ“ Mapeo de columnas completado")
    
except Exception as e:
    print(f"âŒ Error en mapeo de columnas: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## Paso 4: Cálculo de Métricas Derivadas

# COMMAND ----------

try:
    print("ðŸ“Š Calculando métricas derivadas...")
    
    # 4.1 Precio por partida
    df_with_precio = df_mapped.withColumn(
        "precio_partida",
        F.when(
            (F.col("partidas").isNotNull()) & (F.col("partidas") > 0),
            (F.col("import_neto") / F.col("partidas")).cast("decimal(18,4)")
        ).otherwise(F.lit(0.0).cast("decimal(18,4)"))
    )
    
    # 4.2 Días desde última recaudación (requiere Window Function)
    window_spec = Window.partitionBy("id_maquina").orderBy("fecha_recaudacion")
    
    df_with_dias = df_with_precio.withColumn(
        "fecha_recaudacion_anterior",
        F.lag("fecha_recaudacion").over(window_spec)
    ).withColumn(
        "dias_desde_ultima_recaudacion",
        F.when(
            F.col("fecha_recaudacion_anterior").isNotNull(),
            F.datediff(F.col("fecha_recaudacion"), F.col("fecha_recaudacion_anterior"))
        ).otherwise(F.lit(None).cast("int"))
    ).drop("fecha_recaudacion_anterior")
    
    print("   âœ“ precio_partida calculado")
    print("   âœ“ dias_desde_ultima_recaudacion calculado")
    
    # 4.3 Transformaciones derivadas (según lógica SSIS Derived Column)
    df_with_derivados = df_with_dias.withColumn(
        # Año de la recaudación
        "anyo", F.year(F.col("fecha_recaudacion"))
    ).withColumn(
        # Origen recaudación: M=Manual, T=PDA, V=Movil
        "origen_recaudacion",
        F.when(F.col("_recforrec") == "M", "Manual")
         .when(F.col("_recforrec") == "T", "PDA")
         .when(F.col("_recforrec") == "V", "Movil")
         .otherwise("")
    ).withColumn(
        # Arqueo: C=Con Arqueo, N=Sin Arqueo, R=Regularizado
        "arqueo",
        F.when(F.col("_recconhop") == "C", "Con Arqueo")
         .when(F.col("_recconhop") == "N", "Sin Arqueo")
         .when(F.col("_recconhop") == "R", "Regularizado")
         .otherwise("")
    ).withColumn(
        # Tipo ruta: NO=Normal, RI=Inicial, UL=Ultima
        "tipo_ruta",
        F.when(F.col("_ruttipo") == "NO", "Recaudación Normal")
         .when(F.col("_ruttipo") == "RI", "Recaudación Inicial")
         .when(F.col("_ruttipo") == "UL", "Ultima Recaudación")
         .otherwise("")
    ).withColumn(
        # Es última recaudación
        "ultima_recaudacion",
        F.when(F.col("_ruttipo") == "UL", "S").otherwise("N")
    ).withColumn(
        # Contador hopper derivado
        "contador_hopper",
        F.when(F.col("_recconhop") == "C", "Con Arqueo")
         .when(F.col("_recconhop") == "N", "Sin Arqueo")
         .otherwise("")
    ).withColumn(
        # Tipo gasto: tilid 100 = Cantidad Fija, else = Tasa
        "tipo_gasto",
        F.when(F.col("_max_tilid_gasto") == 100, "Cantidad Fija")
         .otherwise("Tasa")
    ).drop("_recforrec", "_recconhop", "_ruttipo", "_max_tilid_gasto")
    
    print("   âœ“ Derivados SSIS calculados (anyo, origen_recaudacion, arqueo, tipo_ruta, ultima_recaudacion, contador_hopper, tipo_gasto)")
    
    # 4.4 Campos post-carga (inicializar valores por defecto)
    df_final = df_with_derivados.withColumn(
        "id_metodo_apuesta", F.lit(4).cast("int")  # Valor por defecto según SSIS
    ).withColumn(
        "id_sala", F.lit(8).cast("int")  # Valor por defecto según SSIS
    ).withColumn(
        "id_tipo_sala", F.lit(2).cast("int")  # Valor por defecto según SSIS
    ).withColumn(
        "fmodificacion", F.lit(None).cast("timestamp")
    )
    
    print(f"   âœ“ DataFrame final preparado: {df_final.count():,} registros")
    
except Exception as e:
    print(f"âŒ Error calculando métricas: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## Paso 5: Carga a Delta Lake

# COMMAND ----------

# MAGIC %md
# MAGIC ### Estrategia de Carga: MERGE (Upsert)
# MAGIC 
# MAGIC Utilizamos MERGE para:
# MAGIC - **INSERT** registros nuevos
# MAGIC - **UPDATE** registros existentes si cambian los valores
# MAGIC 
# MAGIC Clave primaria: `id_recaudacion`

# COMMAND ----------

try:
    print(f"ðŸ’¾ Iniciando carga en {target_table}...")
    
    # Verificar si la tabla existe y tiene datos
    table_exists = spark.catalog.tableExists(target_table)
    
    if not table_exists:
        print("   ðŸ“ Tabla no existe. Creando con carga inicial...")
        ensure_table(spark, target_catalog, "ibm", "fct_ingreso", schema=df_final.schema)
        df_final.write \
            .format("delta") \
            .mode("append") \
            .partitionBy("fecha_recaudacion") \
            .option("mergeSchema", "true") \
            .saveAsTable(target_table)
        
        rows_written = df_final.count()
        print(f"   âœ… Carga inicial completada: {rows_written:,} registros")
        
    else:
        print("   ðŸ”„ Tabla existe. Ejecutando MERGE (Upsert)...")
        
        # Añadir columnas nuevas si no existen en la tabla
        nuevas_columnas = [
            ("componente_nuevo_reglamento_fecrec", "STRING"),
            ("fecha_inicio_componente_nuevo_reglamento_fecrec", "DATE"),
            ("componente_placa_fecrec", "STRING"),
            ("fecha_inicio_componente_placa_fecrec", "DATE"),
            ("componente_kit_fecrec", "STRING"),
            ("fecha_inicio_componente_kit_fecrec", "DATE"),
            ("componente_material_seguridad_fecrec", "STRING"),
            ("fecha_inicio_componente_material_seguridad_fecrec", "DATE"),
            ("componente_canal_regalos_fecrec", "STRING"),
            ("fecha_inicio_componente_canal_regalos_fecrec", "DATE"),
            ("componente_juego_interconexion_fecrec", "STRING"),
            ("fecha_inicio_componente_juego_interconexion_fecrec", "DATE"),
            ("componente_interconexion_fecrec", "STRING"),
            ("fecha_inicio_componente_interconexion_fecrec", "DATE"),
            ("precio_partida_fecrec", "DECIMAL(5,2)"),
        ]
        
        # Obtener columnas existentes en la tabla
        columnas_existentes = [col.name.lower() for col in spark.table(target_table).schema.fields]
        
        for col_name, col_type in nuevas_columnas:
            if col_name.lower() not in columnas_existentes:
                print(f"   âž• Añadiendo columna: {col_name}")
                spark.sql(f"ALTER TABLE {target_table} ADD COLUMN {col_name} {col_type}")
        
        delta_table = DeltaTable.forName(spark, target_table)
        
        # Definir condición de match
        merge_condition = "tgt.id_recaudacion = src.id_recaudacion"
        
        # Ejecutar MERGE
        (delta_table.alias("tgt")
            .merge(
                df_final.alias("src"),
                merge_condition
            )
            .whenMatchedUpdate(set={
                # === CLAVES E IDENTIFICADORES ===
                "id_ruta": "src.id_ruta",
                "id_local": "src.id_local",
                "id_maquina": "src.id_maquina",
                "id_hueco": "src.id_hueco",
                "id_zona": "src.id_zona",
                "id_delegacion": "src.id_delegacion",
                "id_centro_coste": "src.id_centro_coste",
                "id_liquidacion": "src.id_liquidacion",
                "id_moneda": "src.id_moneda",
                "id_puntoventa": "src.id_puntoventa",
                "terminaljuego_id": "src.terminaljuego_id",
                "id_tipo_maquina": "src.id_tipo_maquina",
                "id_contador": "src.id_contador",
                
                # === FECHAS ===
                "fecha_recaudacion": "src.fecha_recaudacion",
                "hora_recaudacion": "src.hora_recaudacion",
                "fecha_ruta_prevista": "src.fecha_ruta_prevista",
                "fecha_ruta_programada": "src.fecha_ruta_programada",
                "fecha_liquidacion": "src.fecha_liquidacion",
                "fecha_validacion": "src.fecha_validacion",
                "fecha_liquidacion_tercero": "src.fecha_liquidacion_tercero",
                "fecha_caja": "src.fecha_caja",
                
                # === RECAUDADORES ===
                "id_recaudador_teorico": "src.id_recaudador_teorico",
                "id_recaudador_previsto": "src.id_recaudador_previsto",
                "id_recaudador_real": "src.id_recaudador_real",
                "id_jefe_explotacion_estructura": "src.id_jefe_explotacion_estructura",
                "id_comercial_estructura": "src.id_comercial_estructura",
                "id_recaudador_estructura": "src.id_recaudador_estructura",
                
                # === SOCIEDADES ===
                "id_sociedad_facturacion": "src.id_sociedad_facturacion",
                "id_sociedad_documental": "src.id_sociedad_documental",
                "id_sociedad_propietaria": "src.id_sociedad_propietaria",
                
                # === MÉTRICAS RECAUDACIÓN ===
                "recaudacion_real": "src.recaudacion_real",
                "recaudacion_teorica": "src.recaudacion_teorica",
                "recaudacion_contadores": "src.recaudacion_contadores",
                "carga_anterior": "src.carga_anterior",
                "dinero_en_cajon": "src.dinero_en_cajon",
                "recaudacion_tasa": "src.recaudacion_tasa",
                
                # === CONTADORES ===
                "contador_actual": "src.contador_actual",
                "contador_anterior": "src.contador_anterior",
                "diferencia_contador": "src.diferencia_contador",
                
                # === MÉTRICAS FINANCIERAS ===
                "import_bruto": "src.import_bruto",
                "import_neto": "src.import_neto",
                "partidas": "src.partidas",
                "premios": "src.premios",
                "recargas": "src.recargas",
                
                # === DIFERENCIAS ===
                "diferencias_contador": "src.diferencias_contador",
                "diferencias_justificadas_sat": "src.diferencias_justificadas_sat",
                "diferencias_hopper_st": "src.diferencias_hopper_st",
                "diferencias_no_justificadas": "src.diferencias_no_justificadas",
                "diferencias_monedas_falsas": "src.diferencias_monedas_falsas",
                "diferencias_robo": "src.diferencias_robo",
                "diferencias_redondeo_acumuladas": "src.diferencias_redondeo_acumuladas",
                "diferencias_fallos": "src.diferencias_fallos",
                "diferencias_redondeo_antes_reparto": "src.diferencias_redondeo_antes_reparto",
                "diferencias_redondeo_despues_reparto": "src.diferencias_redondeo_despues_reparto",
                
                # === PORCENTAJES Y GASTOS ===
                "porcentaje_interconexion": "src.porcentaje_interconexion",
                "gasto_interconexion": "src.gasto_interconexion",
                "cantidad_fija": "src.cantidad_fija",
                "dias_transcurridos": "src.dias_transcurridos",
                "porcentaje_reparto_local": "src.porcentaje_reparto_local",
                
                # === AJUSTES HUECO ===
                "total_ajustes_hueco": "src.total_ajustes_hueco",
                "detraccion_tasa": "src.detraccion_tasa",
                "ajuste_bote_local": "src.ajuste_bote_local",
                "modulo_iva": "src.modulo_iva",
                "ajuste_cantidad": "src.ajuste_cantidad",
                "ajustes_hueco": "src.ajustes_hueco",
                "gastos": "src.gastos",
                "ajustes_antes_reparto": "src.ajustes_antes_reparto",
                "cantidad_fija_hueco": "src.cantidad_fija_hueco",
                
                # === AJUSTES LIQUIDACIÓN ===
                "ajustes_local": "src.ajustes_local",
                "ajustes_eo": "src.ajustes_eo",
                "ajustes_despues_reparto_local": "src.ajustes_despues_reparto_local",
                "ajustes_despues_reparto_eo": "src.ajustes_despues_reparto_eo",
                "ajustes_liq_despues_reparto_eo": "src.ajustes_liq_despues_reparto_eo",
                "ajustes_liq_despues_reparto_local": "src.ajustes_liq_despues_reparto_local",
                
                # === LIQUIDACIÓN ===
                "neto_local_liquidacion": "src.neto_local_liquidacion",
                "neto_eo_liquidacion": "src.neto_eo_liquidacion",
                "deuda_liquidacion": "src.deuda_liquidacion",
                "cobro_liquidacion": "src.cobro_liquidacion",
                "total_tasa_liquidacion": "src.total_tasa_liquidacion",
                "dias_transcurridos_liquidacion": "src.dias_transcurridos_liquidacion",
                
                # === CARGAS ===
                "carga_eo": "src.carga_eo",
                "carga_local": "src.carga_local",
                "carga_tercero": "src.carga_tercero",
                "carga_recaudacion": "src.carga_recaudacion",
                
                # === SAT/SIEBEL ===
                "pasos_sat": "src.pasos_sat",
                "id_siebel_robo": "src.id_siebel_robo",
                "id_siebel_dif_justificadas_sat": "src.id_siebel_dif_justificadas_sat",
                "id_siebel_pasos_sat": "src.id_siebel_pasos_sat",
                "id_siebel_diferencia_contador": "src.id_siebel_diferencia_contador",
                
                # === CAMPOS DERIVADOS ===
                "anyo": "src.anyo",
                "origen_recaudacion": "src.origen_recaudacion",
                "arqueo": "src.arqueo",
                "tipo_ruta": "src.tipo_ruta",
                "ultima_recaudacion": "src.ultima_recaudacion",
                "calculo_por_contadores_electronicos": "src.calculo_por_contadores_electronicos",
                "lectura_por_infrarojos": "src.lectura_por_infrarojos",
                "contador_hopper": "src.contador_hopper",
                "tipo_gasto": "src.tipo_gasto",
                
                # === OTROS ===
                "motivo_no_recaudacion": "src.motivo_no_recaudacion",
                "motivo_diferencias": "src.motivo_diferencias",
                "contrato_participe": "src.contrato_participe",
                "grupo_tercero": "src.grupo_tercero",
                "origen": "src.origen",
                "id_nodo": "src.id_nodo",
                "num_veces_entrado_recaudacion": "src.num_veces_entrado_recaudacion",
                "num_veces_impreso_ticket_rec": "src.num_veces_impreso_ticket_rec",
                
                # === SITUACIONES ===
                "id_situacion_cliente": "src.id_situacion_cliente",
                "id_situacion_mov_maquina": "src.id_situacion_mov_maquina",
                "id_situacion_titular_facturacion": "src.id_situacion_titular_facturacion",
                "numero_maquinas_b_local": "src.numero_maquinas_b_local",
                "numero_puestos": "src.numero_puestos",
                
                # === PASOS ===
                "pasos": "src.pasos",
                "incrementoentrada": "src.incrementoentrada",
                "incrementosalida": "src.incrementosalida",
                "pasos_salida_producto": "src.pasos_salida_producto",
                
                # === COMPONENTES ===
                "componente_nuevo_reglamento_fecrec": "src.componente_nuevo_reglamento_fecrec",
                "fecha_inicio_componente_nuevo_reglamento_fecrec": "src.fecha_inicio_componente_nuevo_reglamento_fecrec",
                "componente_placa_fecrec": "src.componente_placa_fecrec",
                "fecha_inicio_componente_placa_fecrec": "src.fecha_inicio_componente_placa_fecrec",
                "componente_kit_fecrec": "src.componente_kit_fecrec",
                "fecha_inicio_componente_kit_fecrec": "src.fecha_inicio_componente_kit_fecrec",
                "componente_material_seguridad_fecrec": "src.componente_material_seguridad_fecrec",
                "fecha_inicio_componente_material_seguridad_fecrec": "src.fecha_inicio_componente_material_seguridad_fecrec",
                "componente_canal_regalos_fecrec": "src.componente_canal_regalos_fecrec",
                "fecha_inicio_componente_canal_regalos_fecrec": "src.fecha_inicio_componente_canal_regalos_fecrec",
                "componente_juego_interconexion_fecrec": "src.componente_juego_interconexion_fecrec",
                "fecha_inicio_componente_juego_interconexion_fecrec": "src.fecha_inicio_componente_juego_interconexion_fecrec",
                "componente_interconexion_fecrec": "src.componente_interconexion_fecrec",
                "fecha_inicio_componente_interconexion_fecrec": "src.fecha_inicio_componente_interconexion_fecrec",
                "precio_partida_fecrec": "src.precio_partida_fecrec",
                
                # === CALCULADOS ===
                "precio_partida": "src.precio_partida",
                "dias_desde_ultima_recaudacion": "src.dias_desde_ultima_recaudacion",
                
                # === DIMENSIONES ADICIONALES ===
                "id_tipo_recaudacion": "src.id_tipo_recaudacion",
                "id_metodo_apuesta": "src.id_metodo_apuesta",
                "id_sala": "src.id_sala",
                "id_tipo_sala": "src.id_tipo_sala",
                
                # === AUDITORÍA ===
                "source_system": "src.source_system",
                "fmodificacion": "current_timestamp()"
            })
            .whenNotMatchedInsertAll()
            .execute()
        )
        
        print(f"   âœ… MERGE completado exitosamente")

except Exception as e:
    print(f"âŒ Error en carga: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## Paso 6: Validaciones de Calidad

# COMMAND ----------

print("\nðŸ” Ejecutando validaciones de calidad...")

# 6.1 Conteo total
total_records = spark.table(target_table).count()
print(f"ðŸ“Š Total registros en {target_table}: {total_records:,}")

# 6.2 Distribución por año
print("\nðŸ“Š Distribución por año:")
spark.sql(f"""
    SELECT YEAR(fecha_recaudacion) as anyo, COUNT(*) as registros
    FROM {target_table}
    GROUP BY YEAR(fecha_recaudacion)
    ORDER BY anyo DESC
    LIMIT 10
""").show()

# COMMAND ----------

# 6.3 Duplicados en PK
print("\nðŸ”Ž Verificando duplicados en PK (id_recaudacion)...")
duplicados = spark.sql(f"""
    SELECT id_recaudacion, COUNT(*) as count
    FROM {target_table}
    GROUP BY id_recaudacion
    HAVING COUNT(*) > 1
""")
dup_count = duplicados.count()
print(f"{'âœ…' if dup_count == 0 else 'âŒ'} Duplicados encontrados: {dup_count}")

if dup_count > 0:
    print("âš ï¸ Detalle de duplicados:")
    display(duplicados.limit(10))

# COMMAND ----------

# 6.4 Nulos en campos clave
print("\nðŸ”Ž Verificando nulos en campos clave...")

nulls_check = spark.sql(f"""
    SELECT 
        SUM(CASE WHEN id_recaudacion IS NULL THEN 1 ELSE 0 END) as null_id_recaudacion,
        SUM(CASE WHEN id_maquina IS NULL THEN 1 ELSE 0 END) as null_id_maquina,
        SUM(CASE WHEN fecha_recaudacion IS NULL THEN 1 ELSE 0 END) as null_fecha,
        SUM(CASE WHEN import_neto IS NULL THEN 1 ELSE 0 END) as null_import_neto
    FROM {target_table}
""")

nulls_result = nulls_check.first()
print(f"{'âœ…' if nulls_result['null_id_recaudacion'] == 0 else 'âŒ'} Nulos en id_recaudacion: {nulls_result['null_id_recaudacion']}")
print(f"{'âœ…' if nulls_result['null_id_maquina'] == 0 else 'âŒ'} Nulos en id_maquina: {nulls_result['null_id_maquina']}")
print(f"{'âœ…' if nulls_result['null_fecha'] == 0 else 'âŒ'} Nulos en fecha_recaudacion: {nulls_result['null_fecha']}")
print(f"{'âœ…' if nulls_result['null_import_neto'] == 0 else 'âŒ'} Nulos en import_neto: {nulls_result['null_import_neto']}")

# COMMAND ----------

# 6.5 Estadísticas generales
print("\nðŸ“ˆ Estadísticas generales:")

stats = spark.sql(f"""
    SELECT 
        COUNT(DISTINCT id_maquina) as maquinas_unicas,
        COUNT(DISTINCT id_local) as locales_unicos,
        SUM(import_bruto) as total_import_bruto,
        SUM(import_neto) as total_import_neto,
        SUM(partidas) as total_partidas,
        AVG(precio_partida) as avg_precio_partida,
        MIN(fecha_recaudacion) as fecha_min,
        MAX(fecha_recaudacion) as fecha_max
    FROM {target_table}
""")

display(stats)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Paso 7: Optimización (Opcional)

# COMMAND ----------

# Optimizar tabla si hay muchos archivos pequeños
print("ðŸ”§ Ejecutando OPTIMIZE...")

try:
    spark.sql(f"OPTIMIZE {target_table}")
    print("âœ… OPTIMIZE completado")
except Exception as e:
    print(f"âš ï¸ OPTIMIZE falló (puede ser normal en tablas pequeñas): {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Resumen de Ejecución

# COMMAND ----------

print("=" * 60)
print("ðŸ“‹ RESUMEN DE EJECUCIÓN - fct_ingreso")
print("=" * 60)
print(f"   Modo:               CARGA COMPLETA")
print(f"   Total en tabla:     {total_records:,}")
print(f"   Duplicados PK:      {dup_count}")
print(f"   Tabla destino:      {target_table}")
print("=" * 60)
print(f"âœ… Proceso completado: {datetime.now()}")



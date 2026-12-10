# Databricks notebook source
# MAGIC %md
# MAGIC # 🔧 Utilidades Delta
# MAGIC 
# MAGIC Este notebook contiene funciones genéricas para escritura de tablas Delta con auditoría.

# COMMAND ----------

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import current_timestamp, lit
from delta.tables import DeltaTable
from datetime import datetime

# COMMAND ----------

def write_delta_table(
    df: DataFrame,
    target_table: str,
    write_mode: str = "append",
    primary_keys: list = None,
    partition_by: str = None,
    audit_table: str = None
):
    """
    Escribe un DataFrame en una tabla Delta con soporte para diferentes modos.
    
    Parámetros:
    -----------
    df : DataFrame
        DataFrame a escribir
    target_table : str
        Nombre completo de la tabla destino (catalog.schema.table)
    write_mode : str
        Modo de escritura: 'append', 'overwrite' o 'merge'
    primary_keys : list
        Lista de columnas clave primaria (requerido para merge)
    partition_by : str
        Columna para particionar (opcional)
    audit_table : str
        Tabla de auditoría para logging (opcional)
    """
    spark = SparkSession.builder.getOrCreate()
    
    # Logging inicial
    if audit_table:
        _log_to_audit(audit_table, target_table, "INICIO", write_mode, "Inicio de escritura")
    
    try:
        if write_mode == "merge":
            if not primary_keys:
                raise ValueError("primary_keys es requerido para el modo 'merge'")
            
            # Verificar si la tabla existe
            if spark.catalog.tableExists(target_table):
                delta_table = DeltaTable.forName(spark, target_table)
                
                # Construir condición de merge
                merge_condition = " AND ".join([f"target.{pk} = source.{pk}" for pk in primary_keys])
                
                # Ejecutar merge
                (
                    delta_table.alias("target")
                    .merge(df.alias("source"), merge_condition)
                    .whenMatchedUpdateAll()
                    .whenNotMatchedInsertAll()
                    .execute()
                )
                
                if audit_table:
                    _log_to_audit(audit_table, target_table, "MERGE", write_mode, "Merge completado exitosamente")
            else:
                # Si la tabla no existe, crear con los datos
                if partition_by:
                    df.write.format("delta").mode("overwrite").partitionBy(partition_by).saveAsTable(target_table)
                else:
                    df.write.format("delta").mode("overwrite").saveAsTable(target_table)
                
                if audit_table:
                    _log_to_audit(audit_table, target_table, "CREACION", write_mode, "Tabla creada con carga inicial")
        
        elif write_mode in ["append", "overwrite"]:
            if partition_by:
                df.write.format("delta").mode(write_mode).partitionBy(partition_by).saveAsTable(target_table)
            else:
                df.write.format("delta").mode(write_mode).saveAsTable(target_table)
            
            if audit_table:
                _log_to_audit(audit_table, target_table, "ESCRITURA", write_mode, f"Escritura en modo {write_mode} completada")
        
        else:
            raise ValueError(f"Modo de escritura no soportado: {write_mode}")
        
        print(f"✅ Escritura completada en {target_table} (modo: {write_mode})")
        
    except Exception as e:
        if audit_table:
            _log_to_audit(audit_table, target_table, "ERROR", write_mode, f"Error: {str(e)}")
        print(f"❌ Error escribiendo en {target_table}: {str(e)}")
        raise


def _log_to_audit(audit_table: str, target_table: str, event_type: str, write_mode: str, message: str):
    """
    Función interna para escribir logs de auditoría.
    """
    spark = SparkSession.builder.getOrCreate()
    
    try:
        log_data = [
            (
                datetime.now(),
                target_table,
                event_type,
                write_mode,
                message,
                "silver_utils"
            )
        ]
        
        log_df = spark.createDataFrame(
            log_data,
            ["timestamp", "target_table", "event_type", "write_mode", "message", "source"]
        )
        
        # Escribir log (append siempre)
        log_df.write.format("delta").mode("append").saveAsTable(audit_table)
        
    except Exception as e:
        print(f"⚠️ No se pudo escribir en la tabla de auditoría: {str(e)}")

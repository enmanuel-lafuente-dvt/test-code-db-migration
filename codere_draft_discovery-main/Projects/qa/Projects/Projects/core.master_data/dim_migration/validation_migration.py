# Databricks notebook source

from pyspark.sql.functions import col, when, sum as _sum

def run_validation(spark, log, df_source, dst_full, lst_key, column_mapping):
    try:
        log.info("=== POST-MIGRATION VALIDATION ===")

        df_target = spark.table(dst_full)
        count_source = df_source.count()
        count_target = df_target.count()
        log.info(f"Records in source (LHF): {count_source}")
        log.info(f"Records in target ({dst_full}): {count_target}")

        # Excluir campos con 'hash' en el nombre (src o dst)
        columns_to_compare = {
            src: dst for src, (dst, _) in column_mapping.items()
            if 'hash' not in src.lower() and 'hash' not in dst.lower()
        }

        # --- VALIDACION 1: Comparacion completa de todos los registros ---
        log.info("--- Comparacion completa origen vs destino ---")

        # Construir df_source mapeado con nombres de columna destino
        src_select = []
        for src_col, (dst_col, dtype) in column_mapping.items():
            src_select.append(col(src_col).cast(dtype).alias(dst_col))
        df_src_mapped = df_source.select(src_select)

        # Join origen mapeado vs destino por merge keys
        join_conds = [
            df_src_mapped[k].eqNullSafe(df_target[k])
            for k in lst_key
        ]
        df_joined = df_src_mapped.alias("src").join(
            df_target.alias("tgt"), join_conds, "inner"
        )

        total_joined = df_joined.count()
        log.info(f"Filas comparadas (match por merge keys): {total_joined}")

        # Comparar columna a columna
        mismatch_exprs = []
        for src_col, dst_col in columns_to_compare.items():
            mismatch_exprs.append(
                _sum(when(
                    col(f"src.{dst_col}").eqNullSafe(col(f"tgt.{dst_col}")), 0
                ).otherwise(1)).alias(f"mismatch_{dst_col}")
            )

        mismatch_row = df_joined.agg(*mismatch_exprs).collect()[0]
        mismatches = {}
        for src_col, dst_col in columns_to_compare.items():
            val = mismatch_row[f"mismatch_{dst_col}"]
            if val and val > 0:
                mismatches[dst_col] = val

        if mismatches:
            log.warning(f"Columnas con discrepancias ({len(mismatches)}):")
            for col_name, cnt in sorted(mismatches.items(), key=lambda x: -x[1]):
                log.warning(f"  {col_name}: {cnt} discrepancias")
        else:
            log.info("Todas las columnas comparadas coinciden perfectamente")

        # Filas en source no encontradas en target
        src_not_in_tgt = df_src_mapped.join(
            df_target, join_conds, "left_anti"
        ).count()
        if src_not_in_tgt > 0:
            log.warning(f"Filas en source NO insertadas en target: {src_not_in_tgt}")
        else:
            log.info("Filas en source no insertadas: 0")

        # Filas en target sin correspondencia en source (huerfanas)
        tgt_not_in_src = df_target.join(
            df_src_mapped, join_conds, "left_anti"
        ).count()
        if tgt_not_in_src > 0:
            log.info(f"Filas en target sin origen (pre-existentes o huerfanas): {tgt_not_in_src}")
        else:
            log.info("Filas en target sin origen: 0")

        # --- VALIDACION 2: Duplicados en merge keys ---
        log.info("--- Validacion de duplicados en merge keys ---")
        dupes = df_target.groupBy(lst_key).count().filter("count > 1")
        dupes_count = dupes.count()
        if dupes_count > 0:
            log.warning(f"Se encontraron {dupes_count} duplicados en merge keys {lst_key}")
            display(dupes.limit(10))
        else:
            log.info("No hay duplicados en merge keys")

        # --- VALIDACION 3: Nulos por columna ---
        log.info("--- Validacion de nulos por columna ---")
        for column in df_target.columns:
            null_count = df_target.filter(col(column).isNull()).count()
            pct = round(null_count / count_target * 100, 2) if count_target > 0 else 0
            if null_count > 0:
                log.info(f"  WARNING {column}: {null_count}/{count_target} nulos ({pct}%)")
            else:
                log.info(f"  OK {column}: 0 nulos")

        log.info("=== VALIDATION COMPLETED ===")

    except Exception as e:
        log.error(f"ERROR in validation: {e}")
        raise e

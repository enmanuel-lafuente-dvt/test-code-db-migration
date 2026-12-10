# Databricks notebook source
import os
import subprocess

# COMMAND ----------

project_path = "/Workspace/Users/gonzalo.perales@codere.com/core.library"
volume_dest = "/Volumes/dv_resources/default/lib/"
dist_path = f"{project_path}/dist"

# COMMAND ----------

env = os.environ.copy()
env["PACKAGE_VERSION"] = "0.0.10"
subprocess.run(["python", "setup.py", "bdist_wheel"], cwd=project_path, env=env)

# COMMAND ----------

whl_files = os.listdir(dist_path)

# COMMAND ----------

whl_files

# COMMAND ----------

dist_path

# COMMAND ----------

whl_files

# COMMAND ----------

# Rutas
for whl_file in whl_files:
    src_path = f"file:{dist_path}/{whl_file}"
    dst_path = f"{volume_dest}{whl_file}"

    # Obtener archivos existentes
    existing_files = [f.name for f in dbutils.fs.ls(volume_dest)]

    if whl_file in existing_files:
        print(f"Versión ya existe en el volumen, no se sobrescribe: {whl_file}")
    else:
        dbutils.fs.cp(src_path, dst_path)
        print(f"Copiado: {dst_path}")



# COMMAND ----------



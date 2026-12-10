#!/bin/bash

# Validate ENV variable is set
case "${ENV}" in
  dv|qa|pr) ;;
  *)
  echo "Error: ENV must be dv, qa or pr" >&2
  exit 1
  ;;
esac

# Variables de entorno proporcionadas por Databricks
CLUSTER_ID=${DB_CLUSTER_ID:-unknown_cluster}
# Directorio base de logs
LOG_DIR="/Volumes/${ENV}_resources/default/logs/init_cluster"
LOGFILE="${LOG_DIR}/init_${CLUSTER_ID}_$(date +%Y%m%d_%H%M%S).log"
TIMESTAMP=$(date +%Y%m%d_%H%M%S)
CLEANUP_MARK="$LOG_DIR/.cleanup_done"
TTL_MINUTES=7200  # 5 días = 24 horas = 7200 minutos
LOCK_FILE="$LOG_DIR/.cleanup_lock"

# Crear el directorio si no existe (por si acaso)
mkdir -p "$LOG_DIR"

# Redirigir stdout y stderr globalmente
exec >> "$LOGFILE" 2>&1

# Inicio del log
echo "================================================================="
echo "[INFO:] $(date '+%Y-%m-%d %H:%M:%S')- Init script started"
echo "[INFO:] Cluster ID: $CLUSTER_ID"
echo "[INFO:] Hostname: $(hostname)"
echo "================================================================="

VOLUME_LIB_PATH="/Volumes/${ENV}_resources/default/lib"

# Verificar que el directorio del Volume es accesible
if [ ! -d "$VOLUME_LIB_PATH" ]; then
  echo "[ERROR] [$(date '+%Y-%m-%d %H:%M:%S')] Volume path not accessible: $VOLUME_LIB_PATH"
  exit 1
fi

# Instalar todos los paquetes offline desde el Volume (sin acceso a internet)
echo "[INFO:] $(date '+%Y-%m-%d %H:%M:%S') - Installing packages from Volume (offline)..."
pip install \
  --no-index \
  --find-links "$VOLUME_LIB_PATH" \
  core_library \
  pyspark \
  pandas \
  numpy \
  python-dateutil \
  six \
  tzdata \
  py4j

PIP_EXIT=$?
if [ $PIP_EXIT -ne 0 ]; then
  echo "[ERROR] [$(date '+%Y-%m-%d %H:%M:%S')] pip install failed with exit code $PIP_EXIT"
  exit 1
fi

# Install DBX_LIBRARY
install_local_package() {
  # Installs a package + all its dependencies from a local folder containing ALL .whl files.
  # This avoids using an index (e.g. PyPI entirely by using --no-index --find-links.
  # The folder must contain the main package .whl and ALL its dependency .whl files.
  #
  # Usage: install_local_package <package_name> <env>
  local package_name="$1"
  local env="$2"
  local volume_lib_path
  local latest_package_folder
  local latest_package_version
  local latest_package_wheel_name

  case "${env}" in
    dv|qa|pr) ;;
    *)
    echo "Error: env must be dv, qa or pr" >&2
    return 1
    ;;
  esac

  volume_lib_path="/Volumes/${env}_resources/default/lib"

  if [ -z "$package_name" ]; then
    echo "[ERROR] Package name is required"
    return 1
  fi

  latest_package_folder=$(find "${volume_lib_path}" -maxdepth 1 -type d -name "${package_name}*" | sort -V | tail -n 1)
  if [ -z "$latest_package_folder" ]; then
    echo "[ERROR] ${package_name} not found in $volume_lib_path"
    return 1
  fi

  latest_package_version=$(basename "$latest_package_folder" | sed "s/^${package_name}-//")
  latest_package_wheel_name="${package_name}-${latest_package_version}-py3-none-any.whl"

  pip install \
    --no-index \
    --find-links="${latest_package_folder}" \
    "${latest_package_folder}/${latest_package_wheel_name}"
}
install_local_package "dbx_library" "${ENV}"
# ----

echo "[INFO:] $(date '+%Y-%m-%d %H:%M:%S') - All packages installed successfully"
echo "================================================================="

# Instalar el driver JDBC de MySQL para Spark
MYSQL_JAR="mysql-connector-j-8.0.33.jar"
MYSQL_JAR_SRC="$VOLUME_LIB_PATH/$MYSQL_JAR"
MYSQL_JAR_DST="/databricks/jars/$MYSQL_JAR"

echo "[INFO:] $(date '+%Y-%m-%d %H:%M:%S') - Installing MySQL JDBC driver..."

if [ ! -f "$MYSQL_JAR_SRC" ]; then
  echo "[ERROR] [$(date '+%Y-%m-%d %H:%M:%S')] MySQL JAR not found at: $MYSQL_JAR_SRC"
  exit 1
fi

cp "$MYSQL_JAR_SRC" "$MYSQL_JAR_DST"
CP_EXIT=$?
if [ $CP_EXIT -ne 0 ]; then
  echo "[ERROR] [$(date '+%Y-%m-%d %H:%M:%S')] Failed to copy MySQL JAR, exit code $CP_EXIT"
  exit 1
fi

echo "[INFO:] $(date '+%Y-%m-%d %H:%M:%S') - MySQL JDBC driver installed successfully: $MYSQL_JAR_DST"
echo "================================================================="


# SOLO limpiar logs si aún no se ha hecho
# ¿Debe ejecutarse la limpieza?
CLEANUP_NEEDED=true
if [[ -f "$CLEANUP_MARK" ]]; then
  # Verificar si el archivo es reciente
  LAST_MODIFIED_MINUTES_AGO=$(( ( $(date +%s) - $(stat -c %Y "$CLEANUP_MARK") ) / 60 ))
  echo "[INFO:] .cleanup_done found, last modified $LAST_MODIFIED_MINUTES_AGO minutes ago"

  if (( LAST_MODIFIED_MINUTES_AGO < TTL_MINUTES )); then
    CLEANUP_NEEDED=false
    echo "[INFO:] Cleanup recently performed. Skipping."
  fi
fi
if ( set -o noclobber; echo "$HOSTNAME" > "$LOCK_FILE" ) 2> /dev/null; then
  echo "[INFO] Lock acquired, performing cleanup"
  if [[ "$CLEANUP_NEEDED" = true ]]; then
    echo "[INFO:] Performing log cleanup..."

    OLD_FILES=$(find "$LOG_DIR" -name "init_*.log" -type f -mmin +$TTL_MINUTES)

    if [[ -n "$OLD_FILES" ]]; then
      echo "$OLD_FILES" | while read -r FILE; do
        echo "[INFO:] Deleting $FILE"
        rm -f "$FILE"
      done
      echo "[INFO:] Cleanup completed at $(date)"
    else
      echo "[INFO:] No old log files found to delete."
    fi

    echo "$HOSTNAME cleaned at $TIMESTAMP" > "$CLEANUP_MARK"
  fi
  rm -f "$LOCK_FILE"
else
  echo "[INFO] Another cluster is performing cleanup. Skipping."
fi

# Fin
echo "[INFO:] $(date '+%Y-%m-%d %H:%M:%S') - Init script finished successfully"
exit 0

#!/bin/bash
set -e

CLUSTER_ID=${DB_CLUSTER_ID:-unknown_cluster}

# IMPORTANTE: usar /dbfs/Volumes en init scripts
LOG_DIR="/dbfs/Volumes/dv_resources/default/logs/init_cluster"
LOGFILE="${LOG_DIR}/init_${CLUSTER_ID}_$(date +%Y%m%d_%H%M%S).log"
TIMESTAMP=$(date +%Y%m%d_%H%M%S)
CLEANUP_MARK="$LOG_DIR/.cleanup_done"
TTL_MINUTES=7200  # 5 días = 7200 minutos
LOCK_FILE="$LOG_DIR/.cleanup_lock"

mkdir -p "$LOG_DIR"
exec >> "$LOGFILE" 2>&1

echo "================================================================="
echo "[INFO:] $(date '+%Y-%m-%d %H:%M:%S')- Init script started"
echo "[INFO:] Cluster ID: $CLUSTER_ID"
echo "[INFO:] Hostname: $(hostname)"
echo "================================================================="

VOLUME_LIB_PATH="/dbfs/Volumes/dv_resources/default/lib"
LATEST_WHL=$(ls -1 "${VOLUME_LIB_PATH}"/core_library-*.whl 2>/dev/null | sort -V | tail -n 1)

if [ -z "$LATEST_WHL" ]; then
  echo "[ERROR] [$(date '+%Y-%m-%d %H:%M:%S')] No core_library .whl files found in $VOLUME_LIB_PATH"
  exit 1
fi

echo "[INFO:] INSTALLING LATEST core_library: $LATEST_WHL"
pip install "$LATEST_WHL"
echo "================================================================="

CLEANUP_NEEDED=true
if [[ -f "$CLEANUP_MARK" ]]; then
  LAST_MODIFIED_MINUTES_AGO=$(( ( $(date +%s) - $(stat -c %Y "$CLEANUP_MARK") ) / 60 ))
  echo "[INFO:] .cleanup_done found, last modified $LAST_MODIFIED_MINUTES_AGO minutes ago"

  if (( LAST_MODIFIED_MINUTES_AGO < TTL_MINUTES )); then
    CLEANUP_NEEDED=false
    echo "[INFO:] Cleanup recently performed. Skipping."
  fi
fi

if ( set -o noclobber; echo "$HOSTNAME" > "$LOCK_FILE" ) 2>/dev/null; then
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

echo "[INFO:] $(date '+%Y-%m-%d %H:%M:%S') - Init script finished successfully"
exit 0

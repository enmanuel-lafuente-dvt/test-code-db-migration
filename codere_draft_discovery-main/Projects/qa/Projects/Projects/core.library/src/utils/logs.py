import logging
import os
import sys
import datetime
import pytz
import uuid


class AzureDatabricksLogHandler(logging.Handler):
    def __init__(self, dbutils, base_path, date_path, log_file_name, save):
        super().__init__()
        self.dbutils = dbutils
        self.base_path = base_path
        self.date_path = date_path
        self.log_file_name = log_file_name
        self.save = save
        self.buffer = []

        # Usamos un ID único para evitar conflictos entre notebooks
        self.unique_id = str(uuid.uuid4())[:8]
        self.full_dir_path = f"{self.base_path}/{self.date_path}"
        self.full_path = f"{self.full_dir_path}/part-{self.unique_id}.log"

        self.ensure_path_exists()

    def ensure_path_exists(self):
        self.dbutils.fs.mkdirs(self.full_dir_path)

    def emit(self, record):
        if self.save:
            msg = self.format(record)
            self.buffer.append(msg + '\n')

    def flush(self):
        if self.buffer:
            try:
                self.dbutils.fs.put(self.full_path, ''.join(self.buffer), True)
                self.buffer.clear()
            except Exception as e:
                print(f"Error flushing logs to {self.full_path}: {e}")


class Formatter(logging.Formatter):
    def converter(self, timestamp):
        tzinfo = pytz.timezone('Europe/Madrid')
        return datetime.datetime.now(tzinfo)

    def formatTime(self, record, datefmt=None):
        dt = self.converter(record.created)
        return dt.strftime(datefmt) if datefmt else dt.isoformat()


class Log():
    def __init__(self, env, dbutils, base_path, date_path, log_file_name, stdout=False, save=False):
        self.dbutils = dbutils
        self.logger = logging.getLogger(log_file_name)
        self.logger.propagate = False

        if env is None:
            raise EnvironmentError("Environment variable 'ENV' not set. Logging cannot be configured.")

        self.save = env in ['dv', 'pro']

        self.handler = AzureDatabricksLogHandler(self.dbutils, base_path, date_path, log_file_name, self.save)
        self.formatter = Formatter('%(levelname)s ; %(asctime)s ; %(message)s', datefmt='%d-%m-%Y-%H:%M:%S')
        self.handler.setFormatter(self.formatter)

        already_attached = any(
            isinstance(h, AzureDatabricksLogHandler) and h.full_path == self.handler.full_path
            for h in self.logger.handlers
        )
        if not already_attached:
            self.logger.addHandler(self.handler)

        if stdout:
            already_has_stdout = any(isinstance(h, logging.StreamHandler) for h in self.logger.handlers)
            if not already_has_stdout:
                stream_handler = logging.StreamHandler(sys.stdout)
                stream_handler.setFormatter(self.formatter)
                self.logger.addHandler(stream_handler)

        self.logger.setLevel(logging.DEBUG)

    def debug(self, text): self.logger.debug(text)
    def info(self, text): self.logger.info(text)
    def warning(self, text): self.logger.warning(text)

    def error(self, text):
        self.logger.error(text.replace("\n", ""))
        self.close()

    def add_module_log(self, module_name):
        logging.getLogger(module_name).setLevel(logging.INFO)
        logging.getLogger(module_name).addHandler(self.handler)

    def close(self):
        self.handler.flush()

    def merge_logs(self):
        try:
            files = self.dbutils.fs.ls(self.handler.full_dir_path)
            part_files = sorted([
                f.path for f in files if f.name.startswith("part-") and f.name.endswith(".log")
            ])
            merged_lines = []
            for part in part_files:
                # Puedes aumentar este valor si sabes que tus logs son más largos
                lines = self.dbutils.fs.head(part, 1048576)  # 1MB máx por archivo
                merged_lines.append(lines.strip())

            # Usamos el mismo nombre de archivo que se pasó al inicializar el log
            final_path = f"{self.handler.full_dir_path}/{self.handler.log_file_name}.log"
            self.dbutils.fs.put(final_path, '\n'.join(merged_lines), True)
            self.info(f"Merged {len(part_files)} logs into {final_path}")

            # Eliminar los archivos `part-*` después del merge
            for part in part_files:
                self.dbutils.fs.rm(part)
            self.info(f"Deleted part files: {len(part_files)}")

        except Exception as e:
            self.error(f"Error during merge_logs(): {str(e)}")


# Databricks notebook source
# MAGIC %md
# MAGIC # ⚙️ Configuración de Entorno
# MAGIC 
# MAGIC Este notebook define la configuración de catálogos y esquemas para el proyecto BetSlots Systems.

# COMMAND ----------

class Config:
    """Configuración de catálogos para el proyecto BetSlots Systems"""
    
    def __init__(self):
        # Catálogos
        self.bronze_catalog = "dv_bronze_betslots_systems"
        self.silver_catalog = "dv_silver_betslots_systems"
        self.gold_catalog = "dv_gold_betslots_systems"
        
        # Esquemas principales
        self.main_schema = "betslots"
        self.config_schema = "config"
        
    def get_bronze_table(self, table_name: str) -> str:
        """Retorna el nombre completo de una tabla en Bronze"""
        return f"{self.bronze_catalog}.{self.main_schema}.{table_name}"
    
    def get_silver_table(self, table_name: str) -> str:
        """Retorna el nombre completo de una tabla en Silver"""
        return f"{self.silver_catalog}.{self.main_schema}.{table_name}"
    
    def get_gold_table(self, table_name: str) -> str:
        """Retorna el nombre completo de una tabla en Gold"""
        return f"{self.gold_catalog}.{self.main_schema}.{table_name}"

# Instanciar configuración global
config = Config()

print("✅ Configuración de entorno cargada correctamente")
print(f"   - Bronze: {config.bronze_catalog}")
print(f"   - Silver: {config.silver_catalog}")
print(f"   - Gold: {config.gold_catalog}")

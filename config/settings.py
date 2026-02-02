"""
============================================
Configuración Central del Proyecto
============================================
"""
import os
from dataclasses import dataclass
from typing import Optional


@dataclass
class DatabaseConfig:
    """Configuración de conexión a base de datos."""
    host: str
    port: int
    user: str
    password: str
    database: str
    
    @property
    def connection_string(self) -> str:
        return f"postgresql://{self.user}:{self.password}@{self.host}:{self.port}/{self.database}"
    
    @property
    def sqlalchemy_url(self) -> str:
        return f"postgresql+psycopg2://{self.user}:{self.password}@{self.host}:{self.port}/{self.database}"


@dataclass
class PathConfig:
    """Configuración de rutas del Data Lake."""
    data_path: str
    bronze_path: str
    silver_path: str
    gold_path: str


class Settings:
    """Configuración global del proyecto."""
    
    def __init__(self):
        # Configuración de base de datos fuente
        self.source_db = DatabaseConfig(
            host=os.getenv("SOURCE_DB_HOST", "postgres"),
            port=int(os.getenv("SOURCE_DB_PORT", "5432")),
            user=os.getenv("SOURCE_DB_USER", "airflow"),
            password=os.getenv("SOURCE_DB_PASSWORD", "airflow"),
            database=os.getenv("SOURCE_DB_NAME", "airflow")
        )
        
        # Configuración de rutas
        self.paths = PathConfig(
            data_path=os.getenv("DATA_PATH", "/opt/airflow/data"),
            bronze_path=os.getenv("BRONZE_PATH", "/opt/airflow/data/bronze"),
            silver_path=os.getenv("SILVER_PATH", "/opt/airflow/data/silver"),
            gold_path=os.getenv("GOLD_PATH", "/opt/airflow/data/gold")
        )
        
        # Configuración de tablas
        self.tables = {
            "customers": {
                "schema": "sales",
                "table": "customers",
                "primary_key": "customer_id",
                "timestamp_column": "updated_at",
                "scd_type": 2
            },
            "products": {
                "schema": "sales",
                "table": "products",
                "primary_key": "product_id",
                "timestamp_column": "updated_at",
                "scd_type": 1
            },
            "orders": {
                "schema": "sales",
                "table": "orders",
                "primary_key": "order_id",
                "timestamp_column": "updated_at",
                "scd_type": None
            },
            "order_items": {
                "schema": "sales",
                "table": "order_items",
                "primary_key": "item_id",
                "timestamp_column": "created_at",
                "scd_type": None
            }
        }
    
    def get_table_config(self, table_name: str) -> Optional[dict]:
        """Obtener configuración de una tabla específica."""
        return self.tables.get(table_name)
    
    def get_bronze_path(self, table_name: str) -> str:
        """Obtener ruta Bronze para una tabla."""
        return os.path.join(self.paths.bronze_path, table_name)
    
    def get_silver_path(self, table_name: str) -> str:
        """Obtener ruta Silver para una tabla."""
        return os.path.join(self.paths.silver_path, table_name)
    
    def get_gold_path(self, table_name: str) -> str:
        """Obtener ruta Gold para una tabla."""
        return os.path.join(self.paths.gold_path, table_name)


# Instancia global de configuración
settings = Settings()

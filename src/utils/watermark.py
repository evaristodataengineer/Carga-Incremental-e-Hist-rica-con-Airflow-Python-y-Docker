"""
============================================
Gestor de Watermarks
============================================
Módulo para gestionar watermarks (marcas de agua) para:
- Carga incremental por timestamp
- Carga incremental por ID
- Control de estado de ejecución
"""

import json
import logging
import os
from datetime import datetime
from typing import Optional, Any, Literal

from sqlalchemy import create_engine, text

logger = logging.getLogger(__name__)


class WatermarkManager:
    """
    Gestor de Watermarks para carga incremental.
    
    Soporta almacenamiento en:
    - Base de datos (PostgreSQL)
    - Archivo JSON local
    """
    
    def __init__(
        self,
        storage_type: Literal["database", "file"] = "database",
        connection_string: Optional[str] = None,
        file_path: Optional[str] = None
    ):
        """
        Inicializa el gestor de watermarks.
        
        Args:
            storage_type: Tipo de almacenamiento ('database' o 'file')
            connection_string: URL de conexión para storage tipo 'database'
            file_path: Ruta del archivo para storage tipo 'file'
        """
        self.storage_type = storage_type
        
        if storage_type == "database":
            if not connection_string:
                raise ValueError("connection_string requerido para storage 'database'")
            self.engine = create_engine(connection_string)
        else:
            self.file_path = file_path or "/opt/airflow/data/watermarks.json"
            self._ensure_file_exists()
    
    def _ensure_file_exists(self):
        """Asegura que el archivo de watermarks exista."""
        if not os.path.exists(self.file_path):
            os.makedirs(os.path.dirname(self.file_path), exist_ok=True)
            with open(self.file_path, "w") as f:
                json.dump({}, f)
    
    def _load_file(self) -> dict:
        """Carga watermarks desde archivo."""
        try:
            with open(self.file_path, "r") as f:
                return json.load(f)
        except (json.JSONDecodeError, FileNotFoundError):
            return {}
    
    def _save_file(self, data: dict):
        """Guarda watermarks a archivo."""
        with open(self.file_path, "w") as f:
            json.dump(data, f, indent=2, default=str)
    
    def get_watermark(
        self,
        table_name: str,
        default_value: Any = None
    ) -> Optional[Any]:
        """
        Obtiene el watermark para una tabla.
        
        Args:
            table_name: Nombre de la tabla
            default_value: Valor por defecto si no existe
            
        Returns:
            Valor del watermark o default_value
        """
        if self.storage_type == "database":
            return self._get_from_db(table_name, default_value)
        else:
            return self._get_from_file(table_name, default_value)
    
    def _get_from_db(self, table_name: str, default_value: Any) -> Any:
        """Obtiene watermark desde base de datos."""
        query = """
            SELECT last_value, last_run_at 
            FROM sales.watermarks 
            WHERE table_name = :table_name
        """
        
        with self.engine.connect() as conn:
            result = conn.execute(text(query), {"table_name": table_name})
            row = result.fetchone()
        
        if row:
            value = row[0]
            # Intentar convertir a datetime si es un timestamp
            try:
                return datetime.fromisoformat(value)
            except (ValueError, TypeError):
                # Intentar convertir a int si es un ID
                try:
                    return int(value)
                except (ValueError, TypeError):
                    return value
        
        return default_value
    
    def _get_from_file(self, table_name: str, default_value: Any) -> Any:
        """Obtiene watermark desde archivo."""
        data = self._load_file()
        
        if table_name in data:
            value = data[table_name].get("last_value")
            # Intentar convertir a datetime si es un timestamp
            try:
                return datetime.fromisoformat(value)
            except (ValueError, TypeError):
                try:
                    return int(value)
                except (ValueError, TypeError):
                    return value
        
        return default_value
    
    def set_watermark(
        self,
        table_name: str,
        value: Any,
        rows_processed: int = 0
    ):
        """
        Establece el watermark para una tabla.
        
        Args:
            table_name: Nombre de la tabla
            value: Nuevo valor del watermark
            rows_processed: Número de filas procesadas
        """
        if self.storage_type == "database":
            self._set_in_db(table_name, value, rows_processed)
        else:
            self._set_in_file(table_name, value, rows_processed)
        
        logger.info(f"Watermark actualizado: {table_name} = {value}")
    
    def _set_in_db(self, table_name: str, value: Any, rows_processed: int):
        """Establece watermark en base de datos."""
        # Convertir valor a string para almacenar
        str_value = value.isoformat() if isinstance(value, datetime) else str(value)
        
        query = """
            INSERT INTO sales.watermarks (table_name, last_value, last_run_at, rows_processed, updated_at)
            VALUES (:table_name, :last_value, :last_run_at, :rows_processed, :updated_at)
            ON CONFLICT (table_name) DO UPDATE SET
                last_value = :last_value,
                last_run_at = :last_run_at,
                rows_processed = :rows_processed,
                updated_at = :updated_at
        """
        
        with self.engine.connect() as conn:
            conn.execute(
                text(query),
                {
                    "table_name": table_name,
                    "last_value": str_value,
                    "last_run_at": datetime.now(),
                    "rows_processed": rows_processed,
                    "updated_at": datetime.now()
                }
            )
            conn.commit()
    
    def _set_in_file(self, table_name: str, value: Any, rows_processed: int):
        """Establece watermark en archivo."""
        data = self._load_file()
        
        str_value = value.isoformat() if isinstance(value, datetime) else str(value)
        
        data[table_name] = {
            "last_value": str_value,
            "last_run_at": datetime.now().isoformat(),
            "rows_processed": rows_processed,
            "updated_at": datetime.now().isoformat()
        }
        
        self._save_file(data)
    
    def get_all_watermarks(self) -> dict:
        """
        Obtiene todos los watermarks.
        
        Returns:
            Diccionario con todos los watermarks
        """
        if self.storage_type == "database":
            query = "SELECT table_name, last_value, last_run_at, rows_processed FROM sales.watermarks"
            
            with self.engine.connect() as conn:
                result = conn.execute(text(query))
                rows = result.fetchall()
            
            return {
                row[0]: {
                    "last_value": row[1],
                    "last_run_at": row[2],
                    "rows_processed": row[3]
                }
                for row in rows
            }
        else:
            return self._load_file()
    
    def delete_watermark(self, table_name: str):
        """
        Elimina el watermark de una tabla.
        
        Args:
            table_name: Nombre de la tabla
        """
        if self.storage_type == "database":
            query = "DELETE FROM sales.watermarks WHERE table_name = :table_name"
            
            with self.engine.connect() as conn:
                conn.execute(text(query), {"table_name": table_name})
                conn.commit()
        else:
            data = self._load_file()
            if table_name in data:
                del data[table_name]
                self._save_file(data)
        
        logger.info(f"Watermark eliminado: {table_name}")
    
    def reset_all_watermarks(self):
        """Elimina todos los watermarks."""
        if self.storage_type == "database":
            query = "DELETE FROM sales.watermarks"
            
            with self.engine.connect() as conn:
                conn.execute(text(query))
                conn.commit()
        else:
            self._save_file({})
        
        logger.info("Todos los watermarks han sido eliminados")

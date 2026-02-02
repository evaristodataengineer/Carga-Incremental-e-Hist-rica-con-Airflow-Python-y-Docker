"""
============================================
Loader para Delta Lake
============================================
Módulo para cargar datos a Delta Lake con soporte para:
- Escritura (overwrite/append)
- Merge (upsert)
- Time Travel
"""

import logging
import os
from datetime import datetime
from typing import Optional, List, Literal

import polars as pl
from deltalake import DeltaTable, write_deltalake

logger = logging.getLogger(__name__)


class DeltaLoader:
    """
    Loader de datos a Delta Lake.
    
    Soporta múltiples modos de escritura:
    - overwrite: Sobrescribe toda la tabla
    - append: Agrega registros nuevos
    - merge: Actualiza existentes e inserta nuevos
    """
    
    def __init__(self, base_path: str):
        """
        Inicializa el loader.
        
        Args:
            base_path: Ruta base del Data Lake
        """
        self.base_path = base_path
        os.makedirs(base_path, exist_ok=True)
    
    def write(
        self,
        df: pl.DataFrame,
        table_path: str,
        mode: Literal["overwrite", "append"] = "append",
        partition_by: Optional[List[str]] = None
    ) -> dict:
        """
        Escribe datos a Delta Lake.
        
        Args:
            df: DataFrame de Polars a escribir
            table_path: Ruta de la tabla Delta
            mode: Modo de escritura ('overwrite' o 'append')
            partition_by: Columnas para particionar
            
        Returns:
            Diccionario con estadísticas de la operación
        """
        if df.is_empty():
            logger.warning("DataFrame vacío, no se escribirá nada")
            return {"rows_written": 0, "status": "empty"}
        
        full_path = os.path.join(self.base_path, table_path)
        os.makedirs(os.path.dirname(full_path) if "/" in table_path else full_path, exist_ok=True)
        
        # Agregar columnas de auditoría
        df = df.with_columns([
            pl.lit(datetime.now()).alias("_loaded_at"),
            pl.lit(mode).alias("_load_mode")
        ])
        
        # Convertir a PyArrow para Delta Lake
        arrow_table = df.to_arrow()
        
        logger.info(f"Escribiendo {len(df)} registros a {full_path} (modo: {mode})")
        
        write_deltalake(
            full_path,
            arrow_table,
            mode=mode,
            partition_by=partition_by
        )
        
        logger.info(f"Escritura completada: {len(df)} registros")
        
        return {
            "rows_written": len(df),
            "path": full_path,
            "mode": mode,
            "status": "success"
        }
    
    def merge(
        self,
        df: pl.DataFrame,
        table_path: str,
        merge_keys: List[str],
        when_matched_update: Optional[List[str]] = None
    ) -> dict:
        """
        Realiza un MERGE (upsert) en Delta Lake.
        
        Args:
            df: DataFrame de Polars con datos fuente
            table_path: Ruta de la tabla Delta destino
            merge_keys: Columnas para hacer match
            when_matched_update: Columnas a actualizar cuando hay match
            
        Returns:
            Diccionario con estadísticas de la operación
        """
        full_path = os.path.join(self.base_path, table_path)
        
        if df.is_empty():
            logger.warning("DataFrame vacío, no se realizará merge")
            return {"rows_affected": 0, "status": "empty"}
        
        # Verificar si la tabla existe
        if not os.path.exists(full_path):
            logger.info(f"Tabla no existe, creando: {full_path}")
            return self.write(df, table_path, mode="overwrite")
        
        # Agregar columna de auditoría
        df = df.with_columns([
            pl.lit(datetime.now()).alias("_loaded_at"),
            pl.lit("merge").alias("_load_mode")
        ])
        
        # Cargar tabla existente
        dt = DeltaTable(full_path)
        arrow_table = df.to_arrow()
        
        # Construir condición de merge
        predicate = " AND ".join([
            f"target.{key} = source.{key}" 
            for key in merge_keys
        ])
        
        # Definir columnas a actualizar
        if when_matched_update:
            update_cols = {col: f"source.{col}" for col in when_matched_update}
            update_cols["_loaded_at"] = "source._loaded_at"
            update_cols["_load_mode"] = "source._load_mode"
        else:
            # Actualizar todas las columnas excepto las keys
            update_cols = {
                col: f"source.{col}" 
                for col in df.columns 
                if col not in merge_keys
            }
        
        logger.info(f"Ejecutando MERGE en {full_path}")
        logger.info(f"Merge keys: {merge_keys}")
        
        # Ejecutar merge
        (
            dt.merge(
                source=arrow_table,
                predicate=predicate,
                source_alias="source",
                target_alias="target"
            )
            .when_matched_update(update_cols)
            .when_not_matched_insert_all()
            .execute()
        )
        
        logger.info("MERGE completado exitosamente")
        
        return {
            "rows_in_source": len(df),
            "path": full_path,
            "merge_keys": merge_keys,
            "status": "success"
        }
    
    def read(
        self,
        table_path: str,
        version: Optional[int] = None
    ) -> pl.DataFrame:
        """
        Lee datos de una tabla Delta.
        
        Args:
            table_path: Ruta de la tabla Delta
            version: Versión específica a leer (Time Travel)
            
        Returns:
            DataFrame de Polars
        """
        full_path = os.path.join(self.base_path, table_path)
        
        if not os.path.exists(full_path):
            logger.warning(f"Tabla no existe: {full_path}")
            return pl.DataFrame()
        
        if version is not None:
            logger.info(f"Leyendo {full_path} versión {version}")
            dt = DeltaTable(full_path, version=version)
        else:
            dt = DeltaTable(full_path)
        
        df = pl.from_arrow(dt.to_pyarrow_table())
        logger.info(f"Leídos {len(df)} registros de {full_path}")
        
        return df
    
    def get_history(self, table_path: str) -> list:
        """
        Obtiene el historial de versiones de una tabla.
        
        Args:
            table_path: Ruta de la tabla Delta
            
        Returns:
            Lista con el historial de operaciones
        """
        full_path = os.path.join(self.base_path, table_path)
        
        if not os.path.exists(full_path):
            return []
        
        dt = DeltaTable(full_path)
        return dt.history()
    
    def vacuum(
        self,
        table_path: str,
        retention_hours: int = 168
    ) -> None:
        """
        Limpia archivos antiguos de una tabla Delta.
        
        Args:
            table_path: Ruta de la tabla Delta
            retention_hours: Horas de retención (default: 7 días)
        """
        full_path = os.path.join(self.base_path, table_path)
        
        if not os.path.exists(full_path):
            logger.warning(f"Tabla no existe: {full_path}")
            return
        
        dt = DeltaTable(full_path)
        dt.vacuum(retention_hours=retention_hours)
        logger.info(f"Vacuum completado en {full_path}")
    
    def table_exists(self, table_path: str) -> bool:
        """Verifica si una tabla Delta existe."""
        full_path = os.path.join(self.base_path, table_path)
        return os.path.exists(full_path) and os.path.exists(
            os.path.join(full_path, "_delta_log")
        )
    
    def get_table_info(self, table_path: str) -> dict:
        """
        Obtiene información sobre una tabla Delta.
        
        Returns:
            Diccionario con metadata de la tabla
        """
        full_path = os.path.join(self.base_path, table_path)
        
        if not self.table_exists(table_path):
            return {"exists": False}
        
        dt = DeltaTable(full_path)
        
        return {
            "exists": True,
            "path": full_path,
            "version": dt.version(),
            "schema": str(dt.schema()),
            "files": len(dt.files())
        }

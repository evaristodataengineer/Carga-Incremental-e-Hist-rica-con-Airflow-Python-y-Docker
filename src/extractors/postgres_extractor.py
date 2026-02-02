"""
============================================
Extractor de PostgreSQL
============================================
Módulo para extraer datos desde PostgreSQL con soporte para:
- Carga completa (Full Load)
- Carga incremental por Timestamp
- Carga incremental por ID
"""

import logging
from datetime import datetime
from typing import Optional, Literal

import polars as pl
from sqlalchemy import create_engine, text

logger = logging.getLogger(__name__)


class PostgresExtractor:
    """
    Extractor de datos desde PostgreSQL.
    
    Soporta múltiples modos de extracción:
    - full: Extrae todos los registros
    - incremental_timestamp: Extrae registros modificados después de un timestamp
    - incremental_id: Extrae registros con ID mayor a un valor
    """
    
    def __init__(self, connection_string: str):
        """
        Inicializa el extractor.
        
        Args:
            connection_string: URL de conexión SQLAlchemy
        """
        self.connection_string = connection_string
        self.engine = create_engine(connection_string)
    
    def extract_full(
        self,
        schema: str,
        table: str,
        columns: Optional[list] = None
    ) -> pl.DataFrame:
        """
        Extrae todos los registros de una tabla.
        
        Args:
            schema: Esquema de la tabla
            table: Nombre de la tabla
            columns: Lista de columnas a extraer (None = todas)
            
        Returns:
            DataFrame de Polars con los datos
        """
        cols = ", ".join(columns) if columns else "*"
        query = f"SELECT {cols} FROM {schema}.{table}"
        
        logger.info(f"Ejecutando carga completa: {schema}.{table}")
        
        with self.engine.connect() as conn:
            result = conn.execute(text(query))
            rows = result.fetchall()
            column_names = result.keys()
        
        if not rows:
            logger.warning(f"No se encontraron registros en {schema}.{table}")
            return pl.DataFrame()
        
        df = pl.DataFrame(
            [dict(zip(column_names, row)) for row in rows]
        )
        
        logger.info(f"Extraídos {len(df)} registros de {schema}.{table}")
        return df
    
    def extract_incremental_by_timestamp(
        self,
        schema: str,
        table: str,
        timestamp_column: str,
        last_timestamp: datetime,
        columns: Optional[list] = None
    ) -> pl.DataFrame:
        """
        Extrae registros modificados después de un timestamp.
        
        Args:
            schema: Esquema de la tabla
            table: Nombre de la tabla
            timestamp_column: Columna de timestamp para filtrar
            last_timestamp: Último timestamp procesado
            columns: Lista de columnas a extraer
            
        Returns:
            DataFrame de Polars con los datos incrementales
        """
        cols = ", ".join(columns) if columns else "*"
        query = f"""
            SELECT {cols} 
            FROM {schema}.{table}
            WHERE {timestamp_column} > :last_ts
            ORDER BY {timestamp_column} ASC
        """
        
        logger.info(
            f"Extracción incremental (timestamp): {schema}.{table} "
            f"desde {last_timestamp}"
        )
        
        with self.engine.connect() as conn:
            result = conn.execute(
                text(query), 
                {"last_ts": last_timestamp}
            )
            rows = result.fetchall()
            column_names = result.keys()
        
        if not rows:
            logger.info("No hay registros nuevos para procesar")
            return pl.DataFrame()
        
        df = pl.DataFrame(
            [dict(zip(column_names, row)) for row in rows]
        )
        
        logger.info(f"Extraídos {len(df)} registros incrementales")
        return df
    
    def extract_incremental_by_id(
        self,
        schema: str,
        table: str,
        id_column: str,
        last_id: int,
        columns: Optional[list] = None
    ) -> pl.DataFrame:
        """
        Extrae registros con ID mayor al último procesado.
        
        Args:
            schema: Esquema de la tabla
            table: Nombre de la tabla
            id_column: Columna de ID para filtrar
            last_id: Último ID procesado
            columns: Lista de columnas a extraer
            
        Returns:
            DataFrame de Polars con los datos incrementales
        """
        cols = ", ".join(columns) if columns else "*"
        query = f"""
            SELECT {cols} 
            FROM {schema}.{table}
            WHERE {id_column} > :last_id
            ORDER BY {id_column} ASC
        """
        
        logger.info(
            f"Extracción incremental (ID): {schema}.{table} "
            f"desde ID > {last_id}"
        )
        
        with self.engine.connect() as conn:
            result = conn.execute(
                text(query), 
                {"last_id": last_id}
            )
            rows = result.fetchall()
            column_names = result.keys()
        
        if not rows:
            logger.info("No hay registros nuevos para procesar")
            return pl.DataFrame()
        
        df = pl.DataFrame(
            [dict(zip(column_names, row)) for row in rows]
        )
        
        logger.info(f"Extraídos {len(df)} registros incrementales")
        return df
    
    def get_max_value(
        self,
        schema: str,
        table: str,
        column: str
    ) -> Optional[any]:
        """
        Obtiene el valor máximo de una columna.
        
        Args:
            schema: Esquema de la tabla
            table: Nombre de la tabla
            column: Columna a consultar
            
        Returns:
            Valor máximo o None si la tabla está vacía
        """
        query = f"SELECT MAX({column}) as max_val FROM {schema}.{table}"
        
        with self.engine.connect() as conn:
            result = conn.execute(text(query))
            row = result.fetchone()
        
        return row[0] if row else None
    
    def get_row_count(self, schema: str, table: str) -> int:
        """Obtiene el conteo de filas de una tabla."""
        query = f"SELECT COUNT(*) FROM {schema}.{table}"
        
        with self.engine.connect() as conn:
            result = conn.execute(text(query))
            row = result.fetchone()
        
        return row[0] if row else 0
    
    def execute_query(self, query: str, params: dict = None) -> pl.DataFrame:
        """
        Ejecuta una consulta SQL personalizada.
        
        Args:
            query: Consulta SQL
            params: Parámetros de la consulta
            
        Returns:
            DataFrame de Polars con los resultados
        """
        with self.engine.connect() as conn:
            result = conn.execute(text(query), params or {})
            rows = result.fetchall()
            column_names = result.keys()
        
        if not rows:
            return pl.DataFrame()
        
        return pl.DataFrame(
            [dict(zip(column_names, row)) for row in rows]
        )
    
    def close(self):
        """Cierra la conexión a la base de datos."""
        self.engine.dispose()
        logger.info("Conexión a PostgreSQL cerrada")

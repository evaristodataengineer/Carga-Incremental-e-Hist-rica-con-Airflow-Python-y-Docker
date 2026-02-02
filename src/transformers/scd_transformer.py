"""
============================================
Transformador SCD (Slowly Changing Dimensions)
============================================
Módulo para implementar patrones SCD:
- SCD Type 1: Sobrescribe valores
- SCD Type 2: Mantiene historial completo
"""

import logging
from datetime import datetime
from typing import List, Optional

import polars as pl

logger = logging.getLogger(__name__)


class SCDTransformer:
    """
    Transformador para Slowly Changing Dimensions.
    
    Implementa:
    - SCD Type 1: Actualiza en sitio
    - SCD Type 2: Mantiene historial con fechas de vigencia
    """
    
    def __init__(self, primary_key: str):
        """
        Inicializa el transformador.
        
        Args:
            primary_key: Columna de clave primaria
        """
        self.primary_key = primary_key
    
    def apply_scd_type1(
        self,
        source_df: pl.DataFrame,
        target_df: pl.DataFrame,
        columns_to_update: Optional[List[str]] = None
    ) -> pl.DataFrame:
        """
        Aplica SCD Type 1 (sobrescritura).
        
        Los registros existentes se actualizan con los nuevos valores.
        Los registros nuevos se agregan.
        
        Args:
            source_df: DataFrame con datos nuevos
            target_df: DataFrame con datos existentes
            columns_to_update: Columnas a actualizar (None = todas)
            
        Returns:
            DataFrame resultante con SCD Type 1 aplicado
        """
        if source_df.is_empty():
            return target_df
        
        if target_df.is_empty():
            return source_df.with_columns([
                pl.lit(datetime.now()).alias("_updated_at")
            ])
        
        # Identificar registros existentes vs nuevos
        source_keys = set(source_df[self.primary_key].to_list())
        
        # Filtrar registros que NO están en source (se mantienen igual)
        unchanged = target_df.filter(
            ~pl.col(self.primary_key).is_in(list(source_keys))
        )
        
        # Agregar timestamp de actualización a los nuevos/modificados
        updated = source_df.with_columns([
            pl.lit(datetime.now()).alias("_updated_at")
        ])
        
        # Combinar
        result = pl.concat([unchanged, updated])
        
        logger.info(
            f"SCD Type 1: {len(updated)} registros actualizados/insertados, "
            f"{len(unchanged)} sin cambios"
        )
        
        return result
    
    def apply_scd_type2(
        self,
        source_df: pl.DataFrame,
        target_df: pl.DataFrame,
        tracked_columns: List[str],
        effective_date: Optional[datetime] = None
    ) -> pl.DataFrame:
        """
        Aplica SCD Type 2 (historial completo).
        
        Cuando un registro cambia:
        - El registro anterior se marca como no vigente (is_current=False)
        - Se agrega una nueva versión con is_current=True
        
        Args:
            source_df: DataFrame con datos nuevos
            target_df: DataFrame con datos existentes (ya con columnas SCD2)
            tracked_columns: Columnas a monitorear para detectar cambios
            effective_date: Fecha efectiva del cambio (default: ahora)
            
        Returns:
            DataFrame resultante con SCD Type 2 aplicado
        """
        if effective_date is None:
            effective_date = datetime.now()
        
        end_of_time = datetime(9999, 12, 31, 23, 59, 59)
        
        # Si target está vacío, inicializar con estructura SCD2
        if target_df.is_empty():
            return source_df.with_columns([
                pl.lit(effective_date).alias("valid_from"),
                pl.lit(end_of_time).alias("valid_to"),
                pl.lit(True).alias("is_current"),
                pl.lit(1).alias("version")
            ])
        
        # Obtener solo registros actuales del target
        current_target = target_df.filter(pl.col("is_current") == True)
        historical_target = target_df.filter(pl.col("is_current") == False)
        
        # Preparar source para comparación
        source_prepared = source_df.select(
            [self.primary_key] + tracked_columns
        )
        
        # Preparar target para comparación
        target_prepared = current_target.select(
            [self.primary_key] + tracked_columns
        )
        
        # Encontrar registros nuevos (no existen en target)
        source_keys = set(source_df[self.primary_key].to_list())
        target_keys = set(current_target[self.primary_key].to_list())
        
        new_keys = source_keys - target_keys
        existing_keys = source_keys & target_keys
        
        # Procesar registros nuevos
        new_records = source_df.filter(
            pl.col(self.primary_key).is_in(list(new_keys))
        ).with_columns([
            pl.lit(effective_date).alias("valid_from"),
            pl.lit(end_of_time).alias("valid_to"),
            pl.lit(True).alias("is_current"),
            pl.lit(1).alias("version")
        ])
        
        # Procesar registros existentes - detectar cambios
        changed_records = []
        expired_records = []
        unchanged_records = []
        
        for key in existing_keys:
            source_row = source_df.filter(pl.col(self.primary_key) == key)
            target_row = current_target.filter(pl.col(self.primary_key) == key)
            
            # Comparar columnas tracked
            has_changes = False
            for col in tracked_columns:
                source_val = source_row[col][0]
                target_val = target_row[col][0]
                if source_val != target_val:
                    has_changes = True
                    break
            
            if has_changes:
                # Expirar registro actual
                current_version = target_row["version"][0]
                expired = target_row.with_columns([
                    pl.lit(effective_date).alias("valid_to"),
                    pl.lit(False).alias("is_current")
                ])
                expired_records.append(expired)
                
                # Crear nueva versión
                new_version = source_row.with_columns([
                    pl.lit(effective_date).alias("valid_from"),
                    pl.lit(end_of_time).alias("valid_to"),
                    pl.lit(True).alias("is_current"),
                    pl.lit(current_version + 1).alias("version")
                ])
                changed_records.append(new_version)
            else:
                # Sin cambios, mantener
                unchanged_records.append(target_row)
        
        # Combinar todos los DataFrames
        all_dfs = [historical_target]
        
        if expired_records:
            all_dfs.append(pl.concat(expired_records))
        
        if changed_records:
            all_dfs.append(pl.concat(changed_records))
        
        if unchanged_records:
            all_dfs.append(pl.concat(unchanged_records))
        
        if not new_records.is_empty():
            all_dfs.append(new_records)
        
        # Registros del target que no están en source (se mantienen)
        missing_keys = target_keys - source_keys
        if missing_keys:
            missing_records = current_target.filter(
                pl.col(self.primary_key).is_in(list(missing_keys))
            )
            all_dfs.append(missing_records)
        
        # Filtrar DataFrames vacíos antes de concatenar
        non_empty_dfs = [df for df in all_dfs if not df.is_empty()]
        
        if not non_empty_dfs:
            return pl.DataFrame()
        
        result = pl.concat(non_empty_dfs)
        
        logger.info(
            f"SCD Type 2: {len(new_records)} nuevos, "
            f"{len(changed_records)} actualizados (con historial), "
            f"{len(unchanged_records)} sin cambios"
        )
        
        return result
    
    def get_current_snapshot(self, df: pl.DataFrame) -> pl.DataFrame:
        """
        Obtiene snapshot de registros actuales (SCD Type 2).
        
        Args:
            df: DataFrame con estructura SCD Type 2
            
        Returns:
            DataFrame solo con registros actuales
        """
        if "is_current" not in df.columns:
            return df
        
        return df.filter(pl.col("is_current") == True)
    
    def get_historical_view(
        self,
        df: pl.DataFrame,
        as_of_date: datetime
    ) -> pl.DataFrame:
        """
        Obtiene vista histórica a una fecha específica (Time Travel).
        
        Args:
            df: DataFrame con estructura SCD Type 2
            as_of_date: Fecha para la vista histórica
            
        Returns:
            DataFrame con registros vigentes a esa fecha
        """
        if "valid_from" not in df.columns or "valid_to" not in df.columns:
            return df
        
        return df.filter(
            (pl.col("valid_from") <= as_of_date) &
            (pl.col("valid_to") > as_of_date)
        )
    
    def detect_changes(
        self,
        source_df: pl.DataFrame,
        target_df: pl.DataFrame,
        compare_columns: List[str]
    ) -> dict:
        """
        Detecta cambios entre source y target.
        
        Returns:
            Diccionario con:
            - new: registros nuevos
            - updated: registros modificados
            - deleted: registros eliminados
            - unchanged: registros sin cambios
        """
        source_keys = set(source_df[self.primary_key].to_list())
        target_keys = set(target_df[self.primary_key].to_list())
        
        new_keys = source_keys - target_keys
        deleted_keys = target_keys - source_keys
        common_keys = source_keys & target_keys
        
        # Detectar actualizaciones
        updated_keys = []
        unchanged_keys = []
        
        for key in common_keys:
            source_row = source_df.filter(pl.col(self.primary_key) == key)
            target_row = target_df.filter(pl.col(self.primary_key) == key)
            
            has_changes = False
            for col in compare_columns:
                if col in source_row.columns and col in target_row.columns:
                    if source_row[col][0] != target_row[col][0]:
                        has_changes = True
                        break
            
            if has_changes:
                updated_keys.append(key)
            else:
                unchanged_keys.append(key)
        
        return {
            "new": list(new_keys),
            "updated": updated_keys,
            "deleted": list(deleted_keys),
            "unchanged": unchanged_keys,
            "summary": {
                "new_count": len(new_keys),
                "updated_count": len(updated_keys),
                "deleted_count": len(deleted_keys),
                "unchanged_count": len(unchanged_keys)
            }
        }

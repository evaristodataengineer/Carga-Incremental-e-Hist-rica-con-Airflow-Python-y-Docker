"""
============================================
Módulos de ETL para Carga Incremental e Histórica
============================================

Este paquete contiene los módulos reutilizables para:
- Extracción de datos desde PostgreSQL
- Carga a Delta Lake
- Transformaciones SCD
- Gestión de Watermarks
"""

from .extractors.postgres_extractor import PostgresExtractor
from .loaders.delta_loader import DeltaLoader
from .transformers.scd_transformer import SCDTransformer
from .utils.watermark import WatermarkManager

__all__ = [
    "PostgresExtractor",
    "DeltaLoader", 
    "SCDTransformer",
    "WatermarkManager"
]

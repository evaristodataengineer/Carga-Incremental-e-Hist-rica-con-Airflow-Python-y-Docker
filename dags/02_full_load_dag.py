"""
============================================
DAG 02: Carga Histórica Completa (Full Load)
============================================
Este DAG realiza una carga completa de todas las tablas:
- Extrae TODOS los registros de cada tabla
- Sobrescribe las tablas en Delta Lake (Bronze)
- Útil para: primera carga, refresh completo

Ejecutar: Manual o programado (ej: semanal)
"""

import os
import sys
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.task_group import TaskGroup

# Agregar src al path
sys.path.insert(0, "/opt/airflow/src")

# Argumentos por defecto
default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

# Configuración de tablas a cargar
TABLES_CONFIG = [
    {
        "name": "customers",
        "schema": "sales",
        "primary_key": "customer_id"
    },
    {
        "name": "products",
        "schema": "sales",
        "primary_key": "product_id"
    },
    {
        "name": "orders",
        "schema": "sales",
        "primary_key": "order_id"
    },
    {
        "name": "order_items",
        "schema": "sales",
        "primary_key": "item_id"
    }
]


def get_connection_string():
    """Obtiene string de conexión desde variables de entorno."""
    return (
        f"postgresql://{os.getenv('SOURCE_DB_USER')}:{os.getenv('SOURCE_DB_PASSWORD')}"
        f"@{os.getenv('SOURCE_DB_HOST')}:{os.getenv('SOURCE_DB_PORT')}"
        f"/{os.getenv('SOURCE_DB_NAME')}"
    )


def extract_table(table_config: dict, **context):
    """
    Extrae todos los datos de una tabla.
    
    Args:
        table_config: Configuración de la tabla
    """
    from extractors.postgres_extractor import PostgresExtractor
    import polars as pl
    
    extractor = PostgresExtractor(get_connection_string())
    
    print(f"📥 Extrayendo: {table_config['schema']}.{table_config['name']}")
    
    df = extractor.extract_full(
        schema=table_config["schema"],
        table=table_config["name"]
    )
    
    extractor.close()
    
    # Guardar en XCom como JSON para pasar entre tasks
    # (En producción usarías un almacenamiento intermedio)
    records = df.to_dicts()
    
    print(f"✅ Extraídos {len(records)} registros")
    
    return {
        "table_name": table_config["name"],
        "row_count": len(records),
        "records": records
    }


def load_to_bronze(table_name: str, **context):
    """
    Carga datos extraídos a la capa Bronze de Delta Lake.
    
    Args:
        table_name: Nombre de la tabla
    """
    from loaders.delta_loader import DeltaLoader
    import polars as pl
    
    # Obtener datos del task anterior
    ti = context["ti"]
    extract_result = ti.xcom_pull(task_ids=f"extract_{table_name}")
    
    if not extract_result or not extract_result.get("records"):
        print(f"⚠️ No hay datos para cargar: {table_name}")
        return {"status": "empty", "rows_loaded": 0}
    
    # Recrear DataFrame
    df = pl.DataFrame(extract_result["records"])
    
    # Cargar a Delta Lake
    bronze_path = os.getenv("BRONZE_PATH", "/opt/airflow/data/bronze")
    loader = DeltaLoader(bronze_path)
    
    print(f"📤 Cargando a Bronze: {table_name}")
    
    result = loader.write(
        df=df,
        table_path=table_name,
        mode="overwrite"  # Full load = sobrescribir
    )
    
    print(f"✅ Cargados {result['rows_written']} registros a {result['path']}")
    
    return result


def update_watermarks(**context):
    """
    Actualiza los watermarks después de la carga completa.
    """
    from utils.watermark import WatermarkManager
    from extractors.postgres_extractor import PostgresExtractor
    
    wm = WatermarkManager(
        storage_type="database",
        connection_string=get_connection_string()
    )
    
    extractor = PostgresExtractor(get_connection_string())
    
    # Actualizar watermarks para cada tabla
    watermark_configs = [
        ("orders", "updated_at"),
        ("order_items", "created_at"),
        ("customers", "updated_at"),
        ("products", "updated_at")
    ]
    
    for table_name, timestamp_col in watermark_configs:
        max_value = extractor.get_max_value("sales", table_name, timestamp_col)
        
        if max_value:
            wm.set_watermark(
                table_name=table_name,
                value=max_value,
                rows_processed=extractor.get_row_count("sales", table_name)
            )
            print(f"✅ Watermark actualizado: {table_name} = {max_value}")
    
    extractor.close()


def print_load_summary(**context):
    """Imprime resumen de la carga."""
    ti = context["ti"]
    
    print("\n" + "=" * 60)
    print("           RESUMEN DE CARGA HISTÓRICA COMPLETA")
    print("=" * 60)
    
    for table_config in TABLES_CONFIG:
        table_name = table_config["name"]
        result = ti.xcom_pull(task_ids=f"load_{table_name}")
        
        if result:
            status = "✅" if result.get("status") == "success" else "⚠️"
            rows = result.get("rows_written", 0)
            print(f"{status} {table_name}: {rows} registros")
    
    print("=" * 60)
    print(f"Timestamp: {datetime.now().isoformat()}")
    print("=" * 60 + "\n")


# Definición del DAG
with DAG(
    dag_id="02_full_historical_load",
    default_args=default_args,
    description="Carga histórica completa de todas las tablas",
    schedule_interval=None,  # Manual
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["etl", "full-load", "bronze"],
) as dag:
    
    # Crear tasks dinámicamente para cada tabla
    extract_tasks = {}
    load_tasks = {}
    
    for table_config in TABLES_CONFIG:
        table_name = table_config["name"]
        
        # Task de extracción
        extract_tasks[table_name] = PythonOperator(
            task_id=f"extract_{table_name}",
            python_callable=extract_table,
            op_kwargs={"table_config": table_config},
        )
        
        # Task de carga
        load_tasks[table_name] = PythonOperator(
            task_id=f"load_{table_name}",
            python_callable=load_to_bronze,
            op_kwargs={"table_name": table_name},
        )
        
        # Dependencia: extract -> load
        extract_tasks[table_name] >> load_tasks[table_name]
    
    # Task para actualizar watermarks
    update_wm = PythonOperator(
        task_id="update_watermarks",
        python_callable=update_watermarks,
    )
    
    # Task de resumen
    summary = PythonOperator(
        task_id="print_summary",
        python_callable=print_load_summary,
    )
    
    # Todas las cargas deben completar antes de actualizar watermarks
    for table_name in load_tasks:
        load_tasks[table_name] >> update_wm
    
    update_wm >> summary

"""
============================================
DAG 01: Setup Inicial
============================================
Este DAG prepara el ambiente:
- Valida conexiones
- Crea estructura de carpetas
- Genera datos de ejemplo adicionales

Ejecutar: Una sola vez al inicio
"""

import os
import sys
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator

# Agregar src al path
sys.path.insert(0, "/opt/airflow/src")

# Argumentos por defecto del DAG
default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


def validate_postgres_connection():
    """Valida la conexión a PostgreSQL."""
    from extractors.postgres_extractor import PostgresExtractor
    
    connection_string = (
        f"postgresql://{os.getenv('SOURCE_DB_USER')}:{os.getenv('SOURCE_DB_PASSWORD')}"
        f"@{os.getenv('SOURCE_DB_HOST')}:{os.getenv('SOURCE_DB_PORT')}"
        f"/{os.getenv('SOURCE_DB_NAME')}"
    )
    
    extractor = PostgresExtractor(connection_string)
    
    # Verificar tablas
    tables = ["customers", "products", "orders", "order_items"]
    
    for table in tables:
        count = extractor.get_row_count("sales", table)
        print(f"✅ Tabla sales.{table}: {count} registros")
    
    extractor.close()
    print("\n✅ Conexión a PostgreSQL validada correctamente")


def create_delta_structure():
    """Crea la estructura de carpetas para Delta Lake."""
    from loaders.delta_loader import DeltaLoader
    
    base_path = os.getenv("DATA_PATH", "/opt/airflow/data")
    
    # Crear carpetas
    folders = [
        f"{base_path}/bronze",
        f"{base_path}/silver",
        f"{base_path}/gold",
        f"{base_path}/checkpoints"
    ]
    
    for folder in folders:
        os.makedirs(folder, exist_ok=True)
        print(f"✅ Carpeta creada: {folder}")
    
    print("\n✅ Estructura de Delta Lake creada")


def generate_sample_data():
    """Genera datos de ejemplo adicionales para demos."""
    from extractors.postgres_extractor import PostgresExtractor
    
    connection_string = (
        f"postgresql://{os.getenv('SOURCE_DB_USER')}:{os.getenv('SOURCE_DB_PASSWORD')}"
        f"@{os.getenv('SOURCE_DB_HOST')}:{os.getenv('SOURCE_DB_PORT')}"
        f"/{os.getenv('SOURCE_DB_NAME')}"
    )
    
    extractor = PostgresExtractor(connection_string)
    
    # Generar algunas órdenes nuevas
    print("Generando órdenes de ejemplo...")
    for i in range(5):
        result = extractor.execute_query("SELECT sales.simulate_new_order()")
        order_id = result[0, 0] if not result.is_empty() else "N/A"
        print(f"  → Orden creada: {order_id}")
    
    extractor.close()
    print("\n✅ Datos de ejemplo generados")


def print_summary():
    """Imprime resumen del setup."""
    summary = """
    ╔═══════════════════════════════════════════════════════════╗
    ║                    SETUP COMPLETADO                       ║
    ╠═══════════════════════════════════════════════════════════╣
    ║                                                           ║
    ║  ✅ PostgreSQL conectado y validado                       ║
    ║  ✅ Estructura Delta Lake creada                          ║
    ║  ✅ Datos de ejemplo generados                            ║
    ║                                                           ║
    ║  PRÓXIMOS PASOS:                                          ║
    ║  1. Ejecutar: 02_full_historical_load                     ║
    ║  2. Activar: 03_incremental_load (programado)             ║
    ║  3. Activar: 04_scd_type2_customers                       ║
    ║                                                           ║
    ╚═══════════════════════════════════════════════════════════╝
    """
    print(summary)


# Definición del DAG
with DAG(
    dag_id="01_setup_initial_data",
    default_args=default_args,
    description="Setup inicial del proyecto - ejecutar una vez",
    schedule_interval=None,  # Solo manual
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["setup", "initialization"],
) as dag:
    
    # Task 1: Validar conexión a PostgreSQL
    validate_postgres = PythonOperator(
        task_id="validate_postgres_connection",
        python_callable=validate_postgres_connection,
    )
    
    # Task 2: Crear estructura de carpetas
    create_structure = PythonOperator(
        task_id="create_delta_structure",
        python_callable=create_delta_structure,
    )
    
    # Task 3: Generar datos de ejemplo
    generate_data = PythonOperator(
        task_id="generate_sample_data",
        python_callable=generate_sample_data,
    )
    
    # Task 4: Imprimir resumen
    summary = PythonOperator(
        task_id="print_summary",
        python_callable=print_summary,
    )
    
    # Definir orden de ejecución
    validate_postgres >> create_structure >> generate_data >> summary

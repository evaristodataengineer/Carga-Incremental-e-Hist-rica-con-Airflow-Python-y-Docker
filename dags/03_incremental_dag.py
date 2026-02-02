"""
============================================
DAG 03: Carga Incremental
============================================
Este DAG realiza carga incremental de tablas transaccionales:
- Usa watermarks para determinar punto de inicio
- Extrae solo registros nuevos/modificados
- Hace APPEND o MERGE a Delta Lake

Ejecutar: Programado cada hora (configurable)
"""

import os
import sys
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.empty import EmptyOperator

# Agregar src al path
sys.path.insert(0, "/opt/airflow/src")

# Argumentos por defecto
default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 3,
    "retry_delay": timedelta(minutes=2),
}

# Configuración de tablas para carga incremental
INCREMENTAL_TABLES = [
    {
        "name": "orders",
        "schema": "sales",
        "primary_key": "order_id",
        "timestamp_column": "updated_at",
        "mode": "merge"  # merge = upsert, append = solo insertar
    },
    {
        "name": "order_items",
        "schema": "sales",
        "primary_key": "item_id",
        "timestamp_column": "created_at",
        "mode": "append"  # order_items es append-only
    }
]


def get_connection_string():
    """Obtiene string de conexión."""
    return (
        f"postgresql://{os.getenv('SOURCE_DB_USER')}:{os.getenv('SOURCE_DB_PASSWORD')}"
        f"@{os.getenv('SOURCE_DB_HOST')}:{os.getenv('SOURCE_DB_PORT')}"
        f"/{os.getenv('SOURCE_DB_NAME')}"
    )


def simulate_new_data(**context):
    """
    Simula nuevos datos para demostración.
    En producción, esto no existiría - los datos vendrían de fuentes reales.
    """
    from extractors.postgres_extractor import PostgresExtractor
    
    extractor = PostgresExtractor(get_connection_string())
    
    print("🎲 Simulando nuevos datos...")
    
    # Generar 2-3 órdenes nuevas
    for i in range(3):
        result = extractor.execute_query("SELECT sales.simulate_new_order()")
        if not result.is_empty():
            print(f"  → Nueva orden: {result[0, 0]}")
    
    # Simular algunos cambios en órdenes existentes
    extractor.execute_query("""
        UPDATE sales.orders 
        SET order_status = 'shipped', updated_at = CURRENT_TIMESTAMP
        WHERE order_status = 'processing'
        AND order_id IN (
            SELECT order_id FROM sales.orders 
            WHERE order_status = 'processing' 
            LIMIT 2
        )
    """)
    
    extractor.close()
    print("✅ Datos simulados generados")


def get_watermark(table_name: str, **context):
    """
    Obtiene el watermark actual para una tabla.
    
    Returns:
        Último timestamp procesado o fecha por defecto
    """
    from utils.watermark import WatermarkManager
    
    wm = WatermarkManager(
        storage_type="database",
        connection_string=get_connection_string()
    )
    
    # Valor por defecto: hace 1 año
    default_date = datetime.now() - timedelta(days=365)
    
    last_watermark = wm.get_watermark(table_name, default_value=default_date)
    
    print(f"📍 Watermark para {table_name}: {last_watermark}")
    
    return last_watermark.isoformat() if isinstance(last_watermark, datetime) else str(last_watermark)


def extract_incremental(table_config: dict, **context):
    """
    Extrae datos incrementales desde el último watermark.
    """
    from extractors.postgres_extractor import PostgresExtractor
    
    ti = context["ti"]
    table_name = table_config["name"]
    
    # Obtener watermark
    watermark_str = ti.xcom_pull(task_ids=f"get_watermark_{table_name}")
    last_watermark = datetime.fromisoformat(watermark_str)
    
    extractor = PostgresExtractor(get_connection_string())
    
    print(f"📥 Extrayendo incrementales: {table_config['schema']}.{table_name}")
    print(f"   Desde: {last_watermark}")
    
    df = extractor.extract_incremental_by_timestamp(
        schema=table_config["schema"],
        table=table_name,
        timestamp_column=table_config["timestamp_column"],
        last_timestamp=last_watermark
    )
    
    extractor.close()
    
    if df.is_empty():
        print(f"ℹ️ No hay registros nuevos para {table_name}")
        return {"table_name": table_name, "row_count": 0, "records": []}
    
    records = df.to_dicts()
    print(f"✅ Extraídos {len(records)} registros incrementales")
    
    # Obtener nuevo watermark (máximo timestamp)
    max_ts = df[table_config["timestamp_column"]].max()
    
    return {
        "table_name": table_name,
        "row_count": len(records),
        "records": records,
        "new_watermark": max_ts.isoformat() if max_ts else None
    }


def check_has_data(table_name: str, **context):
    """
    Verifica si hay datos para procesar.
    Branch operator: decide si continuar o saltar.
    """
    ti = context["ti"]
    extract_result = ti.xcom_pull(task_ids=f"extract_{table_name}")
    
    if extract_result and extract_result.get("row_count", 0) > 0:
        return f"load_{table_name}"
    else:
        return f"skip_{table_name}"


def load_incremental(table_config: dict, **context):
    """
    Carga datos incrementales a Delta Lake.
    """
    from loaders.delta_loader import DeltaLoader
    import polars as pl
    
    ti = context["ti"]
    table_name = table_config["name"]
    
    extract_result = ti.xcom_pull(task_ids=f"extract_{table_name}")
    
    if not extract_result or not extract_result.get("records"):
        return {"status": "empty", "rows_loaded": 0}
    
    df = pl.DataFrame(extract_result["records"])
    
    bronze_path = os.getenv("BRONZE_PATH", "/opt/airflow/data/bronze")
    loader = DeltaLoader(bronze_path)
    
    print(f"📤 Cargando incrementales a Bronze: {table_name}")
    
    if table_config["mode"] == "merge":
        # MERGE (upsert): actualiza existentes, inserta nuevos
        result = loader.merge(
            df=df,
            table_path=table_name,
            merge_keys=[table_config["primary_key"]]
        )
    else:
        # APPEND: solo inserta nuevos
        result = loader.write(
            df=df,
            table_path=table_name,
            mode="append"
        )
    
    print(f"✅ Carga incremental completada: {table_name}")
    
    return result


def update_table_watermark(table_config: dict, **context):
    """
    Actualiza el watermark después de la carga exitosa.
    """
    from utils.watermark import WatermarkManager
    
    ti = context["ti"]
    table_name = table_config["name"]
    
    extract_result = ti.xcom_pull(task_ids=f"extract_{table_name}")
    
    if not extract_result or not extract_result.get("new_watermark"):
        print(f"ℹ️ No hay watermark que actualizar para {table_name}")
        return
    
    wm = WatermarkManager(
        storage_type="database",
        connection_string=get_connection_string()
    )
    
    new_watermark = datetime.fromisoformat(extract_result["new_watermark"])
    
    wm.set_watermark(
        table_name=table_name,
        value=new_watermark,
        rows_processed=extract_result["row_count"]
    )
    
    print(f"✅ Watermark actualizado: {table_name} = {new_watermark}")


def print_incremental_summary(**context):
    """Imprime resumen de la carga incremental."""
    ti = context["ti"]
    execution_date = context["execution_date"]
    
    print("\n" + "=" * 60)
    print("           RESUMEN DE CARGA INCREMENTAL")
    print("=" * 60)
    print(f"Ejecución: {execution_date}")
    print("-" * 60)
    
    total_rows = 0
    for table_config in INCREMENTAL_TABLES:
        table_name = table_config["name"]
        extract_result = ti.xcom_pull(task_ids=f"extract_{table_name}")
        
        if extract_result:
            rows = extract_result.get("row_count", 0)
            total_rows += rows
            status = "✅" if rows > 0 else "⏭️"
            print(f"{status} {table_name}: {rows} registros")
    
    print("-" * 60)
    print(f"Total procesado: {total_rows} registros")
    print("=" * 60 + "\n")


# Definición del DAG
with DAG(
    dag_id="03_incremental_load",
    default_args=default_args,
    description="Carga incremental de tablas transaccionales",
    schedule_interval="0 * * * *",  # Cada hora
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["etl", "incremental", "bronze"],
    max_active_runs=1,  # Solo una ejecución a la vez
) as dag:
    
    # Task inicial: simular datos (solo para demo)
    simulate = PythonOperator(
        task_id="simulate_new_data",
        python_callable=simulate_new_data,
    )
    
    # Crear tasks para cada tabla
    all_watermark_tasks = []
    
    for table_config in INCREMENTAL_TABLES:
        table_name = table_config["name"]
        
        # 1. Obtener watermark
        get_wm = PythonOperator(
            task_id=f"get_watermark_{table_name}",
            python_callable=get_watermark,
            op_kwargs={"table_name": table_name},
        )
        all_watermark_tasks.append(get_wm)
        
        # 2. Extraer incrementales
        extract = PythonOperator(
            task_id=f"extract_{table_name}",
            python_callable=extract_incremental,
            op_kwargs={"table_config": table_config},
        )
        
        # 3. Branch: verificar si hay datos
        check = BranchPythonOperator(
            task_id=f"check_{table_name}",
            python_callable=check_has_data,
            op_kwargs={"table_name": table_name},
        )
        
        # 4a. Cargar datos (si hay)
        load = PythonOperator(
            task_id=f"load_{table_name}",
            python_callable=load_incremental,
            op_kwargs={"table_config": table_config},
        )
        
        # 4b. Skip (si no hay datos)
        skip = EmptyOperator(
            task_id=f"skip_{table_name}",
        )
        
        # 5. Actualizar watermark
        update_wm = PythonOperator(
            task_id=f"update_watermark_{table_name}",
            python_callable=update_table_watermark,
            op_kwargs={"table_config": table_config},
            trigger_rule="none_failed_min_one_success",  # Ejecutar si load o skip completó
        )
        
        # Definir flujo
        simulate >> get_wm >> extract >> check
        check >> load >> update_wm
        check >> skip >> update_wm
    
    # Task final: resumen
    summary = PythonOperator(
        task_id="print_summary",
        python_callable=print_incremental_summary,
        trigger_rule="all_done",
    )
    
    # Conectar todos los update_watermark al summary
    for table_config in INCREMENTAL_TABLES:
        table_name = table_config["name"]
        dag.get_task(f"update_watermark_{table_name}") >> summary

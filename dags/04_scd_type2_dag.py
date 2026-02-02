"""
============================================
DAG 04: SCD Type 2 - Customers
============================================
Este DAG implementa Slowly Changing Dimensions Type 2:
- Mantiene historial completo de cambios
- Cada cambio genera una nueva versión del registro
- Campos: valid_from, valid_to, is_current, version

Ejemplo:
- Cliente cambia de ciudad Lima → Arequipa
- Se cierra el registro anterior (is_current=False, valid_to=ahora)
- Se crea nuevo registro (is_current=True, valid_from=ahora)

Ejecutar: Programado cada 6 horas (configurable)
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
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

# Configuración de la dimensión
DIM_CONFIG = {
    "name": "customers",
    "schema": "sales",
    "primary_key": "customer_id",
    "timestamp_column": "updated_at",
    # Columnas que activan SCD Type 2 cuando cambian
    "tracked_columns": [
        "customer_name",
        "email",
        "phone",
        "address",
        "city",
        "country",
        "customer_segment",
        "credit_limit"
    ],
    "target_table": "dim_customers"
}


def get_connection_string():
    """Obtiene string de conexión."""
    return (
        f"postgresql://{os.getenv('SOURCE_DB_USER')}:{os.getenv('SOURCE_DB_PASSWORD')}"
        f"@{os.getenv('SOURCE_DB_HOST')}:{os.getenv('SOURCE_DB_PORT')}"
        f"/{os.getenv('SOURCE_DB_NAME')}"
    )


def simulate_customer_changes(**context):
    """
    Simula cambios en clientes para demostración.
    En producción, los cambios vendrían de la fuente real.
    """
    from extractors.postgres_extractor import PostgresExtractor
    
    extractor = PostgresExtractor(get_connection_string())
    
    print("🎲 Simulando cambios en clientes...")
    
    # Simular 2-3 cambios en clientes
    for i in range(2):
        result = extractor.execute_query("SELECT sales.simulate_customer_change()")
        if not result.is_empty():
            print(f"  → Cliente modificado: {result[0, 0]}")
    
    extractor.close()
    print("✅ Cambios simulados")


def extract_source_customers(**context):
    """
    Extrae todos los clientes actuales de la fuente.
    """
    from extractors.postgres_extractor import PostgresExtractor
    
    extractor = PostgresExtractor(get_connection_string())
    
    print(f"📥 Extrayendo clientes de {DIM_CONFIG['schema']}.{DIM_CONFIG['name']}")
    
    df = extractor.extract_full(
        schema=DIM_CONFIG["schema"],
        table=DIM_CONFIG["name"]
    )
    
    extractor.close()
    
    if df.is_empty():
        print("⚠️ No se encontraron clientes")
        return {"row_count": 0, "records": []}
    
    records = df.to_dicts()
    print(f"✅ Extraídos {len(records)} clientes")
    
    return {
        "row_count": len(records),
        "records": records
    }


def load_target_dimension(**context):
    """
    Carga la dimensión actual desde Delta Lake.
    """
    from loaders.delta_loader import DeltaLoader
    
    silver_path = os.getenv("SILVER_PATH", "/opt/airflow/data/silver")
    loader = DeltaLoader(silver_path)
    
    target_table = DIM_CONFIG["target_table"]
    
    if not loader.table_exists(target_table):
        print(f"ℹ️ Dimensión {target_table} no existe, se creará nueva")
        return {"exists": False, "row_count": 0, "records": []}
    
    print(f"📥 Cargando dimensión existente: {target_table}")
    
    df = loader.read(target_table)
    
    if df.is_empty():
        return {"exists": True, "row_count": 0, "records": []}
    
    records = df.to_dicts()
    print(f"✅ Dimensión cargada: {len(records)} registros")
    
    return {
        "exists": True,
        "row_count": len(records),
        "records": records
    }


def detect_changes(**context):
    """
    Detecta cambios entre source y target.
    """
    from transformers.scd_transformer import SCDTransformer
    import polars as pl
    
    ti = context["ti"]
    
    source_result = ti.xcom_pull(task_ids="extract_source")
    target_result = ti.xcom_pull(task_ids="load_target")
    
    if not source_result or source_result["row_count"] == 0:
        return {"has_changes": False, "summary": "No source data"}
    
    source_df = pl.DataFrame(source_result["records"])
    
    if not target_result["exists"] or target_result["row_count"] == 0:
        # Primera carga - todos son nuevos
        print("📊 Primera carga de dimensión")
        return {
            "has_changes": True,
            "is_initial_load": True,
            "new_count": source_result["row_count"]
        }
    
    target_df = pl.DataFrame(target_result["records"])
    
    # Solo comparar con registros actuales
    if "is_current" in target_df.columns:
        current_target = target_df.filter(pl.col("is_current") == True)
    else:
        current_target = target_df
    
    transformer = SCDTransformer(primary_key=DIM_CONFIG["primary_key"])
    
    changes = transformer.detect_changes(
        source_df=source_df,
        target_df=current_target,
        compare_columns=DIM_CONFIG["tracked_columns"]
    )
    
    summary = changes["summary"]
    has_changes = summary["new_count"] > 0 or summary["updated_count"] > 0
    
    print(f"📊 Detección de cambios:")
    print(f"   Nuevos: {summary['new_count']}")
    print(f"   Actualizados: {summary['updated_count']}")
    print(f"   Sin cambios: {summary['unchanged_count']}")
    
    return {
        "has_changes": has_changes,
        "is_initial_load": False,
        **changes
    }


def check_has_changes(**context):
    """
    Branch: decide si aplicar SCD o saltar.
    """
    ti = context["ti"]
    changes = ti.xcom_pull(task_ids="detect_changes")
    
    if changes and changes.get("has_changes", False):
        return "apply_scd_type2"
    else:
        return "skip_scd"


def apply_scd_type2(**context):
    """
    Aplica transformación SCD Type 2.
    """
    from transformers.scd_transformer import SCDTransformer
    from loaders.delta_loader import DeltaLoader
    import polars as pl
    
    ti = context["ti"]
    
    source_result = ti.xcom_pull(task_ids="extract_source")
    target_result = ti.xcom_pull(task_ids="load_target")
    changes = ti.xcom_pull(task_ids="detect_changes")
    
    source_df = pl.DataFrame(source_result["records"])
    
    transformer = SCDTransformer(primary_key=DIM_CONFIG["primary_key"])
    
    if changes.get("is_initial_load", False):
        # Primera carga
        print("📝 Inicializando dimensión con SCD Type 2")
        target_df = pl.DataFrame()
    else:
        target_df = pl.DataFrame(target_result["records"])
    
    # Aplicar SCD Type 2
    result_df = transformer.apply_scd_type2(
        source_df=source_df,
        target_df=target_df,
        tracked_columns=DIM_CONFIG["tracked_columns"],
        effective_date=datetime.now()
    )
    
    # Guardar en Silver
    silver_path = os.getenv("SILVER_PATH", "/opt/airflow/data/silver")
    loader = DeltaLoader(silver_path)
    
    print(f"📤 Guardando dimensión SCD2: {DIM_CONFIG['target_table']}")
    
    save_result = loader.write(
        df=result_df,
        table_path=DIM_CONFIG["target_table"],
        mode="overwrite"  # SCD2 siempre reescribe la tabla completa
    )
    
    # Estadísticas
    current_count = len(result_df.filter(pl.col("is_current") == True))
    historical_count = len(result_df.filter(pl.col("is_current") == False))
    
    print(f"✅ Dimensión actualizada:")
    print(f"   Registros actuales: {current_count}")
    print(f"   Registros históricos: {historical_count}")
    print(f"   Total: {len(result_df)}")
    
    return {
        "total_records": len(result_df),
        "current_records": current_count,
        "historical_records": historical_count,
        "status": "success"
    }


def print_scd_summary(**context):
    """Imprime resumen del proceso SCD."""
    ti = context["ti"]
    
    changes = ti.xcom_pull(task_ids="detect_changes")
    scd_result = ti.xcom_pull(task_ids="apply_scd_type2")
    
    print("\n" + "=" * 60)
    print("         RESUMEN SCD TYPE 2 - CUSTOMERS")
    print("=" * 60)
    
    if changes:
        summary = changes.get("summary", {})
        print(f"Cambios detectados:")
        print(f"  → Nuevos: {summary.get('new_count', 0)}")
        print(f"  → Actualizados: {summary.get('updated_count', 0)}")
        print(f"  → Eliminados: {summary.get('deleted_count', 0)}")
        print(f"  → Sin cambios: {summary.get('unchanged_count', 0)}")
    
    if scd_result:
        print(f"\nEstado de la dimensión:")
        print(f"  → Registros actuales: {scd_result.get('current_records', 0)}")
        print(f"  → Registros históricos: {scd_result.get('historical_records', 0)}")
        print(f"  → Total: {scd_result.get('total_records', 0)}")
    
    print("=" * 60)
    print(f"Timestamp: {datetime.now().isoformat()}")
    print("=" * 60 + "\n")


# Definición del DAG
with DAG(
    dag_id="04_scd_type2_customers",
    default_args=default_args,
    description="SCD Type 2 para dimensión de clientes",
    schedule_interval="0 */6 * * *",  # Cada 6 horas
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["etl", "scd", "silver", "dimension"],
    max_active_runs=1,
) as dag:
    
    # Task 1: Simular cambios (solo para demo)
    simulate = PythonOperator(
        task_id="simulate_changes",
        python_callable=simulate_customer_changes,
    )
    
    # Task 2: Extraer clientes de la fuente
    extract_source = PythonOperator(
        task_id="extract_source",
        python_callable=extract_source_customers,
    )
    
    # Task 3: Cargar dimensión actual
    load_target = PythonOperator(
        task_id="load_target",
        python_callable=load_target_dimension,
    )
    
    # Task 4: Detectar cambios
    detect = PythonOperator(
        task_id="detect_changes",
        python_callable=detect_changes,
    )
    
    # Task 5: Branch - verificar si hay cambios
    check = BranchPythonOperator(
        task_id="check_changes",
        python_callable=check_has_changes,
    )
    
    # Task 6a: Aplicar SCD Type 2
    apply_scd = PythonOperator(
        task_id="apply_scd_type2",
        python_callable=apply_scd_type2,
    )
    
    # Task 6b: Skip
    skip = EmptyOperator(
        task_id="skip_scd",
    )
    
    # Task 7: Resumen
    summary = PythonOperator(
        task_id="print_summary",
        python_callable=print_scd_summary,
        trigger_rule="none_failed_min_one_success",
    )
    
    # Definir flujo
    simulate >> extract_source >> load_target >> detect >> check
    check >> apply_scd >> summary
    check >> skip >> summary

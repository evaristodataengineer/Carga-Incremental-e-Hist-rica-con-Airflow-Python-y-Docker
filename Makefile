# ============================================
# Makefile - Comandos Útiles
# ============================================
# Uso: make <comando>
# ============================================

.PHONY: help start stop restart logs clean build shell db-shell

# Colores
YELLOW := \033[1;33m
GREEN := \033[0;32m
NC := \033[0m

help: ## Muestra esta ayuda
	@echo "$(GREEN)Comandos disponibles:$(NC)"
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  $(YELLOW)%-15s$(NC) %s\n", $$1, $$2}'

start: ## Inicia todos los servicios
	@echo "🚀 Iniciando servicios..."
	docker compose up -d
	@echo "✅ Servicios iniciados"
	@echo "🌐 Airflow: http://localhost:8080"

stop: ## Detiene todos los servicios
	@echo "🛑 Deteniendo servicios..."
	docker compose down
	@echo "✅ Servicios detenidos"

restart: ## Reinicia todos los servicios
	@echo "🔄 Reiniciando servicios..."
	docker compose restart
	@echo "✅ Servicios reiniciados"

build: ## Reconstruye las imágenes Docker
	@echo "🐳 Construyendo imágenes..."
	docker compose build --no-cache
	@echo "✅ Imágenes construidas"

logs: ## Muestra logs de todos los servicios
	docker compose logs -f

logs-airflow: ## Muestra logs de Airflow
	docker compose logs -f airflow-webserver airflow-scheduler

logs-postgres: ## Muestra logs de PostgreSQL
	docker compose logs -f postgres

shell: ## Abre shell en contenedor de Airflow
	docker compose exec airflow-webserver bash

db-shell: ## Abre psql en PostgreSQL
	docker compose exec postgres psql -U airflow -d airflow

clean: ## Limpia todo (⚠️ BORRA DATOS)
	@echo "⚠️  Esto eliminará todos los datos. ¿Continuar? [y/N]" && read ans && [ $${ans:-N} = y ]
	docker compose down -v
	rm -rf logs/* data/bronze/* data/silver/* data/gold/*
	@echo "✅ Limpieza completada"

status: ## Muestra estado de los servicios
	docker compose ps

test-dag: ## Prueba sintaxis de los DAGs
	docker compose exec airflow-webserver airflow dags list-import-errors

trigger-setup: ## Ejecuta el DAG de setup
	docker compose exec airflow-webserver airflow dags trigger 01_setup_initial_data

trigger-fullload: ## Ejecuta el DAG de carga completa
	docker compose exec airflow-webserver airflow dags trigger 02_full_historical_load

trigger-incremental: ## Ejecuta el DAG de carga incremental
	docker compose exec airflow-webserver airflow dags trigger 03_incremental_load

trigger-scd: ## Ejecuta el DAG de SCD Type 2
	docker compose exec airflow-webserver airflow dags trigger 04_scd_type2_customers

# Comandos de desarrollo
dev-simulate-orders: ## Simula nuevas órdenes en PostgreSQL
	docker compose exec postgres psql -U airflow -d airflow -c "SELECT sales.simulate_new_order();"

dev-simulate-customers: ## Simula cambios en clientes
	docker compose exec postgres psql -U airflow -d airflow -c "SELECT sales.simulate_customer_change();"

dev-show-watermarks: ## Muestra watermarks actuales
	docker compose exec postgres psql -U airflow -d airflow -c "SELECT * FROM sales.watermarks;"

dev-show-orders: ## Muestra últimas órdenes
	docker compose exec postgres psql -U airflow -d airflow -c "SELECT * FROM sales.orders ORDER BY order_id DESC LIMIT 10;"

dev-show-delta: ## Muestra contenido de Delta Lake
	docker compose exec airflow-webserver python -c "import polars as pl; print(pl.read_delta('/opt/airflow/data/bronze/orders').head(10))"

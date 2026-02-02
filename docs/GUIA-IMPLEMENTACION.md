# 🚀 Guía Completa de Implementación

## Carga Incremental e Histórica con Airflow, Python y Docker

---

## 📑 Índice

1. [Introducción y Objetivos](#1-introducción-y-objetivos)
2. [Arquitectura del Proyecto](#2-arquitectura-del-proyecto)
3. [Prerrequisitos](#3-prerrequisitos)
4. [Instalación Paso a Paso](#4-instalación-paso-a-paso)
5. [Verificación de la Instalación](#5-verificación-de-la-instalación)
6. [Ejecución de los DAGs](#6-ejecución-de-los-dags)
7. [Explicación de Componentes](#7-explicación-de-componentes)
8. [Casos de Uso y Patrones](#8-casos-de-uso-y-patrones)
9. [Troubleshooting](#9-troubleshooting)
10. [Comandos Útiles](#10-comandos-útiles)

---

## 1. Introducción y Objetivos

### 1.1 ¿Qué construiremos?

Este proyecto implementa un sistema completo de ingesta de datos que incluye **carga histórica (Full Load)**, **carga incremental** y **Slowly Changing Dimensions Type 2 (SCD2)**. Todo ejecutándose localmente con Docker, sin necesidad de servicios en la nube.

### 1.2 Objetivos de Aprendizaje

Al completar este proyecto, serás capaz de:

- ✅ Comprender los patrones de carga de datos: Full Load vs Incremental
- ✅ Implementar CDC (Change Data Capture) simplificado
- ✅ Aplicar SCD Type 2 para mantener historial de dimensiones
- ✅ Orquestar pipelines con Apache Airflow
- ✅ Utilizar Delta Lake como formato de almacenamiento
- ✅ Containerizar soluciones con Docker Compose

### 1.3 ¿Por qué estas tecnologías?

| Tecnología | Justificación |
|------------|---------------|
| **Docker** | Ambiente reproducible, sin conflictos de dependencias, fácil de compartir |
| **Airflow** | Estándar de la industria para orquestación, scheduling, monitoreo visual |
| **PostgreSQL** | Base de datos relacional robusta, gratuita, simula sistemas transaccionales |
| **Delta Lake** | ACID transactions, Time Travel, MERGE operations, schema evolution |
| **Polars** | 10-100x más rápido que Pandas, sintaxis moderna, bajo consumo de memoria |

---

## 2. Arquitectura del Proyecto

### 2.1 Diagrama de Arquitectura

```
┌─────────────────────────────────────────────────────────────────┐
│                      DOCKER COMPOSE                              │
├─────────────┬──────────────┬──────────────┬────────────────────┤
│   Airflow   │  PostgreSQL  │    MinIO     │   Volúmenes        │
│  Webserver  │   (Source)   │  (S3 Local)  │  Persistentes      │
│  Scheduler  │              │              │                    │
│  Triggerer  │              │              │                    │
├─────────────┴──────────────┴──────────────┴────────────────────┤
│            Python: Polars + Delta-RS + SQLAlchemy               │
├─────────────────────────────────────────────────────────────────┤
│                    Delta Lake (Local Storage)                    │
│               Bronze → Silver → Gold (Medallion)                 │
└─────────────────────────────────────────────────────────────────┘
```

### 2.2 Flujo de Datos

1. **PostgreSQL (Fuente):** Contiene las tablas transaccionales (customers, orders, products)
2. **Airflow (Orquestador):** Programa y ejecuta los DAGs de extracción y carga
3. **Python/Polars (Procesamiento):** Extrae, transforma y aplica lógica de negocio
4. **Delta Lake (Destino):** Almacena datos en capas Bronze, Silver, Gold

### 2.3 Estructura de Carpetas

```
airflow-incremental-cdc/
├── docker-compose.yml      # Orquestación de servicios
├── Dockerfile              # Imagen personalizada de Airflow
├── requirements.txt        # Dependencias Python
├── .env                    # Variables de entorno
├── Makefile               # Comandos útiles
├── start.sh               # Script de inicio rápido
│
├── dags/                   # DAGs de Airflow
│   ├── 01_setup_dag.py
│   ├── 02_full_load_dag.py
│   ├── 03_incremental_dag.py
│   └── 04_scd_type2_dag.py
│
├── src/                    # Módulos Python reutilizables
│   ├── extractors/         # Extracción de datos
│   │   └── postgres_extractor.py
│   ├── loaders/            # Carga a Delta Lake
│   │   └── delta_loader.py
│   ├── transformers/       # Transformaciones SCD
│   │   └── scd_transformer.py
│   └── utils/              # Utilidades
│       └── watermark.py
│
├── init-scripts/           # SQL de inicialización
│   └── init-postgres.sql
│
├── data/                   # Delta Lake local
│   ├── bronze/
│   ├── silver/
│   └── gold/
│
└── config/
    └── settings.py
```

---

## 3. Prerrequisitos

### 3.1 Software Requerido

> ⚠️ **IMPORTANTE:** Solo necesitas Docker. Todo lo demás (Python, PostgreSQL, Airflow) viene incluido en los contenedores.

| Sistema | Requisito | Descarga |
|---------|-----------|----------|
| **Windows 10/11** | Docker Desktop 4.0+ | [docker.com/products/docker-desktop](https://docker.com/products/docker-desktop) |
| **macOS** | Docker Desktop 4.0+ | [docker.com/products/docker-desktop](https://docker.com/products/docker-desktop) |
| **Linux** | Docker + Docker Compose V2 | [docs.docker.com/engine/install](https://docs.docker.com/engine/install) |

### 3.2 Recursos de Hardware Recomendados

- **RAM:** Mínimo 8GB, recomendado 16GB
- **Disco:** 5GB libres para imágenes y datos
- **CPU:** 4 cores recomendado

### 3.3 Verificación de Docker

Ejecuta estos comandos para verificar que Docker está instalado correctamente:

```bash
# Verificar versión de Docker
docker --version

# Verificar Docker Compose
docker compose version

# Verificar que Docker está corriendo
docker ps
```

**Resultado esperado:** Deberías ver las versiones de Docker (20.10+) y Docker Compose (2.0+)

### 3.4 Configuración de Docker Desktop (Windows/Mac)

1. Abre Docker Desktop
2. Ve a **Settings** (Configuración)
3. En **Resources > Advanced**, asigna al menos **4GB de RAM**
4. Aplica los cambios y reinicia Docker

---

## 4. Instalación Paso a Paso

### Paso 1: Descargar y Descomprimir el Proyecto

**Windows (PowerShell):**
```powershell
Expand-Archive airflow-incremental-cdc.zip -DestinationPath .
cd airflow-incremental-cdc
```

**macOS / Linux:**
```bash
unzip airflow-incremental-cdc.zip
cd airflow-incremental-cdc
```

✅ **Verificación:** Ejecuta `ls` o `dir` y confirma que ves: `docker-compose.yml`, `dags/`, `src/`

---

### Paso 2: Configurar Permisos (Solo Linux/Mac)

Este paso es necesario para que Airflow pueda escribir logs y datos:

```bash
# Agregar tu UID al archivo .env
echo "AIRFLOW_UID=$(id -u)" >> .env

# Dar permisos a las carpetas
chmod -R 777 logs data

# Hacer ejecutable el script de inicio
chmod +x start.sh
```

> 📝 **Nota para Windows:** Este paso NO es necesario en Windows.

---

### Paso 3: Construir las Imágenes Docker

> ⚠️ **IMPORTANTE:** Este paso puede tomar 5-10 minutos la primera vez.

```bash
# Construir imágenes (toma ~5 minutos la primera vez)
docker compose build

# Verificar que las imágenes se crearon
docker images | grep airflow
```

✅ **Verificación:** Deberías ver una imagen con nombre que contiene `airflow-incremental-cdc`

---

### Paso 4: Iniciar los Servicios

```bash
# Iniciar todos los servicios en segundo plano
docker compose up -d

# Ver el estado de los contenedores
docker compose ps
```

✅ **Verificación:** Deberías ver **5 contenedores** con STATUS `Up` o `healthy`:

- ✅ postgres
- ✅ minio
- ✅ airflow-webserver
- ✅ airflow-scheduler
- ✅ airflow-triggerer

---

### Paso 5: Esperar la Inicialización

Airflow necesita unos segundos para inicializarse completamente:

```bash
# Esperar 30 segundos para que Airflow esté listo

# Windows
ping -n 30 localhost > nul

# macOS/Linux
sleep 30

# Verificar que el webserver responde
curl http://localhost:8080/health
```

✅ **Verificación:** El endpoint `/health` debe devolver: `{"status": "healthy"}`

---

### Paso 6: Acceder a las Interfaces Web

| Servicio | URL | Usuario | Password |
|----------|-----|---------|----------|
| **Airflow** | http://localhost:8080 | `airflow` | `airflow` |
| **MinIO Console** | http://localhost:9001 | `minioadmin` | `minioadmin` |

✅ **Verificación Final:** Abre http://localhost:8080 en tu navegador. Deberías ver la pantalla de login de Airflow.

---

## 5. Verificación de la Instalación

### 5.1 Checklist de Verificación

Marca cada ítem conforme lo verificas:

- [ ] Docker está corriendo (`docker ps` funciona)
- [ ] Los 5 contenedores están `Up` o `healthy`
- [ ] Airflow responde en http://localhost:8080
- [ ] Puedo hacer login con airflow/airflow
- [ ] Veo los 4 DAGs en la lista
- [ ] MinIO responde en http://localhost:9001

### 5.2 Verificar Conexión a PostgreSQL

Ejecuta este comando para confirmar que PostgreSQL tiene los datos de ejemplo:

```bash
docker compose exec postgres psql -U airflow -d airflow -c "
SELECT 
  'customers' as tabla, COUNT(*) as registros FROM sales.customers
UNION ALL
SELECT 'products', COUNT(*) FROM sales.products
UNION ALL
SELECT 'orders', COUNT(*) FROM sales.orders
UNION ALL
SELECT 'order_items', COUNT(*) FROM sales.order_items;
"
```

**Resultado esperado:**

| Tabla | Registros (aprox) |
|-------|-------------------|
| customers | 10 |
| products | 15 |
| orders | 15+ |
| order_items | 20+ |

### 5.3 Verificar que los DAGs se Cargaron

```bash
# Listar DAGs disponibles
docker compose exec airflow-webserver airflow dags list

# Verificar errores de importación
docker compose exec airflow-webserver airflow dags list-import-errors
```

✅ **Verificación:** Deberías ver 4 DAGs y ningún error de importación.

---

## 6. Ejecución de los DAGs

> ⚠️ **IMPORTANTE:** Ejecuta los DAGs en el orden indicado para que funcionen correctamente.

### 6.1 DAG 01: Setup Inicial

**Propósito:** Valida conexiones, crea estructura de carpetas y genera datos de ejemplo adicionales.

**Pasos para ejecutar:**

1. Abre Airflow en http://localhost:8080
2. Busca el DAG `01_setup_initial_data` en la lista
3. Activa el toggle a la izquierda del nombre (debe ponerse azul)
4. Haz clic en el botón de **Play** (▶) a la derecha
5. Selecciona **"Trigger DAG"** en el menú
6. Espera a que todos los tasks se pongan en verde (success)

- **Tiempo estimado:** 30 segundos
- ✅ **Resultado esperado:** 4 tasks en verde (success)

---

### 6.2 DAG 02: Carga Histórica Completa (Full Load)

**Propósito:** Extrae TODOS los datos de PostgreSQL y los carga a Delta Lake (capa Bronze).

**Pasos:**

1. Activa el DAG `02_full_historical_load`
2. Ejecuta con el botón Play
3. Observa el progreso en la vista "Grid" o "Graph"

- **Tiempo estimado:** 1-2 minutos
- ✅ **Resultado esperado:** 10 tasks en verde. Datos cargados en `data/bronze/`

---

### 6.3 DAG 03: Carga Incremental

**Propósito:** Extrae SOLO los registros nuevos o modificados desde la última ejecución.

**Pasos:**

1. Activa el DAG `03_incremental_load`
2. Ejecuta manualmente la primera vez
3. **Nota:** Este DAG se ejecuta automáticamente cada hora

- **Tiempo estimado:** 30 segundos - 1 minuto
- ✅ **Resultado esperado:** Tasks en verde. Algunos pueden ser "skipped" si no hay datos nuevos.

---

### 6.4 DAG 04: SCD Type 2 - Customers

**Propósito:** Mantiene historial completo de cambios en la tabla de clientes.

**Pasos:**

1. Activa el DAG `04_scd_type2_customers`
2. Ejecuta manualmente
3. **Nota:** Se ejecuta automáticamente cada 6 horas

- **Tiempo estimado:** 30 segundos - 1 minuto
- ✅ **Resultado esperado:** Dimensión creada en `data/silver/dim_customers` con campos SCD2

---

## 7. Explicación de Componentes

### 7.1 Módulo: PostgresExtractor

**Ubicación:** `src/extractors/postgres_extractor.py`

Este módulo se encarga de extraer datos desde PostgreSQL. Soporta tres modos:

| Método | Descripción |
|--------|-------------|
| `extract_full()` | Extrae TODOS los registros de una tabla. Útil para primera carga. |
| `extract_incremental_by_timestamp()` | Extrae registros donde `updated_at > último_watermark` |
| `extract_incremental_by_id()` | Extrae registros donde `id > último_id_procesado` |

### 7.2 Módulo: DeltaLoader

**Ubicación:** `src/loaders/delta_loader.py`

Maneja la escritura a Delta Lake con operaciones transaccionales:

| Método | Descripción |
|--------|-------------|
| `write(mode='overwrite')` | Sobrescribe toda la tabla. Usado en Full Load. |
| `write(mode='append')` | Agrega registros sin tocar los existentes. |
| `merge()` | UPSERT: actualiza existentes, inserta nuevos. |
| `read(version=N)` | Time Travel: lee una versión específica de la tabla. |

### 7.3 Módulo: SCDTransformer

**Ubicación:** `src/transformers/scd_transformer.py`

Implementa los patrones de Slowly Changing Dimensions:

**SCD Type 1 (Sobrescritura):**
- El registro antiguo se sobrescribe con el nuevo
- Se pierde el historial de cambios
- Útil para datos que no requieren auditoría histórica

**SCD Type 2 (Historial Completo):**
- Se mantiene el registro antiguo con `valid_to = fecha_cambio`
- Se crea nuevo registro con `valid_from = fecha_cambio`
- Campo `is_current` indica cuál es la versión vigente
- Permite consultas históricas (Time Travel conceptual)

### 7.4 Módulo: WatermarkManager

**Ubicación:** `src/utils/watermark.py`

Gestiona los puntos de control (watermarks) para carga incremental:

- `get_watermark(table)`: Obtiene el último valor procesado
- `set_watermark(table, value)`: Actualiza el watermark después de procesar

Soporta almacenamiento en base de datos o archivo JSON local.

---

## 8. Casos de Uso y Patrones

### 8.1 Cuándo usar cada patrón de carga

| Patrón | Usar cuando... | Ejemplos |
|--------|----------------|----------|
| **Full Load** | Tabla pequeña (<100K filas), primera carga, datos de referencia | Países, categorías, tipos de producto |
| **Incremental Timestamp** | Tabla grande con columna `updated_at`, registros modificables | Órdenes, facturas, usuarios |
| **Incremental ID** | Tablas append-only, logs, eventos | Logs de auditoría, eventos, transacciones |
| **SCD Type 1** | No se necesita historial, solo valor actual | Correcciones de errores, datos maestros simples |
| **SCD Type 2** | Se requiere historial completo de cambios | Clientes, empleados, productos (precio) |

### 8.2 Arquitectura Medallion (Bronze/Silver/Gold)

| Capa | Propósito | Ejemplo en el Proyecto |
|------|-----------|------------------------|
| 🥉 **Bronze** | Datos crudos, tal cual vienen de la fuente. Sin transformación. | `data/bronze/orders`, `data/bronze/customers` |
| 🥈 **Silver** | Datos limpios, validados, con estructura definida. Dimensiones SCD. | `data/silver/dim_customers` (con SCD2) |
| 🥇 **Gold** | Datos agregados, métricas, listos para consumo analítico. | `data/gold/ventas_diarias` (por implementar) |

### 8.3 Ejemplo Práctico: Seguimiento de Cambio de Cliente

Supongamos que un cliente cambia de ciudad: **Lima → Arequipa**

**Antes del cambio (registro único):**

| customer_id | name | city | valid_from | valid_to | is_current |
|-------------|------|------|------------|----------|------------|
| 1 | María | Lima | 2025-01-01 | 9999-12-31 | true |

**Después del cambio (dos registros):**

| customer_id | name | city | valid_from | valid_to | is_current |
|-------------|------|------|------------|----------|------------|
| 1 | María | Lima | 2025-01-01 | 2025-06-15 | false |
| 1 | María | Arequipa | 2025-06-15 | 9999-12-31 | true |

---

## 9. Troubleshooting

### 9.1 Errores Comunes y Soluciones

#### Error: "Permission denied" en Linux/Mac

```bash
# Solución:
sudo chmod -R 777 logs data
echo "AIRFLOW_UID=$(id -u)" >> .env
```

#### Error: "Port 8080 already in use"

```bash
# Ver qué proceso usa el puerto
# Linux/Mac:
lsof -i :8080

# Windows:
netstat -ano | findstr :8080

# Solución: detener el proceso o cambiar puerto en docker-compose.yml
```

#### Error: Airflow no inicia / Container exits

```bash
# Ver logs detallados
docker compose logs airflow-webserver
docker compose logs airflow-scheduler

# Reiniciar desde cero
docker compose down -v
docker compose up -d
```

#### Error: DAG no aparece en la interfaz

```bash
# Verificar errores de sintaxis en los DAGs
docker compose exec airflow-webserver airflow dags list-import-errors

# Forzar recarga de DAGs
docker compose restart airflow-scheduler
```

#### Error: "Module not found" en los DAGs

```bash
# Verificar que PYTHONPATH está configurado
docker compose exec airflow-webserver bash -c "echo $PYTHONPATH"

# Debe mostrar: /opt/airflow/src

# Si no, reconstruir la imagen
docker compose build --no-cache
```

#### Error: Conexión a PostgreSQL falla

```bash
# Verificar que PostgreSQL está corriendo
docker compose ps postgres

# Verificar conexión manualmente
docker compose exec postgres psql -U airflow -d airflow -c "SELECT 1;"

# Ver logs de PostgreSQL
docker compose logs postgres
```

### 9.2 Resetear el Proyecto Completamente

> ⚠️ **ADVERTENCIA:** Esto eliminará TODOS los datos y volúmenes.

```bash
# Detener y eliminar todo
docker compose down -v

# Limpiar carpetas locales
rm -rf logs/* data/bronze/* data/silver/* data/gold/*

# Reconstruir e iniciar
docker compose build
docker compose up -d
```

---

## 10. Comandos Útiles

### 10.1 Comandos Docker Compose

| Comando | Descripción |
|---------|-------------|
| `docker compose up -d` | Iniciar todos los servicios |
| `docker compose down` | Detener todos los servicios |
| `docker compose ps` | Ver estado de los servicios |
| `docker compose logs -f [servicio]` | Ver logs en tiempo real |
| `docker compose restart [servicio]` | Reiniciar un servicio |
| `docker compose exec [servicio] bash` | Entrar al contenedor |

### 10.2 Comandos Airflow CLI

| Comando | Descripción |
|---------|-------------|
| `airflow dags list` | Listar todos los DAGs |
| `airflow dags trigger [dag_id]` | Ejecutar un DAG manualmente |
| `airflow dags list-import-errors` | Ver errores en los DAGs |
| `airflow tasks test [dag] [task] [date]` | Probar un task específico |

### 10.3 Comandos Make (si usas el Makefile)

| Comando | Descripción |
|---------|-------------|
| `make start` | Inicia todos los servicios |
| `make stop` | Detiene todos los servicios |
| `make logs` | Ver logs de todos los servicios |
| `make shell` | Entrar al contenedor de Airflow |
| `make db-shell` | Entrar a PostgreSQL |
| `make trigger-setup` | Ejecutar DAG de setup |
| `make dev-simulate-orders` | Simular nuevas órdenes |
| `make clean` | Limpiar todo (⚠️ borra datos) |

---

## 📚 Recursos Adicionales

- [Documentación de Apache Airflow](https://airflow.apache.org/docs/)
- [Delta Lake Documentation](https://delta.io/)
- [Polars User Guide](https://pola.rs/)
- [Docker Compose Reference](https://docs.docker.com/compose/)

---

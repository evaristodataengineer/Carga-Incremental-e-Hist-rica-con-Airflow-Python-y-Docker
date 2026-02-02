<p align="center">
  <img src="https://img.shields.io/badge/Airflow-2.8-017CEE?style=for-the-badge&logo=apache-airflow&logoColor=white" alt="Airflow"/>
  <img src="https://img.shields.io/badge/Python-3.11-3776AB?style=for-the-badge&logo=python&logoColor=white" alt="Python"/>
  <img src="https://img.shields.io/badge/PostgreSQL-15-336791?style=for-the-badge&logo=postgresql&logoColor=white" alt="PostgreSQL"/>
  <img src="https://img.shields.io/badge/Delta_Lake-0.15-00ADD8?style=for-the-badge&logo=delta&logoColor=white" alt="Delta Lake"/>
  <img src="https://img.shields.io/badge/Docker-Compose-2496ED?style=for-the-badge&logo=docker&logoColor=white" alt="Docker"/>
</p>

<h1 align="center">🚀 Carga Incremental e Histórica</h1>
<h3 align="center">Airflow + Python + Delta Lake + Docker</h3>

<p align="center">
  <strong>Sistema completo de ingesta de datos con patrones de carga Full Load, Incremental y SCD Type 2</strong>
</p>

<p align="center">
  <a href="#-características">Características</a> •
  <a href="#-inicio-rápido">Inicio Rápido</a> •
  <a href="#-arquitectura">Arquitectura</a> •
  <a href="#-dags-disponibles">DAGs</a> •
  <a href="#-documentación">Documentación</a>
</p>

---

## 📋 Descripción

Este proyecto implementa un **pipeline de datos completo** para aprender y practicar los patrones más comunes de ingesta de datos en Data Engineering:

- **Full Load**: Carga histórica completa
- **Incremental Load**: Solo datos nuevos/modificados  
- **SCD Type 2**: Slowly Changing Dimensions con historial

Todo ejecutándose **100% local** con Docker, sin necesidad de servicios en la nube.

## ✨ Características

| Característica | Descripción |
|----------------|-------------|
| 🐳 **Containerizado** | Todo corre en Docker, sin instalar dependencias |
| 📊 **Delta Lake** | Formato moderno con ACID, Time Travel y MERGE |
| 🔄 **Orquestación** | Apache Airflow con DAGs listos para usar |
| 🏗️ **Medallion Architecture** | Bronze → Silver → Gold |
| 📝 **Código Modular** | Extractors, Loaders, Transformers reutilizables |
| 🎓 **Educativo** | Ideal para aprender Data Engineering |

## 🚀 Inicio Rápido

### Prerrequisitos

Solo necesitas **Docker Desktop** instalado:
- [Windows/Mac](https://docker.com/products/docker-desktop)
- [Linux](https://docs.docker.com/engine/install/)

### Instalación en 5 minutos

```bash
# 1. Clonar el repositorio
git clone https://github.com/tu-usuario/airflow-incremental-cdc.git
cd airflow-incremental-cdc

# 2. (Solo Linux/Mac) Configurar permisos
echo "AIRFLOW_UID=$(id -u)" >> .env
chmod -R 777 logs data

# 3. Construir e iniciar
docker compose build
docker compose up -d

# 4. Esperar inicialización (~30 segundos)
sleep 30

# 5. ¡Listo! Abre en tu navegador
# Airflow: http://localhost:8080 (airflow/airflow)
```

### O usa el script de inicio:

```bash
./start.sh
```

## 🏗️ Arquitectura

```
┌─────────────────────────────────────────────────────────────────┐
│                      DOCKER COMPOSE                              │
├─────────────┬──────────────┬──────────────┬────────────────────┤
│   Airflow   │  PostgreSQL  │    MinIO     │   Volúmenes        │
│  Webserver  │   (Source)   │  (S3 Local)  │  Persistentes      │
│  Scheduler  │              │              │                    │
├─────────────┴──────────────┴──────────────┴────────────────────┤
│            Python: Polars + Delta-RS + SQLAlchemy               │
├─────────────────────────────────────────────────────────────────┤
│                    Delta Lake (Local Storage)                    │
│               Bronze → Silver → Gold (Medallion)                 │
└─────────────────────────────────────────────────────────────────┘
```

### Stack Tecnológico

| Componente | Tecnología | Versión |
|------------|------------|---------|
| Orquestación | Apache Airflow | 2.8.1 |
| Base de Datos | PostgreSQL | 15 |
| Procesamiento | Polars | 1.0.0 |
| Almacenamiento | Delta Lake | 0.15.0 |
| Object Storage | MinIO | Latest |
| Containerización | Docker Compose | V2 |

## 📁 Estructura del Proyecto

```
airflow-incremental-cdc/
├── 📄 docker-compose.yml    # Servicios Docker
├── 📄 Dockerfile            # Imagen de Airflow personalizada
├── 📄 requirements.txt      # Dependencias Python
├── 📄 Makefile              # Comandos útiles
│
├── 📂 dags/                 # DAGs de Airflow
│   ├── 01_setup_dag.py
│   ├── 02_full_load_dag.py
│   ├── 03_incremental_dag.py
│   └── 04_scd_type2_dag.py
│
├── 📂 src/                  # Módulos Python
│   ├── extractors/          # Extracción de datos
│   ├── loaders/             # Carga a Delta Lake
│   ├── transformers/        # Lógica SCD
│   └── utils/               # Watermarks, configs
│
├── 📂 init-scripts/         # SQL de inicialización
├── 📂 data/                 # Delta Lake local
│   ├── bronze/
│   ├── silver/
│   └── gold/
│
└── 📂 docs/                 # Documentación
    └── GUIA-IMPLEMENTACION.md
```

## 🔄 DAGs Disponibles

| DAG | Descripción | Schedule |
|-----|-------------|----------|
| `01_setup_initial_data` | Valida conexiones y genera datos de ejemplo | Manual |
| `02_full_historical_load` | Carga completa de todas las tablas a Bronze | Manual |
| `03_incremental_load` | Carga incremental por timestamp | `@hourly` |
| `04_scd_type2_customers` | Dimensión de clientes con historial | `0 */6 * * *` |

### Orden de Ejecución

```
01_setup  →  02_full_load  →  03_incremental
                           →  04_scd_type2
```

## 💻 Comandos Útiles

### Docker Compose

```bash
docker compose up -d          # Iniciar servicios
docker compose down           # Detener servicios
docker compose logs -f        # Ver logs
docker compose ps             # Estado de contenedores
```

### Makefile

```bash
make start                    # Iniciar todo
make stop                     # Detener todo
make shell                    # Entrar a Airflow
make db-shell                 # Entrar a PostgreSQL
make trigger-setup            # Ejecutar DAG setup
make dev-simulate-orders      # Generar órdenes de prueba
make clean                    # Limpiar todo (⚠️ borra datos)
```

### Airflow CLI

```bash
# Dentro del contenedor
docker compose exec airflow-webserver bash

# Comandos Airflow
airflow dags list
airflow dags trigger 01_setup_initial_data
airflow dags list-import-errors
```

## 📊 Acceso a las Interfaces

| Servicio | URL | Credenciales |
|----------|-----|--------------|
| **Airflow** | http://localhost:8080 | `airflow` / `airflow` |
| **MinIO** | http://localhost:9001 | `minioadmin` / `minioadmin` |
| **PostgreSQL** | localhost:5432 | `airflow` / `airflow` |

## 📚 Documentación

- [📖 Guía de Implementación Completa](docs/GUIA-IMPLEMENTACION.md)
- [🔧 Troubleshooting](docs/GUIA-IMPLEMENTACION.md#9-troubleshooting)
- [📋 Comandos de Referencia](docs/GUIA-IMPLEMENTACION.md#10-comandos-útiles)

## 🎓 Casos de Uso Educativos

Este proyecto es ideal para aprender:

1. **Patrones de Ingesta de Datos**
   - Full Load vs Incremental
   - CDC (Change Data Capture)
   - Watermarks y checkpoints

2. **Data Warehousing**
   - Slowly Changing Dimensions (SCD)
   - Arquitectura Medallion

3. **Herramientas Modernas**
   - Apache Airflow
   - Delta Lake
   - Polars

4. **DevOps/MLOps**
   - Docker Compose
   - Contenedorización
   - Configuración como código

## 🐛 Troubleshooting

<details>
<summary><b>Error: Permission denied (Linux/Mac)</b></summary>

```bash
sudo chmod -R 777 logs data
echo "AIRFLOW_UID=$(id -u)" >> .env
```
</details>

<details>
<summary><b>Error: Port 8080 already in use</b></summary>

```bash
# Ver qué usa el puerto
lsof -i :8080

# O cambiar puerto en docker-compose.yml
```
</details>

<details>
<summary><b>DAG no aparece en Airflow</b></summary>

```bash
docker compose exec airflow-webserver airflow dags list-import-errors
docker compose restart airflow-scheduler
```
</details>

<details>
<summary><b>Resetear todo desde cero</b></summary>

```bash
docker compose down -v
rm -rf logs/* data/bronze/* data/silver/* data/gold/*
docker compose build
docker compose up -d
```
</details>

## 🤝 Contribuciones

¡Las contribuciones son bienvenidas! Por favor:

1. Fork el proyecto
2. Crea tu feature branch (`git checkout -b feature/AmazingFeature`)
3. Commit tus cambios (`git commit -m 'Add: nueva característica'`)
4. Push al branch (`git push origin feature/AmazingFeature`)
5. Abre un Pull Request

## 📝 Licencia

Este proyecto es de uso educativo libre. Siéntete libre de usarlo, modificarlo y compartirlo.

## 👤 Autor

**Evaristo** - Data Engineer

---

<p align="center">
  <sub>⭐ Si este proyecto te fue útil, considera darle una estrella en GitHub</sub>
</p>

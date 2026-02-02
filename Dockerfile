# ============================================
# Dockerfile para Airflow con Delta Lake
# ============================================
FROM apache/airflow:2.8.1-python3.11

# Cambiar a usuario root para instalar dependencias del sistema
USER root

# Instalar dependencias del sistema necesarias
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    libpq-dev \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

# Volver al usuario airflow
USER airflow

# Copiar requirements
COPY requirements.txt /tmp/requirements.txt

# Instalar dependencias de Python
RUN pip install --no-cache-dir -r /tmp/requirements.txt

# Copiar módulos src al contenedor
COPY --chown=airflow:root src/ /opt/airflow/src/

# Agregar src al PYTHONPATH
ENV PYTHONPATH="${PYTHONPATH}:/opt/airflow/src"

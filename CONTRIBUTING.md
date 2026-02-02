# 🤝 Guía de Contribución

¡Gracias por tu interés en contribuir a este proyecto! Este documento te guiará sobre cómo puedes ayudar.

## 📋 Tabla de Contenidos

- [Código de Conducta](#código-de-conducta)
- [¿Cómo puedo contribuir?](#cómo-puedo-contribuir)
- [Configuración del Entorno](#configuración-del-entorno)
- [Estilo de Código](#estilo-de-código)
- [Proceso de Pull Request](#proceso-de-pull-request)

---

## 📜 Código de Conducta

Este proyecto sigue un código de conducta que todos los participantes deben respetar:

- **Sé respetuoso**: Trata a todos con respeto y consideración
- **Sé constructivo**: Las críticas deben ser constructivas y orientadas a mejorar
- **Sé inclusivo**: Acepta las diferentes perspectivas y experiencias
- **Sé paciente**: Especialmente con quienes están aprendiendo

---

## 🎯 ¿Cómo puedo contribuir?

### 🐛 Reportar Bugs

Si encuentras un bug:

1. Verifica que no haya sido reportado antes en [Issues](../../issues)
2. Crea un nuevo issue usando la plantilla de bug report
3. Incluye:
   - Descripción clara del problema
   - Pasos para reproducirlo
   - Comportamiento esperado vs actual
   - Capturas de pantalla si aplica
   - Tu entorno (OS, versión de Docker, etc.)

### 💡 Sugerir Mejoras

Tienes una idea para mejorar el proyecto:

1. Verifica que no exista una sugerencia similar
2. Crea un issue con la etiqueta `enhancement`
3. Describe:
   - El problema que resuelve
   - La solución propuesta
   - Alternativas consideradas

### 📝 Mejorar Documentación

La documentación siempre puede mejorar:

- Corregir errores ortográficos o gramaticales
- Agregar ejemplos adicionales
- Mejorar explicaciones confusas
- Traducir documentación

### 💻 Contribuir Código

#### Áreas donde puedes contribuir:

- [ ] Agregar nuevos DAGs (ej: carga de otras fuentes)
- [ ] Implementar capa Gold con agregaciones
- [ ] Agregar tests unitarios
- [ ] Mejorar manejo de errores
- [ ] Optimizar performance
- [ ] Agregar soporte para otras bases de datos

---

## ⚙️ Configuración del Entorno

### 1. Fork y Clone

```bash
# Fork el repositorio en GitHub

# Clone tu fork
git clone https://github.com/TU-USUARIO/airflow-incremental-cdc.git
cd airflow-incremental-cdc

# Agrega el repo original como upstream
git remote add upstream https://github.com/USUARIO-ORIGINAL/airflow-incremental-cdc.git
```

### 2. Crear Branch

```bash
# Actualizar main
git checkout main
git pull upstream main

# Crear branch para tu feature
git checkout -b feature/mi-nueva-feature
```

### 3. Configurar Entorno de Desarrollo

```bash
# Iniciar servicios
docker compose up -d

# Verificar que todo funciona
docker compose ps

# Ejecutar DAG de setup
docker compose exec airflow-webserver airflow dags trigger 01_setup_initial_data
```

---

## 🎨 Estilo de Código

### Python

Seguimos [PEP 8](https://pep8.org/) con algunas adiciones:

```python
# Imports ordenados
import os
import sys
from datetime import datetime
from typing import Optional, List

import polars as pl
from sqlalchemy import create_engine

# Docstrings en formato Google
def extract_data(table_name: str, limit: Optional[int] = None) -> pl.DataFrame:
    """
    Extrae datos de una tabla.
    
    Args:
        table_name: Nombre de la tabla a extraer
        limit: Límite de registros (None = sin límite)
        
    Returns:
        DataFrame con los datos extraídos
        
    Raises:
        ConnectionError: Si no se puede conectar a la base de datos
    """
    pass

# Type hints siempre que sea posible
# Nombres descriptivos en snake_case
# Máximo 88 caracteres por línea
```

### DAGs de Airflow

```python
# Imports al inicio
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator

# Argumentos por defecto centralizados
default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "email_on_failure": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

# DAG con documentación
with DAG(
    dag_id="nombre_descriptivo",
    default_args=default_args,
    description="Descripción clara del propósito",
    schedule_interval="@daily",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=["etl", "categoria"],
) as dag:
    pass
```

### Commits

Usamos [Conventional Commits](https://www.conventionalcommits.org/):

```
feat: agregar soporte para MySQL
fix: corregir error de conexión timeout
docs: actualizar guía de instalación
refactor: simplificar lógica de watermarks
test: agregar tests para delta_loader
chore: actualizar dependencias
```

---

## 🔄 Proceso de Pull Request

### 1. Antes de crear el PR

```bash
# Asegurar que tu branch está actualizado
git fetch upstream
git rebase upstream/main

# Verificar que los DAGs funcionan
docker compose exec airflow-webserver airflow dags list-import-errors

# Ejecutar los DAGs manualmente para probar
```

### 2. Crear el Pull Request

1. Push tu branch a tu fork:
   ```bash
   git push origin feature/mi-nueva-feature
   ```

2. Ve a GitHub y crea un Pull Request

3. Completa la plantilla del PR:
   - Descripción de los cambios
   - Issue relacionado (si aplica)
   - Tipo de cambio (feature, fix, docs, etc.)
   - Checklist de verificación

### 3. Revisión

- Un mantenedor revisará tu PR
- Puede solicitar cambios - es normal y constructivo
- Una vez aprobado, se hará merge

### 4. Después del Merge

```bash
# Actualizar tu main local
git checkout main
git pull upstream main

# Eliminar tu branch
git branch -d feature/mi-nueva-feature
git push origin --delete feature/mi-nueva-feature
```

---

## ❓ ¿Preguntas?

Si tienes dudas:

1. Revisa la [documentación](docs/)
2. Busca en [Issues](../../issues) existentes
3. Crea un issue con la etiqueta `question`

---

¡Gracias por contribuir! 🙏

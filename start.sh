#!/bin/bash
# ============================================
# Script de Inicio Rápido
# ============================================
# Uso: ./start.sh
# ============================================

set -e

echo "╔═══════════════════════════════════════════════════════════╗"
echo "║     AIRFLOW + DELTA LAKE - CARGA INCREMENTAL E HISTÓRICA  ║"
echo "╚═══════════════════════════════════════════════════════════╝"
echo ""

# Colores
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

# Verificar Docker
if ! command -v docker &> /dev/null; then
    echo "❌ Docker no está instalado. Por favor instala Docker Desktop."
    exit 1
fi

echo -e "${GREEN}✓${NC} Docker encontrado"

# Verificar Docker Compose
if ! docker compose version &> /dev/null; then
    echo "❌ Docker Compose no está disponible."
    exit 1
fi

echo -e "${GREEN}✓${NC} Docker Compose encontrado"

# Configurar AIRFLOW_UID para Linux
if [[ "$OSTYPE" == "linux-gnu"* ]]; then
    echo "AIRFLOW_UID=$(id -u)" >> .env
    echo -e "${GREEN}✓${NC} AIRFLOW_UID configurado"
fi

# Crear carpetas necesarias
echo ""
echo "📁 Creando estructura de carpetas..."
mkdir -p logs data/{bronze,silver,gold} plugins
chmod -R 777 logs data 2>/dev/null || true

echo -e "${GREEN}✓${NC} Carpetas creadas"

# Construir imágenes
echo ""
echo "🐳 Construyendo imágenes Docker (esto puede tomar unos minutos)..."
docker compose build

echo -e "${GREEN}✓${NC} Imágenes construidas"

# Iniciar servicios
echo ""
echo "🚀 Iniciando servicios..."
docker compose up -d

# Esperar a que Airflow esté listo
echo ""
echo "⏳ Esperando a que Airflow esté listo..."
sleep 30

# Verificar servicios
echo ""
echo "📊 Estado de los servicios:"
docker compose ps

echo ""
echo "╔═══════════════════════════════════════════════════════════╗"
echo "║                    ¡INSTALACIÓN COMPLETA!                 ║"
echo "╠═══════════════════════════════════════════════════════════╣"
echo "║                                                           ║"
echo "║  🌐 Airflow:  http://localhost:8080                       ║"
echo "║     Usuario:  airflow                                     ║"
echo "║     Password: airflow                                     ║"
echo "║                                                           ║"
echo "║  🗄️  MinIO:    http://localhost:9001                       ║"
echo "║     Usuario:  minioadmin                                  ║"
echo "║     Password: minioadmin                                  ║"
echo "║                                                           ║"
echo "║  📝 Próximos pasos:                                       ║"
echo "║     1. Abre Airflow en tu navegador                       ║"
echo "║     2. Activa el DAG: 01_setup_initial_data               ║"
echo "║     3. Ejecuta el DAG y sigue las instrucciones           ║"
echo "║                                                           ║"
echo "╚═══════════════════════════════════════════════════════════╝"

#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"


# Create required directories
mkdir -p dags logs plugins

# Create .env if missing, generate secrets
if [ ! -f .env ]; then
  FERNET_KEY=$(python3 -c "import base64,os; print(base64.urlsafe_b64encode(os.urandom(32)).decode())")
  JWT_SECRET=$(python3 -c "import secrets; print(secrets.token_urlsafe(32))")
  cat > .env <<EOF
AIRFLOW_UID=$(id -u)
AIRFLOW_FERNET_KEY=${FERNET_KEY}
AIRFLOW_JWT_SECRET=${JWT_SECRET}
EOF
  echo "Created .env with generated secrets"
fi

# Detect compose command (docker compose vs podman compose)
if command -v docker &>/dev/null && docker compose version &>/dev/null; then
  COMPOSE="docker compose"
elif command -v podman &>/dev/null && podman compose version &>/dev/null 2>&1; then
  COMPOSE="podman compose"
else
  echo "Error: neither 'docker compose' nor 'podman compose' found."
  exit 1
fi

echo "Using: $COMPOSE"
echo "Building and starting Airflow ..."

$COMPOSE up --build -d

echo ""
echo "Waiting for API server to become healthy ..."
until curl -sf http://localhost:8080/api/v2/version >/dev/null 2>&1; do
  sleep 5
done

echo ""
echo "============================================"
echo "  Airflow is running!"
echo "  UI:       http://localhost:8080"
echo "  User:     airflow"
echo "  Password: airflow"
echo "============================================"

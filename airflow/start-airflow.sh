#!/bin/bash

set -e

echo "======================================"
echo "INITIALISATION AIRFLOW"
echo "======================================"

# Initialiser la base Airflow
airflow db migrate

# Créer saad uniquement s'il n'existe pas
if airflow users list --output json | python -c '
import json, sys
users = json.load(sys.stdin)
sys.exit(0 if any(u.get("username") == "saad" for u in users) else 1)
'; then
    echo "Utilisateur saad deja present."
else
    echo "Creation de l'utilisateur saad..."

    airflow users create \
        --username saad \
        --firstname Saad \
        --lastname Achahboun \
        --role Admin \
        --email saad@example.com \
        --password "$AIRFLOW_ADMIN_PASSWORD"

    echo "Utilisateur saad cree avec succes."
fi

echo "======================================"
echo "DEMARRAGE AIRFLOW"
echo "======================================"

airflow scheduler &
SCHEDULER_PID=$!

airflow webserver &
WEBSERVER_PID=$!

wait -n "$SCHEDULER_PID" "$WEBSERVER_PID"
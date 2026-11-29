
#!/bin/bash

set -e

echo "======================================"
echo "INITIALISATION AIRFLOW"
echo "======================================"

# Vérifier la présence du mot de passe
if [ -z "${AIRFLOW_ADMIN_PASSWORD:-}" ]; then
    echo "ERREUR: AIRFLOW_ADMIN_PASSWORD est absente ou vide."
    exit 1
fi

# Initialiser la base de données
airflow db migrate

# Vérifier si saad existe déjà
if airflow users list --output json | python -c '
import json, sys
users = json.load(sys.stdin)
sys.exit(0 if any(u.get("username") == "saad" for u in users) else 1)
'; then

    echo "L'utilisateur saad existe déjà."

else

    echo "Création de l'utilisateur saad..."

    airflow users create \
        --username saad \
        --firstname Saad \
        --lastname Achahboun \
        --role Admin \
        --email saad@example.com \
        --password "$AIRFLOW_ADMIN_PASSWORD"

    echo "Utilisateur saad créé avec succès."

fi

echo "======================================"
echo "DEMARRAGE AIRFLOW"
echo "======================================"

airflow scheduler &
SCHEDULER_PID=$!

airflow webserver &
WEBSERVER_PID=$!

wait -n "$SCHEDULER_PID" "$WEBSERVER_PID"

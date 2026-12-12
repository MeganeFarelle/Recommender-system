#!/bin/sh
# Crée les vues de données Kibana du prototype Vélia (idempotent).
set -e
KIBANA=http://kibana:5601

creer_vue() {
  ID=$1; NOM=$2; MOTIF=$3
  CODE=$(curl -s -o /dev/null -w "%{http_code}" "$KIBANA/api/data_views/data_view/$ID")
  if [ "$CODE" = "200" ]; then
    echo "Vue de données $NOM déjà présente"
  else
    curl -s -X POST "$KIBANA/api/data_views/data_view" \
      -H "kbn-xsrf: true" -H "Content-Type: application/json" \
      -d "{\"data_view\":{\"id\":\"$ID\",\"name\":\"$NOM\",\"title\":\"$MOTIF\",\"timeFieldName\":\"horodatage\"}}" >/dev/null
    echo "Vue de données $NOM créée"
  fi
}

creer_vue velia-telemetrie "Vélia · télémétrie" "velia-telemetrie"
creer_vue velia-agregats "Vélia · agrégats Spark (option)" "velia-agregats"
echo "Kibana prêt : http://localhost:5601"

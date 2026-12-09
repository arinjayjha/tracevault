#!/bin/sh
# Bootstraps Lakekeeper and creates the warehouse. Idempotent: safe to re-run on every `make up`.
set -eu

L="http://lakekeeper:8181"
PROJECT="00000000-0000-0000-0000-000000000000"

info=$(curl -sf "$L/management/v1/info")
echo "server info: $info"

if echo "$info" | grep -q '"bootstrapped":true'; then
  echo "already bootstrapped"
else
  curl -sf --fail-with-body -X POST "$L/management/v1/bootstrap" \
    -H "Content-Type: application/json" \
    -d '{"accept-terms-of-use": true}'
  echo "bootstrapped"
fi

existing=$(curl -sf "$L/management/v1/warehouse" -H "x-project-id: $PROJECT")
if echo "$existing" | grep -q "\"name\":\"${WAREHOUSE}\""; then
  echo "warehouse exists: ${WAREHOUSE}"
  exit 0
fi

# STS and remote signing are disabled: clients use their own static keys ("client-managed").
# The endpoint must be reachable from both containers and the host (see S3_ENDPOINT_SHARED).
cat > /tmp/warehouse.json <<EOF
{
  "warehouse-name": "${WAREHOUSE}",
  "project-id": "${PROJECT}",
  "storage-profile": {
    "type": "s3",
    "bucket": "lakehouse",
    "key-prefix": "warehouse",
    "endpoint": "${S3_ENDPOINT_SHARED}",
    "region": "${S3_REGION}",
    "path-style-access": true,
    "flavor": "s3-compat",
    "sts-enabled": false,
    "remote-signing-enabled": false
  },
  "storage-credential": {
    "type": "s3",
    "credential-type": "access-key",
    "aws-access-key-id": "${S3_ACCESS_KEY}",
    "aws-secret-access-key": "${S3_SECRET_KEY}"
  }
}
EOF

curl -sf --fail-with-body -X POST "$L/management/v1/warehouse" \
  -H "Content-Type: application/json" \
  --data @/tmp/warehouse.json
echo
echo "warehouse created: ${WAREHOUSE}"

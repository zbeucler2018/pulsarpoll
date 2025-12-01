#!/usr/bin/env bash
set -euo pipefail

PULSAR_CONTAINER=pulsar-test
PULSAR_IMAGE=apachepulsar/pulsar:3.1.1
ADMIN="docker exec -i $PULSAR_CONTAINER bin/pulsar-admin"

echo "[+] Starting Pulsar standalone in Docker…"

# Remove existing container if present
if docker ps -a --format '{{.Names}}' | grep -Eq "^${PULSAR_CONTAINER}\$"; then
    echo "[+] Removing old container…"
    docker rm -f "$PULSAR_CONTAINER" >/dev/null
fi

# Start Pulsar standalone
docker run -d \
    --name "$PULSAR_CONTAINER" \
    -p 6650:6650 \
    -p 8080:8080 \
    "$PULSAR_IMAGE" \
    bin/pulsar standalone >/dev/null

echo "[+] Pulsar container started. Waiting for admin API…"

# Wait for REST admin to be ready
until curl -sf http://localhost:8080/admin/v2/tenants >/dev/null; do
    printf "."
    sleep 1
done

echo ""
echo "[+] Pulsar admin API is up!"

echo "[+] Creating dummy tenants, namespaces, and topics…"

# Tenants
$ADMIN tenants create test-tenant >/dev/null || true
$ADMIN tenants create dev-tenant >/dev/null || true

# Namespaces
$ADMIN namespaces create test-tenant/test-ns >/dev/null || true
$ADMIN namespaces create test-tenant/metrics >/dev/null || true
$ADMIN namespaces create dev-tenant/dev-ns >/dev/null || true

# Topics
$ADMIN topics create persistent://test-tenant/test-ns/sensor-data >/dev/null || true
$ADMIN topics create persistent://test-tenant/metrics/cpu >/dev/null || true
$ADMIN topics create persistent://dev-tenant/dev-ns/logs >/dev/null || true

echo "[+] Dummy tenants, namespaces, and topics created."

echo ""
echo "=============================================================="
echo "PULSAR TEST ENVIRONMENT READY"
echo ""
echo "Broker URL:"
echo "    pulsar://localhost:6650"
echo ""
echo "Admin URL:"
echo "    http://localhost:8080"
echo ""
echo "Created tenants:"
echo "    test-tenant"
echo "    dev-tenant"
echo ""
echo "Created namespaces:"
echo "    test-tenant/test-ns"
echo "    test-tenant/metrics"
echo "    dev-tenant/dev-ns"
echo ""
echo "Created topics:"
echo "    persistent://test-tenant/test-ns/sensor-data"
echo "    persistent://test-tenant/metrics/cpu"
echo "    persistent://dev-tenant/dev-ns/logs"
echo ""
echo "Test pulsarpoll:"
echo "    pulsarpoll --host pulsar://localhost:6650 -tnt test-tenant -n test-ns -t sensor-data"
echo ""
echo "Write example:"
echo "    pulsarpoll --host pulsar://localhost:6650 -tnt test-tenant -n test-ns -t sensor-data -f temp 42"
echo ""
echo "Test pulsarls:"
echo "    pulsarls --host-admin http://localhost:8080 tenants"
echo "    pulsarls --host-admin http://localhost:8080 namespaces -tnt test-tenant"
echo "    pulsarls --host-admin http://localhost:8080 topics -tnt test-tenant -n test-ns"
echo ""
echo "Stop environment:"
echo "    docker rm -f pulsar-test"
echo "=============================================================="

#!/usr/bin/env bash
#
# Deploy cloud_function/main.py as a Cloud Function (2nd gen).
#
# Cloud Functions uploads exactly one directory (--source). Since pipeline/ and sql/
# live outside cloud_function/, this script temporarily copies them in before deploying
# and removes them afterwards via a trap.
#
# Usage:
#   source .env
#   ./scripts/deploy_cloud_function.sh

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CLOUD_FUNCTION_DIR="${REPO_ROOT}/cloud_function"

FUNCTION_NAME="capitaledge-daily-pipeline"
REGION="europe-west2"
RUNTIME="python313"
ENTRY_POINT="run_pipeline"
SERVICE_ACCOUNT="capitaledge-pipeline-sa@${GCP_PROJECT_ID}.iam.gserviceaccount.com"

if [[ -z "${GCP_PROJECT_ID:-}" ]]; then
  echo "ERROR: GCP_PROJECT_ID is not set. Did you 'source .env' first?" >&2
  exit 1
fi

echo "=================================================================="
echo "Deploying ${FUNCTION_NAME} to project ${GCP_PROJECT_ID} (${REGION})"
echo "=================================================================="

cleanup() {
  echo "Cleaning up temporary copies inside cloud_function/ ..."
  rm -rf "${CLOUD_FUNCTION_DIR}/pipeline" "${CLOUD_FUNCTION_DIR}/sql"
}
trap cleanup EXIT

echo "[1/3] Copying pipeline/ and sql/ into cloud_function/ ..."
rm -rf "${CLOUD_FUNCTION_DIR}/pipeline" "${CLOUD_FUNCTION_DIR}/sql"
cp -r "${REPO_ROOT}/pipeline" "${CLOUD_FUNCTION_DIR}/pipeline"
cp -r "${REPO_ROOT}/sql" "${CLOUD_FUNCTION_DIR}/sql"
find "${CLOUD_FUNCTION_DIR}/pipeline" -name "__pycache__" -type d -exec rm -rf {} + 2>/dev/null || true

echo "[2/3] Deploying via gcloud ..."
gcloud functions deploy "${FUNCTION_NAME}" \
  --gen2 \
  --project="${GCP_PROJECT_ID}" \
  --region="${REGION}" \
  --runtime="${RUNTIME}" \
  --source="${CLOUD_FUNCTION_DIR}" \
  --entry-point="${ENTRY_POINT}" \
  --trigger-http \
  --no-allow-unauthenticated \
  --service-account="${SERVICE_ACCOUNT}" \
  --memory=256MB \
  --timeout=120s \
  --set-env-vars="GCP_PROJECT_ID=${GCP_PROJECT_ID},BRONZE_BUCKET=${BRONZE_BUCKET},BQ_DATASET=${BQ_DATASET}"

echo "[3/3] Deploy complete. (Cleanup runs automatically via trap.)"
echo ""
echo "To get the function's URL:"
echo "  gcloud functions describe ${FUNCTION_NAME} --gen2 --region=${REGION} --format='value(serviceConfig.uri)'"

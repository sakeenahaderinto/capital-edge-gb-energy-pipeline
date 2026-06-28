#!/usr/bin/env bash
#
# Grant the pipeline service account permission to invoke the Cloud Function,
# then create the Cloud Scheduler job that calls it daily.
#
# Usage:
#   source .env
#   ./scripts/setup_scheduler.sh

set -euo pipefail

FUNCTION_NAME="capitaledge-daily-pipeline"
REGION="europe-west2"
SERVICE_ACCOUNT="capitaledge-pipeline-sa@${GCP_PROJECT_ID}.iam.gserviceaccount.com"
JOB_NAME="capitaledge-daily-pipeline-trigger"
SCHEDULE="0 6 * * *"
TIME_ZONE="Etc/UTC"

if [[ -z "${GCP_PROJECT_ID:-}" ]]; then
  echo "ERROR: GCP_PROJECT_ID is not set. Did you 'source .env' first?" >&2
  exit 1
fi

echo "=================================================================="
echo "Setting up Cloud Scheduler for ${FUNCTION_NAME}"
echo "=================================================================="

echo "[1/3] Fetching the function's URL ..."
FUNCTION_URL=$(gcloud functions describe "${FUNCTION_NAME}" \
  --gen2 \
  --region="${REGION}" \
  --project="${GCP_PROJECT_ID}" \
  --format='value(serviceConfig.uri)')

if [[ -z "${FUNCTION_URL}" ]]; then
  echo "ERROR: Could not retrieve the function's URL. Is ${FUNCTION_NAME} deployed?" >&2
  exit 1
fi
echo "      URL: ${FUNCTION_URL}"

echo "[2/3] Granting ${SERVICE_ACCOUNT} permission to invoke the function ..."
# roles/run.invoker, not roles/cloudfunctions.invoker — gen2 functions run on
# Cloud Run, so the binding must be on the underlying Cloud Run service.
gcloud functions add-iam-policy-binding "${FUNCTION_NAME}" \
  --gen2 \
  --region="${REGION}" \
  --project="${GCP_PROJECT_ID}" \
  --member="serviceAccount:${SERVICE_ACCOUNT}" \
  --role="roles/run.invoker"

echo "[3/3] Creating the Cloud Scheduler job ..."
gcloud scheduler jobs create http "${JOB_NAME}" \
  --location="${REGION}" \
  --schedule="${SCHEDULE}" \
  --time-zone="${TIME_ZONE}" \
  --uri="${FUNCTION_URL}" \
  --http-method=POST \
  --oidc-service-account-email="${SERVICE_ACCOUNT}" \
  --oidc-token-audience="${FUNCTION_URL}" \
  --project="${GCP_PROJECT_ID}"

echo ""
echo "Done. The function will run daily at ${SCHEDULE} (${TIME_ZONE})."
echo ""
echo "To trigger immediately:"
echo "  gcloud scheduler jobs run ${JOB_NAME} --location=${REGION} --project=${GCP_PROJECT_ID}"
echo ""
echo "To check run history:"
echo "  gcloud scheduler jobs describe ${JOB_NAME} --location=${REGION} --project=${GCP_PROJECT_ID}"

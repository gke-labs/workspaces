#!/usr/bin/env bash
# Copyright 2026 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# ==============================================================================
# End-to-End GKE Test:
#   1. Creates a fresh GKE cluster (Standard + gVisor pool, or Autopilot)
#   2. Follows examples/README.md (GCS data bucket, Workload Identity,
#      providers/gke/deploy_standalone.sh, WorkspaceKinds, ComputeClasses)
#   3. Registers jupyterlab-resumable and runs
#      examples/resumable-notebooks/cpu_checkpoint_restore_example.ipynb
#      end-to-end with GKE PodSnapshot (Pause -> Verify Snapshot -> Resume)
#   4. Tears down platform resources, buckets, edge resources, and deletes the
#      GKE cluster on exit.
# ==============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"

# ------------------------------------------------------------------------------
# Configuration (with safe defaults matching the user request)
# ------------------------------------------------------------------------------
export USER="${USER:-$(whoami)}"
export PROJECT_ID="${PROJECT_ID:-${USER}-gke-dev}"
export PILOT_USERS="${PILOT_USERS:-${USER}@google.com}"

# Cluster mode: "standard" (default, creates Standard cluster + gvisor-pool)
# or "autopilot" (creates Autopilot cluster in REGION).
export CLUSTER_MODE="${CLUSTER_MODE:-standard}"
export REGION="${REGION:-us-west1}"
if [[ "${CLUSTER_MODE}" == "autopilot" ]]; then
  export LOCATION="${LOCATION:-${REGION}}"
else
  export LOCATION="${LOCATION:-us-west1-a}"
fi

RUN_ID="${RUN_ID:-$(date -u +%m%d-%H%M%S)}"
export CLUSTER_NAME="${CLUSTER_NAME:-kf-e2e-${RUN_ID}}"
export TENANT_NAMESPACE="${TENANT_NAMESPACE:-kubeflow-user}"
export REPO_NAME="${REPO_NAME:-kubeflow-repo}"

# Per-run isolated GCP resources so this E2E test never collides with an
# existing dev deployment in PROJECT_ID. Bucket names are capped at 63 chars.
sanitize_bucket() {
  local raw="$1"
  echo "${raw}" | tr '[:upper:]_' '[:lower:]-' | cut -c1-63 | sed 's/-*$//'
}

export GCS_BUCKET="${GCS_BUCKET:-$(sanitize_bucket "${PROJECT_ID}-${CLUSTER_NAME}-data")}"
export SNAPSHOT_GCS_BUCKET="${SNAPSHOT_GCS_BUCKET:-$(sanitize_bucket "${PROJECT_ID}-${CLUSTER_NAME}-snaps")}"
export ADDRESS_NAME="${ADDRESS_NAME:-${CLUSTER_NAME}-ip}"
export CERTIFICATE_NAME="${CERTIFICATE_NAME:-${CLUSTER_NAME}-cert}"
export CERTIFICATE_MAP="${CERTIFICATE_MAP:-${CLUSTER_NAME}-map}"
export CONTEXT="${CONTEXT:-gke_${PROJECT_ID}_${LOCATION}_${CLUSTER_NAME}}"

# Workspace & notebook test settings
export WORKSPACE_NAME="${WORKSPACE_NAME:-e2e-cpu-resumable}"
export PVC_NAME="${PVC_NAME:-${WORKSPACE_NAME}-home}"
export PAUSE_HOLD_SECONDS="${PAUSE_HOLD_SECONDS:-10}"
export STEP_TIMEOUT_SECONDS="${STEP_TIMEOUT_SECONDS:-600}"
export VERIFY_POD_MIGRATION="${VERIFY_POD_MIGRATION:-true}"

# Lifecycle controls
export CLEANUP_ON_EXIT="${CLEANUP_ON_EXIT:-true}"
export KEEP_ON_FAILURE="${KEEP_ON_FAILURE:-false}"
export SKIP_CLUSTER_CREATE="${SKIP_CLUSTER_CREATE:-false}"
export SKIP_CLUSTER_DELETE="${SKIP_CLUSTER_DELETE:-false}"

NOTEBOOK_PATH="${REPO_ROOT}/examples/resumable-notebooks/cpu_checkpoint_restore_example.ipynb"
WORKSPACEKIND_RESUMABLE="${REPO_ROOT}/examples/resumable-notebooks/manifests/workspacekind-resumable.yaml"
VERIFIER_SCRIPT="${SCRIPT_DIR}/verify_cpu_checkpoint_restore.py"
MIGRATION_VERIFIER_SCRIPT="${SCRIPT_DIR}/verify_pod_migration.py"

# Runtime state tracked for cleanup
CLUSTER_CREATED=false
DATA_BUCKET_CREATED=false
PLATFORM_DEPLOYED=false
GCLB_FW_NAME=""
TEST_PASSED=false

log() {
  echo "[$(date -u '+%Y-%m-%dT%H:%M:%SZ')] [gke-e2e] $*"
}

die() {
  echo "[$(date -u '+%Y-%m-%dT%H:%M:%SZ')] [gke-e2e] ERROR: $*" >&2
  exit 1
}

# ------------------------------------------------------------------------------
# Cleanup trap: always deletes platform resources, buckets, firewall rule, and
# the GKE cluster unless explicitly disabled.
# ------------------------------------------------------------------------------
cleanup() {
  local exit_code=$?
  set +e

  if [[ "${CLEANUP_ON_EXIT}" != "true" ]]; then
    log "CLEANUP_ON_EXIT=${CLEANUP_ON_EXIT}; skipping teardown."
    exit "${exit_code}"
  fi

  if [[ "${TEST_PASSED}" != "true" && "${KEEP_ON_FAILURE}" == "true" ]]; then
    log "Test failed and KEEP_ON_FAILURE=true; leaving cluster '${CLUSTER_NAME}' intact for debugging."
    log "To inspect: kubectl --context=${CONTEXT} -n ${TENANT_NAMESPACE} get workspaces,pods,podsnapshots"
    exit "${exit_code}"
  fi

  log "=================================================================="
  log "Teardown: Cleaning up platform resources, buckets, and GKE cluster"
  log "=================================================================="

  if [[ "${PLATFORM_DEPLOYED}" == "true" ]]; then
    log "Running providers/gke/cleanup_standalone.sh (DELETE_EDGE_RESOURCES=true, DELETE_SNAPSHOT_BUCKET=true)..."
    DELETE_EDGE_RESOURCES=true \
    DELETE_SNAPSHOT_BUCKET=true \
      "${REPO_ROOT}/providers/gke/cleanup_standalone.sh" || \
      log "WARNING: cleanup_standalone.sh returned non-zero; continuing teardown."
  fi

  if [[ -n "${GCLB_FW_NAME}" ]]; then
    log "Deleting GCLB health-check firewall rule '${GCLB_FW_NAME}'..."
    gcloud compute firewall-rules delete "${GCLB_FW_NAME}" \
      --project="${PROJECT_ID}" --quiet >/dev/null 2>&1 || true
  fi

  if [[ "${DATA_BUCKET_CREATED}" == "true" ]]; then
    log "Deleting data GCS bucket gs://${GCS_BUCKET}..."
    gcloud storage rm --recursive "gs://${GCS_BUCKET}" \
      --project="${PROJECT_ID}" --quiet >/dev/null 2>&1 || true
  fi

  if [[ "${CLUSTER_CREATED}" == "true" && "${SKIP_CLUSTER_DELETE}" != "true" ]]; then
    log "Deleting GKE cluster '${CLUSTER_NAME}' in ${LOCATION} (project: ${PROJECT_ID})..."
    gcloud container clusters delete "${CLUSTER_NAME}" \
      --project="${PROJECT_ID}" \
      --location="${LOCATION}" \
      --quiet || log "WARNING: Failed to delete cluster '${CLUSTER_NAME}'."

    kubectl config delete-context "${CONTEXT}" >/dev/null 2>&1 || true
    kubectl config delete-cluster "${CONTEXT}" >/dev/null 2>&1 || true
  elif [[ "${SKIP_CLUSTER_DELETE}" == "true" ]]; then
    log "SKIP_CLUSTER_DELETE=true; leaving cluster '${CLUSTER_NAME}' running."
  fi

  log "Teardown complete."
  exit "${exit_code}"
}
trap cleanup EXIT

# ------------------------------------------------------------------------------
# Step 0: Preflight checks
# ------------------------------------------------------------------------------
log "=================================================================="
log "GKE End-to-End Test Configuration"
log "=================================================================="
log "  PROJECT_ID:          ${PROJECT_ID}"
log "  PILOT_USERS:         ${PILOT_USERS}"
log "  CLUSTER_MODE:        ${CLUSTER_MODE}"
log "  CLUSTER_NAME:        ${CLUSTER_NAME}"
log "  LOCATION:            ${LOCATION} (REGION: ${REGION})"
log "  TENANT_NAMESPACE:    ${TENANT_NAMESPACE}"
log "  GCS_BUCKET:          ${GCS_BUCKET}"
log "  SNAPSHOT_GCS_BUCKET: ${SNAPSHOT_GCS_BUCKET}"
log "  ADDRESS_NAME:        ${ADDRESS_NAME}"
log "  CERTIFICATE_MAP:     ${CERTIFICATE_MAP}"
log "  WORKSPACE_NAME:      ${WORKSPACE_NAME}"
log "  VERIFY_POD_MIGRATION:${VERIFY_POD_MIGRATION}"
log "=================================================================="

for bin in gcloud kubectl jq python3 envsubst git curl; do
  command -v "${bin}" >/dev/null 2>&1 || die "Required command '${bin}' not found in PATH."
done

[[ -f "${NOTEBOOK_PATH}" ]] || die "Notebook not found: ${NOTEBOOK_PATH}"
[[ -f "${WORKSPACEKIND_RESUMABLE}" ]] || die "WorkspaceKind manifest not found: ${WORKSPACEKIND_RESUMABLE}"
[[ -f "${VERIFIER_SCRIPT}" ]] || die "Verifier script not found: ${VERIFIER_SCRIPT}"
[[ -f "${MIGRATION_VERIFIER_SCRIPT}" ]] || die "Pod migration verifier script not found: ${MIGRATION_VERIFIER_SCRIPT}"

ACTIVE_ACCOUNT="$(gcloud auth list --filter='status:ACTIVE' --format='value(account)' 2>/dev/null | head -n1 || true)"
[[ -n "${ACTIVE_ACCOUNT}" ]] || die "No active gcloud account. Run 'gcloud auth login' first."
log "Active gcloud account: ${ACTIVE_ACCOUNT}"

PROJECT_NUMBER="$(gcloud projects describe "${PROJECT_ID}" --format='value(projectNumber)' 2>/dev/null || true)"
[[ -n "${PROJECT_NUMBER}" ]] || die "Cannot describe GCP project '${PROJECT_ID}'. Check PROJECT_ID and permissions."
log "Verified GCP project '${PROJECT_ID}' (projectNumber=${PROJECT_NUMBER})."

# ------------------------------------------------------------------------------
# Step 1: Create GKE Cluster (examples/README.md Step 1)
# ------------------------------------------------------------------------------
if [[ "${SKIP_CLUSTER_CREATE}" != "true" ]]; then
  log "=================================================================="
  log "Step 1: Creating GKE cluster '${CLUSTER_NAME}' (mode=${CLUSTER_MODE})..."
  log "=================================================================="
  gcloud services enable container.googleapis.com compute.googleapis.com storage.googleapis.com \
    --project="${PROJECT_ID}" --quiet

  if [[ "${CLUSTER_MODE}" == "autopilot" ]]; then
    gcloud container clusters create-auto "${CLUSTER_NAME}" \
      --project="${PROJECT_ID}" \
      --region="${REGION}" \
      --enable-pod-snapshots \
      --quiet
    CLUSTER_CREATED=true
  elif [[ "${CLUSTER_MODE}" == "standard" ]]; then
    gcloud container clusters create "${CLUSTER_NAME}" \
      --project="${PROJECT_ID}" \
      --location="${LOCATION}" \
      --enable-pod-snapshots \
      --enable-dataplane-v2 \
      --gateway-api=standard \
      --workload-pool="${PROJECT_ID}.svc.id.goog" \
      --workload-metadata=GKE_METADATA \
      --num-nodes=1 \
      --machine-type=e2-standard-4 \
      --addons=HttpLoadBalancing,RayOperator \
      --enable-image-streaming \
      --quiet
    CLUSTER_CREATED=true

    log "Step 1b: Creating gVisor node pool 'gvisor-pool' for GKE Pod Snapshots..."
    GVISOR_MIN_NODES=0
    GVISOR_NUM_NODES=1
    if [[ "${VERIFY_POD_MIGRATION}" == "true" ]]; then
      # Two identical gVisor nodes allow verifying cross-node live Pod Migration immediately.
      GVISOR_MIN_NODES=2
      GVISOR_NUM_NODES=2
    fi
    gcloud container node-pools create gvisor-pool \
      --cluster="${CLUSTER_NAME}" \
      --project="${PROJECT_ID}" \
      --location="${LOCATION}" \
      --image-type=cos_containerd \
      --sandbox type=gvisor \
      --machine-type=e2-standard-4 \
      --workload-metadata=GKE_METADATA \
      --num-nodes="${GVISOR_NUM_NODES}" \
      --enable-autoscaling --min-nodes="${GVISOR_MIN_NODES}" --max-nodes=3 \
      --quiet
  else
    die "Unsupported CLUSTER_MODE='${CLUSTER_MODE}'. Use 'standard' or 'autopilot'."
  fi
else
  log "SKIP_CLUSTER_CREATE=true; using existing cluster '${CLUSTER_NAME}'."
fi

gcloud container clusters get-credentials "${CLUSTER_NAME}" \
  --location="${LOCATION}" \
  --project="${PROJECT_ID}" \
  --quiet

log "Verifying GKE Pod Snapshot CRDs are installed on the cluster..."
for crd in \
  podsnapshotpolicies.podsnapshot.gke.io \
  podsnapshots.podsnapshot.gke.io \
  podsnapshotstorageconfigs.podsnapshot.gke.io; do
  kubectl --context="${CONTEXT}" get crd "${crd}" >/dev/null || \
    die "Expected CRD '${crd}' not found on cluster '${CLUSTER_NAME}'."
done
log "GKE Pod Snapshot CRDs verified."

# ------------------------------------------------------------------------------
# Step 2: Create Cloud Storage (GCS) Data Bucket (examples/README.md Step 2)
# ------------------------------------------------------------------------------
log "=================================================================="
log "Step 2: Creating GCS data bucket gs://${GCS_BUCKET} and Workload Identity binding..."
log "=================================================================="
if ! gcloud storage buckets describe "gs://${GCS_BUCKET}" --project="${PROJECT_ID}" >/dev/null 2>&1; then
  gcloud storage buckets create "gs://${GCS_BUCKET}" \
    --location="${REGION}" \
    --project="${PROJECT_ID}" \
    --uniform-bucket-level-access \
    --quiet
  DATA_BUCKET_CREATED=true
else
  log "Data bucket gs://${GCS_BUCKET} already exists."
fi

gcloud storage buckets add-iam-policy-binding "gs://${GCS_BUCKET}" \
  --member="principalSet://iam.googleapis.com/projects/${PROJECT_NUMBER}/locations/global/workloadIdentityPools/${PROJECT_ID}.svc.id.goog/namespace/${TENANT_NAMESPACE}" \
  --role="roles/storage.objectUser" \
  --quiet >/dev/null
log "Granted roles/storage.objectUser on gs://${GCS_BUCKET} to namespace '${TENANT_NAMESPACE}'."

# ------------------------------------------------------------------------------
# Step 3: Deploy Standalone Platform (examples/README.md Step 3 & Step 6)
# ------------------------------------------------------------------------------
log "=================================================================="
log "Step 3: Deploying standalone platform via providers/gke/deploy_standalone.sh..."
log "=================================================================="
PLATFORM_DEPLOYED=true
(cd "${REPO_ROOT}" && ./providers/gke/deploy_standalone.sh)

# Record GCLB health-check firewall rule created by deploy_standalone.sh so we clean it up.
FIRST_NODE="$(kubectl --context="${CONTEXT}" get nodes -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || true)"
if [[ -n "${FIRST_NODE}" ]]; then
  FIRST_NODE_ZONE="$(kubectl --context="${CONTEXT}" get node "${FIRST_NODE}" \
    -o jsonpath='{.metadata.labels.topology\.kubernetes\.io/zone}' 2>/dev/null || true)"
  GKE_NODE_TAG="$(gcloud compute instances describe "${FIRST_NODE}" \
    --zone="${FIRST_NODE_ZONE}" --project="${PROJECT_ID}" \
    --format='value(tags.items)' 2>/dev/null | tr ';' '\n' | grep -E '^gke-.*-node$' | head -n1 || true)"
  if [[ -n "${GKE_NODE_TAG}" ]]; then
    GCLB_FW_NAME="${GKE_NODE_TAG%-node}-gclb-hc"
  fi
fi

log "Verifying platform components, WorkspaceKinds, ComputeClasses, and PodSnapshotStorageConfig..."
for deploy in workspaces-controller workspaces-backend workspaces-frontend gke-access-proxy gke-workspace-snapshot-addon; do
  kubectl --context="${CONTEXT}" -n kubeflow-workspaces rollout status "deployment/${deploy}" --timeout=5m
done

for wk in jupyterlab codeserver jupyterlab-resumable; do
  kubectl --context="${CONTEXT}" get workspacekind "${wk}" >/dev/null || \
    die "Expected WorkspaceKind '${wk}' not found after deploy_standalone.sh."
done

if [[ "${VERIFY_POD_MIGRATION}" == "true" ]]; then
  log "Verifying pod-migration-controller deployment and managed namespace label..."
  kubectl --context="${CONTEXT}" -n pod-migration-system rollout status \
    deployment/pod-migration-controller --timeout=5m
  MANAGED_LABEL="$(kubectl --context="${CONTEXT}" get namespace "${TENANT_NAMESPACE}" \
    -o jsonpath='{.metadata.labels.pod-migration\.gke\.io/managed}' 2>/dev/null || true)"
  [[ "${MANAGED_LABEL}" == "true" ]] || \
    die "Expected namespace '${TENANT_NAMESPACE}' to have label pod-migration.gke.io/managed=true, got '${MANAGED_LABEL}'."
fi

kubectl --context="${CONTEXT}" get computeclass gpu-t4-spot >/dev/null || \
  die "Expected ComputeClass 'gpu-t4-spot' not found (examples/README.md Step 6)."

# ------------------------------------------------------------------------------
# Step 4: Register jupyterlab-resumable WorkspaceKind (resumable-notebooks)
# ------------------------------------------------------------------------------
log "=================================================================="
log "Step 4: Registering jupyterlab-resumable WorkspaceKind..."
log "=================================================================="
envsubst '${GCS_BUCKET}' < "${WORKSPACEKIND_RESUMABLE}" | \
  kubectl --context="${CONTEXT}" apply -f -

kubectl --context="${CONTEXT}" get workspacekind jupyterlab-resumable >/dev/null || \
  die "Failed to register WorkspaceKind 'jupyterlab-resumable'."

# Verify image resolution matches prebuilt GHCR images
IMAGES_OUT="$(kubectl --context="${CONTEXT}" get workspacekind jupyterlab-resumable \
  -o jsonpath='{.spec.podTemplate.options.imageConfig.values[*].spec.image}')"
log "jupyterlab-resumable images: ${IMAGES_OUT}"
[[ "${IMAGES_OUT}" == *"ghcr.io/gke-labs/workspaces/jupyterlab:latest-cpu"* ]] || \
  die "Expected prebuilt CPU image in jupyterlab-resumable WorkspaceKind."

# ------------------------------------------------------------------------------
# Step 5: Create PVC and CPU Resumable Workspace (examples/README.md Step 7)
# ------------------------------------------------------------------------------
log "=================================================================="
log "Step 5: Creating home PVC '${PVC_NAME}' and Workspace '${WORKSPACE_NAME}'..."
log "=================================================================="
kubectl --context="${CONTEXT}" -n "${TENANT_NAMESPACE}" apply -f - <<EOF
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: ${PVC_NAME}
  labels:
    workspaces.kubeflow.org/can-mount: "true"
    workspaces.kubeflow.org/can-update: "true"
spec:
  accessModes:
    - ReadWriteOnce
  storageClassName: notebooks-gke-rwo
  resources:
    requests:
      storage: 10Gi
EOF

kubectl --context="${CONTEXT}" -n "${TENANT_NAMESPACE}" apply -f - <<EOF
apiVersion: kubeflow.org/v1beta1
kind: Workspace
metadata:
  name: ${WORKSPACE_NAME}
spec:
  paused: false
  displayName: "E2E CPU Resumable Workspace"
  kind: "jupyterlab-resumable"
  podTemplate:
    volumes:
      home: "${PVC_NAME}"
    options:
      imageConfig: "jupyterlab-cpu"
      podConfig: "small_cpu"
EOF

if [[ "${VERIFY_POD_MIGRATION}" == "true" ]]; then
  log "Waiting for PodMigration 'kubeflow-pod-migration' in '${TENANT_NAMESPACE}' to become Ready..."
  for i in $(seq 1 60); do
    pm_ready="$(kubectl --context="${CONTEXT}" -n "${TENANT_NAMESPACE}" get podmigration.podmigration.gke.io kubeflow-pod-migration \
      -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}' 2>/dev/null || true)"
    if [[ "${pm_ready}" == "True" ]]; then
      log "PodMigration 'kubeflow-pod-migration' is Ready."
      break
    fi
    if [[ "${i}" -eq 60 ]]; then
      kubectl --context="${CONTEXT}" -n "${TENANT_NAMESPACE}" describe podmigration.podmigration.gke.io kubeflow-pod-migration || true
      die "PodMigration 'kubeflow-pod-migration' did not become Ready."
    fi
    sleep 5
  done
else
  log "Waiting for PodSnapshotStorageConfig 'kubeflow-pod-snapshot-storage-config' to become Ready..."
  for i in $(seq 1 60); do
    pssc_ready="$(kubectl --context="${CONTEXT}" get podsnapshotstorageconfig kubeflow-pod-snapshot-storage-config \
      -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}' 2>/dev/null || true)"
    if [[ "${pssc_ready}" == "True" ]]; then
      log "PodSnapshotStorageConfig 'kubeflow-pod-snapshot-storage-config' is Ready."
      break
    fi
    if [[ "${i}" -eq 60 ]]; then
      kubectl --context="${CONTEXT}" describe podsnapshotstorageconfig kubeflow-pod-snapshot-storage-config || true
      die "PodSnapshotStorageConfig 'kubeflow-pod-snapshot-storage-config' did not become Ready."
    fi
    sleep 5
  done
fi

# ------------------------------------------------------------------------------
# Step 6: Run cpu_checkpoint_restore_example.ipynb with PodSnapshot
#         (examples/README.md Step 8 & resumable-notebooks)
# ------------------------------------------------------------------------------
log "=================================================================="
log "Step 6: Verifying cpu_checkpoint_restore_example.ipynb with GKE PodSnapshot..."
log "=================================================================="
python3 "${VERIFIER_SCRIPT}" \
  --context "${CONTEXT}" \
  --namespace "${TENANT_NAMESPACE}" \
  --workspace "${WORKSPACE_NAME}" \
  --notebook "${NOTEBOOK_PATH}" \
  --gcs-bucket "${GCS_BUCKET}" \
  --pause-hold-seconds "${PAUSE_HOLD_SECONDS}" \
  --timeout-seconds "${STEP_TIMEOUT_SECONDS}"

if [[ "${VERIFY_POD_MIGRATION}" == "true" ]]; then
  # ------------------------------------------------------------------------------
  # Step 7: Verify eviction-triggered cross-node live Pod Migration
  # ------------------------------------------------------------------------------
  log "=================================================================="
  log "Step 7: Verifying eviction-triggered cross-node Pod Migration..."
  log "=================================================================="
  python3 "${MIGRATION_VERIFIER_SCRIPT}" \
    --context "${CONTEXT}" \
    --namespace "${TENANT_NAMESPACE}" \
    --workspace "${WORKSPACE_NAME}" \
    --snapshot-bucket "${SNAPSHOT_GCS_BUCKET}" \
    --cluster-mode "${CLUSTER_MODE}" \
    --timeout-seconds "${STEP_TIMEOUT_SECONDS}"
fi

TEST_PASSED=true
log "=================================================================="
log "PASS: GKE E2E test succeeded! Proceeding to cluster teardown..."
log "=================================================================="

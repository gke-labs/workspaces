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
# Deploy Standalone Kubeflow Workspaces (Notebooks v2), Kubeflow Trainer (v2),
# and Kubeflow Spark Operator on GKE WITHOUT Istio
# ==============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
DIST_DIR="${DIST_DIR:-/tmp/kubeflow-community-distribution}"

# ==============================================================================
# 1. Configuration & Environment Variables
# ==============================================================================
export PROJECT_ID="${PROJECT_ID:-${PROJECT:-$(gcloud config get-value project 2>/dev/null || true)}}"
export CLUSTER_NAME="${CLUSTER_NAME:-${CLUSTER:-kubeflow-notebooks}}"
export LOCATION="${LOCATION:-us-central1-c}"
export REGION="${REGION:-us-central1}"
# Comma- or space-separated list of Google account emails to grant IAP & RBAC access
export PILOT_USERS="${PILOT_USERS:-${PILOT_USER:-}}"
export TENANT_NAMESPACE="${TENANT_NAMESPACE:-kubeflow-user}"
export REPO_NAME="${REPO_NAME:-${REPOSITORY:-kubeflow-repo}}"
export ADDRESS_NAME="${ADDRESS_NAME:-notebooks-gke-global}"
export CERTIFICATE_NAME="${CERTIFICATE_NAME:-notebooks-gke}"
export CERTIFICATE_MAP="${CERTIFICATE_MAP:-notebooks-gke}"
export CONTEXT="${CONTEXT:-gke_${PROJECT_ID}_${LOCATION}_${CLUSTER_NAME}}"
export REGISTRY="${REGISTRY:-ghcr.io/gke-labs/workspaces}"
export TAG="${TAG:-latest}"
export UPSTREAM_REGISTRY="${UPSTREAM_REGISTRY:-ghcr.io/kubeflow/notebooks}"
export UPSTREAM_TAG="${UPSTREAM_TAG:-sha-2215b2f}"

# Optional: Custom domain (e.g., "notebooks.example.com" or "workspaces.example.com").
# If unset or empty, defaults automatically to "notebooks.<GLOBAL_EXTERNAL_IP>.sslip.io" (zero DNS setup required).
export WORKSPACES_HOST="${WORKSPACES_HOST:-${NOTEBOOK_HOST:-}}"
export DESKTOP_HOST="${DESKTOP_HOST:-}"

# Optional: OAuth configuration
# Leave IAP_CLIENT_ID and IAP_SECRET_NAME empty for Google-managed OAuth (internal organization users).
# For custom OAuth (external users), set OAUTH_FILE=/path/to/oauth-client.json or set IAP_CLIENT_ID and IAP_SECRET_NAME.
export OAUTH_FILE="${OAUTH_FILE:-}"
export IAP_CLIENT_ID="${IAP_CLIENT_ID:-}"
export IAP_SECRET_NAME="${IAP_SECRET_NAME:-}"

# Optional: Deploy Kubeflow Trainer (v2) and Kubeflow Spark Operator
export INSTALL_TRAINER="${INSTALL_TRAINER:-true}"
export INSTALL_SPARK_OPERATOR="${INSTALL_SPARK_OPERATOR:-true}"
# Optional: Deploy GKE Pod Migration Controller (gke-labs/pod-migration).
# Defaults to true using the published signed release manifest and GHCR image.
# Set INSTALL_POD_MIGRATION=false to opt out.
export INSTALL_POD_MIGRATION="${INSTALL_POD_MIGRATION:-true}"
export POD_MIGRATION_VERSION="${POD_MIGRATION_VERSION:-v0.1.0-alpha}"
export POD_MIGRATION_MANIFEST_URL="${POD_MIGRATION_MANIFEST_URL:-https://github.com/gke-labs/pod-migration/releases/download/${POD_MIGRATION_VERSION}/controller-install.yaml}"
# Optional override: set POD_MIGRATION_IMAGE to use a custom controller image, or set
# BUILD_POD_MIGRATION_IMAGE=true to build from POD_MIGRATION_DIR and push to Artifact Registry.
export POD_MIGRATION_IMAGE="${POD_MIGRATION_IMAGE:-}"
export BUILD_POD_MIGRATION_IMAGE="${BUILD_POD_MIGRATION_IMAGE:-false}"
export POD_MIGRATION_DIR="${POD_MIGRATION_DIR:-/tmp/gke-pod-migration}"

# Optional: Register the example WorkspaceKinds (jupyterlab, codeserver, and
# jupyterlab-resumable) using prebuilt workspace images so users have something to launch
# immediately after the deployment finishes. Their GPU/TPU options use the ComputeClasses in
# ../../examples/compute-classes/, applied when APPLY_COMPUTE_CLASSES=true.
export APPLY_SAMPLE_WORKSPACEKIND="${APPLY_SAMPLE_WORKSPACEKIND:-true}"
export SAMPLE_WORKSPACEKINDS="${SAMPLE_WORKSPACEKINDS:-${REPO_ROOT}/images/workspacekinds/jupyterlab.yaml ${REPO_ROOT}/images/workspacekinds/codeserver-python.yaml ${REPO_ROOT}/examples/resumable-notebooks/manifests/workspacekind-resumable.yaml}"
export APPLY_COMPUTE_CLASSES="${APPLY_COMPUTE_CLASSES:-true}"
export COMPUTE_CLASSES_DIR="${COMPUTE_CLASSES_DIR:-${REPO_ROOT}/examples/compute-classes}"
# Bucket name injected into every Workspace Pod as $GCS_BUCKET (not created here; see
# ../../examples/README.md). Kept separate from SNAPSHOT_GCS_BUCKET, whose lifecycle
# rule deletes objects after SNAPSHOT_RETENTION_DAYS.
export GCS_BUCKET="${GCS_BUCKET:-${PROJECT_ID}-${TENANT_NAMESPACE}-bucket}"

# Optional: Kubernetes client QPS & Burst for gke-access-proxy
export KUBE_CLIENT_QPS="${KUBE_CLIENT_QPS:-100}"
export KUBE_CLIENT_BURST="${KUBE_CLIENT_BURST:-200}"

# Dedicated GCS Bucket for GKE Pod Snapshots (stateful Workspace Pause & Resume)
export SNAPSHOT_GCS_BUCKET="${SNAPSHOT_GCS_BUCKET:-${PROJECT_ID}-${TENANT_NAMESPACE}-snapshots-bucket}"

# Optional: Skip organization policy check for external load balancer types
export SKIP_ORG_POLICY_CHECK="${SKIP_ORG_POLICY_CHECK:-false}"

if [[ -z "${PROJECT_ID}" ]]; then
  echo "ERROR: PROJECT_ID is not set. Please run: export PROJECT_ID=your-gcp-project-id" >&2
  exit 1
fi

if [[ -z "${PILOT_USERS}" ]]; then
  echo "ERROR: PILOT_USERS is not set. Please run: export PILOT_USERS=\"user1@example.com,user2@example.com\"" >&2
  exit 1
fi

if [[ "${INSTALL_POD_MIGRATION}" == "true" && "${BUILD_POD_MIGRATION_IMAGE}" == "true" ]]; then
  if ! command -v docker >/dev/null 2>&1; then
    echo "ERROR: BUILD_POD_MIGRATION_IMAGE=true requires docker on PATH." >&2
    exit 1
  fi
  if [[ -d "${POD_MIGRATION_DIR}" ]] && \
     [[ ! -f "${POD_MIGRATION_DIR}/controller/deploy.yaml" || ! -d "${POD_MIGRATION_DIR}/controller/config/crd/bases" ]]; then
    echo "ERROR: ${POD_MIGRATION_DIR} exists but is not a gke-labs/pod-migration checkout (missing controller/deploy.yaml or controller/config/crd/bases)." >&2
    echo "Remove it or point POD_MIGRATION_DIR at a valid clone." >&2
    exit 1
  fi
fi

# Pre-flight check: verify that project allows external HTTP/HTTPS load balancers
if [[ "${SKIP_ORG_POLICY_CHECK}" != "true" ]]; then
  echo "Checking organization policy constraints on project '${PROJECT_ID}'..."
  EFFECTIVE_LB_POLICY=$(gcloud resource-manager org-policies describe compute.restrictLoadBalancerCreationForTypes \
    --project="${PROJECT_ID}" --effective --format=json 2>/dev/null || true)
  if [[ -n "${EFFECTIVE_LB_POLICY}" ]]; then
    ALL_VALUES=$(jq -r '.listPolicy.allValues // empty' <<< "${EFFECTIVE_LB_POLICY}")
    LB_ALLOWED=true
    if [[ "${ALL_VALUES}" == "DENY" ]]; then
      LB_ALLOWED=false
    elif [[ "${ALL_VALUES}" != "ALLOW" ]]; then
      if jq -e '.listPolicy.allowedValues' <<< "${EFFECTIVE_LB_POLICY}" >/dev/null 2>&1; then
        if ! jq -e '.listPolicy.allowedValues | index("GLOBAL_EXTERNAL_MANAGED_HTTP_HTTPS")' <<< "${EFFECTIVE_LB_POLICY}" >/dev/null 2>&1; then
          LB_ALLOWED=false
        fi
      fi
      if jq -e '.listPolicy.deniedValues' <<< "${EFFECTIVE_LB_POLICY}" >/dev/null 2>&1; then
        if jq -e '.listPolicy.deniedValues | index("GLOBAL_EXTERNAL_MANAGED_HTTP_HTTPS")' <<< "${EFFECTIVE_LB_POLICY}" >/dev/null 2>&1; then
          LB_ALLOWED=false
        fi
      fi
    fi

    if [[ "${LB_ALLOWED}" == "false" ]]; then
      echo "ERROR: Organization policy constraint 'constraints/compute.restrictLoadBalancerCreationForTypes' on project '${PROJECT_ID}' does not allow GLOBAL_EXTERNAL_MANAGED_HTTP_HTTPS." >&2
      echo "The GKE Gateway controller requires this load balancer type for the 'gke-l7-global-external-managed' GatewayClass." >&2
      echo "To fix this:" >&2
      echo "  1. Request an org policy exemption for project '${PROJECT_ID}' allowing GLOBAL_EXTERNAL_MANAGED_HTTP_HTTPS (e.g. via go/gcp-control-gclb or go/overground-quickstart#project-level)." >&2
      echo "  2. Or deploy into an already-exempted project/folder (e.g. projects under teams/gke/dev/dev_projects)." >&2
      echo "  (To bypass this check, re-run with: export SKIP_ORG_POLICY_CHECK=true)" >&2
      exit 1
    fi
  fi
fi

echo "=================================================================="
echo "Standalone Kubeflow Workspaces on GKE (No Istio) Deployment"
echo "=================================================================="
echo "  PROJECT_ID:          ${PROJECT_ID}"
echo "  CLUSTER_NAME:        ${CLUSTER_NAME} (${LOCATION})"
echo "  REGION:              ${REGION}"
echo "  PILOT_USERS:         ${PILOT_USERS}"
echo "  TENANT_NAMESPACE:    ${TENANT_NAMESPACE}"
echo "  REPO_NAME:           ${REPO_NAME}"
echo "  REGISTRY:            ${REGISTRY}"
echo "  TAG:                 ${TAG}"
echo "  UPSTREAM_REGISTRY:   ${UPSTREAM_REGISTRY}"
echo "  UPSTREAM_TAG:        ${UPSTREAM_TAG}"
echo "  SNAPSHOT_GCS_BUCKET: ${SNAPSHOT_GCS_BUCKET}"
echo "  INSTALL_TRAINER:     ${INSTALL_TRAINER}"
echo "  INSTALL_SPARK:       ${INSTALL_SPARK_OPERATOR}"
echo "  INSTALL_MIGRATION:   ${INSTALL_POD_MIGRATION}"
echo "  SAMPLE_WORKSPACEKIND:${APPLY_SAMPLE_WORKSPACEKIND}"
echo "=================================================================="

# ==============================================================================
# Step 1: Enable GCP Platform APIs & GKE Gateway Controller
# ==============================================================================
echo "=================================================================="
echo "Step 1: Enabling GCP APIs & GKE Gateway API Controller..."
echo "=================================================================="
gcloud services enable \
  container.googleapis.com \
  compute.googleapis.com \
  artifactregistry.googleapis.com \
  certificatemanager.googleapis.com \
  iap.googleapis.com \
  --project="${PROJECT_ID}"

gcloud container clusters get-credentials "${CLUSTER_NAME}" \
  --location="${LOCATION}" \
  --project="${PROJECT_ID}"

# GKE Autopilot needs a few manifest adaptations (see steps 2 and 7); Standard clusters
# apply the upstream manifests unmodified.
IS_AUTOPILOT=false
if [[ "$(gcloud container clusters describe "${CLUSTER_NAME}" \
    --location="${LOCATION}" --project="${PROJECT_ID}" \
    --format='value(autopilot.enabled)')" == "True" ]]; then
  IS_AUTOPILOT=true
fi
echo "Cluster '${CLUSTER_NAME}' is Autopilot: ${IS_AUTOPILOT}"

if kubectl --context="${CONTEXT}" get gatewayclass/gke-l7-global-external-managed -o jsonpath='{.status.conditions[?(@.type=="Accepted")].status}' 2>/dev/null | grep -q "True"; then
  echo "GatewayClass 'gke-l7-global-external-managed' is already Accepted on cluster '${CLUSTER_NAME}'; skipping cluster update."
else
  echo "Enabling standard Gateway API on GKE cluster '${CLUSTER_NAME}'..."
  gcloud container clusters update "${CLUSTER_NAME}" \
    --location="${LOCATION}" \
    --project="${PROJECT_ID}" \
    --gateway-api=standard \
    --quiet

  echo "Waiting for GatewayClass 'gke-l7-global-external-managed' to become Accepted..."
  for i in {1..60}; do
    if kubectl --context="${CONTEXT}" get gatewayclass/gke-l7-global-external-managed >/dev/null 2>&1; then
      break
    fi
    if [[ "${i}" -eq 60 ]]; then
      echo "ERROR: GatewayClass 'gke-l7-global-external-managed' was not created after 5m." >&2
      exit 1
    fi
    sleep 5
  done
  kubectl --context="${CONTEXT}" wait gatewayclass/gke-l7-global-external-managed \
    --for=condition=Accepted --timeout=10m
fi

kubectl --context="${CONTEXT}" get crd \
  gateways.gateway.networking.k8s.io \
  httproutes.gateway.networking.k8s.io \
  gcpbackendpolicies.networking.gke.io \
  healthcheckpolicies.networking.gke.io

# If using Google Artifact Registry, ensure GKE nodes can pull images
if [[ "${REGISTRY}" =~ (pkg\.dev|gcr\.io) ]]; then
  GKE_SA="$(gcloud iam service-accounts list --project="${PROJECT_ID}" --filter="displayName:Compute Engine default service account" --format='value(email)' 2>/dev/null | head -n1 || true)"
  if [[ -n "${GKE_SA}" ]] && gcloud artifacts repositories describe "${REPO_NAME}" --location="${REGION}" --project="${PROJECT_ID}" >/dev/null 2>&1; then
    gcloud artifacts repositories add-iam-policy-binding "${REPO_NAME}" \
      --location="${REGION}" \
      --project="${PROJECT_ID}" \
      --member="serviceAccount:${GKE_SA}" \
      --role="roles/artifactregistry.reader" >/dev/null 2>&1 || true
  fi
fi

# ==============================================================================
# Step 2: Install Cert-Manager (v1.21.2) for Internal Webhook TLS
# ==============================================================================
echo "=================================================================="
echo "Step 2: Installing Cert-Manager (v1.21.2)..."
echo "=================================================================="
CERT_MANAGER_MANIFEST="${SCRIPT_DIR}/bin/cert-manager-v1.21.2.yaml"
download_cert_manager() {
  mkdir -p "${SCRIPT_DIR}/bin"
  curl -fsSL https://github.com/cert-manager/cert-manager/releases/download/v1.21.2/cert-manager.yaml \
    -o "${CERT_MANAGER_MANIFEST}"
  printf '%s  %s\n' e03b668ec8675214af6b0a671699d088f2601fa3878e0dbe1b41d3feafd1879f \
    "${CERT_MANAGER_MANIFEST}" | sha256sum --check
}

if [[ "${IS_AUTOPILOT}" == "true" ]]; then
  # Autopilot forbids writes to kube-system, where cert-manager does leader election by
  # default; cainjector then never injects the webhook caBundle ("x509: certificate
  # signed by unknown authority"). Move leader election to the cert-manager namespace
  # (the manifest's only kube-system references) and always apply, to repair old installs.
  download_cert_manager
  sed 's/kube-system/cert-manager/g' "${CERT_MANAGER_MANIFEST}" | \
    kubectl --context="${CONTEXT}" apply --server-side --force-conflicts \
      --field-manager=notebooks-gke-platform -f -
elif ! kubectl --context="${CONTEXT}" get namespace cert-manager >/dev/null 2>&1; then
  download_cert_manager
  kubectl --context="${CONTEXT}" apply --server-side \
    --field-manager=notebooks-gke-platform -f "${CERT_MANAGER_MANIFEST}"
else
  echo "cert-manager namespace already exists; skipping install."
fi

for component in cert-manager cert-manager-webhook cert-manager-cainjector; do
  kubectl --context="${CONTEXT}" -n cert-manager rollout status \
    deployment/"${component}" --timeout=5m
done

# Deployments being Ready does not guarantee the webhook CA has been injected yet.
echo "Waiting for cert-manager-cainjector to inject the webhook caBundle..."
for i in {1..60}; do
  CA_BUNDLE=$(kubectl --context="${CONTEXT}" get validatingwebhookconfiguration cert-manager-webhook \
    -o jsonpath='{.webhooks[0].clientConfig.caBundle}' 2>/dev/null || true)
  if [[ -n "${CA_BUNDLE}" ]]; then
    echo "cert-manager webhook caBundle injected."
    break
  fi
  if [[ "${i}" -eq 60 ]]; then
    echo "ERROR: cert-manager webhook caBundle was not injected after 5m. Check:" >&2
    echo "  kubectl --context=${CONTEXT} -n cert-manager logs deploy/cert-manager-cainjector" >&2
    exit 1
  fi
  sleep 5
done

# ==============================================================================
# Step 3: Reserve Global External IP, Configure Domain & Certificate Manager
# ==============================================================================
echo "=================================================================="
echo "Step 4: Configuring Global External IP, Domain & Certificate Manager..."
echo "=================================================================="
if ! gcloud compute addresses describe "${ADDRESS_NAME}" --global --project="${PROJECT_ID}" >/dev/null 2>&1; then
  gcloud compute addresses create "${ADDRESS_NAME}" --global --ip-version=IPV4 \
    --network-tier=PREMIUM --project="${PROJECT_ID}"
fi

export ADDRESS=$(gcloud compute addresses describe "${ADDRESS_NAME}" \
  --global --project="${PROJECT_ID}" --format='value(address)')
echo "Global External IP (${ADDRESS_NAME}): ${ADDRESS}"

if [[ -z "${WORKSPACES_HOST}" ]]; then
  export WORKSPACES_HOST="notebooks.${ADDRESS}.sslip.io"
  echo "No WORKSPACES_HOST specified. Automatically using sslip.io domain: ${WORKSPACES_HOST}"
else
  echo "Using custom WORKSPACES_HOST: ${WORKSPACES_HOST}"
  echo "Ensure your DNS A record maps ${WORKSPACES_HOST} -> ${ADDRESS}"
fi

if [[ -z "${DESKTOP_HOST}" ]]; then
  export DESKTOP_HOST="connect.${ADDRESS}.sslip.io"
  echo "No DESKTOP_HOST specified. Automatically using sslip.io domain: ${DESKTOP_HOST}"
else
  echo "Using custom DESKTOP_HOST: ${DESKTOP_HOST}"
  echo "Ensure your DNS A record maps ${DESKTOP_HOST} -> ${ADDRESS}"
fi

if ! gcloud certificate-manager maps describe "${CERTIFICATE_MAP}" --project="${PROJECT_ID}" >/dev/null 2>&1; then
  gcloud certificate-manager maps create "${CERTIFICATE_MAP}" --project="${PROJECT_ID}"
fi

# Helper function to ensure a Certificate Manager certificate exists and covers the target domain
ensure_certificate() {
  local cert_name="$1"
  local target_domain="$2"
  local out_var="$3"

  # Check if the desired certificate name already exists
  if gcloud certificate-manager certificates describe "${cert_name}" --project="${PROJECT_ID}" >/dev/null 2>&1; then
    local existing_domains
    existing_domains=$(gcloud certificate-manager certificates describe "${cert_name}" \
      --project="${PROJECT_ID}" --format='value(managed.domains,sanDnsnames)' 2>/dev/null || true)
    if [[ "${existing_domains}" == *"${target_domain}"* ]]; then
      echo "Certificate '${cert_name}' covers '${target_domain}'."
      eval "${out_var}=\"${cert_name}\""
      return 0
    fi
    echo "Existing certificate '${cert_name}' covers '${existing_domains}', but target domain is '${target_domain}'."
  fi

  # Check if another certificate in the project already covers target_domain
  local alt_cert
  alt_cert=$(gcloud certificate-manager certificates list --project="${PROJECT_ID}" \
    --format='json' 2>/dev/null | jq -r --arg domain "${target_domain}" \
    '.[] | select(any((.managed.domains[]?, .sanDnsnames[]?); . == $domain)) | .name' | awk -F'/' '{print $NF}' | head -n1 || true)
  if [[ -n "${alt_cert}" ]]; then
    echo "Found existing certificate '${alt_cert}' covering '${target_domain}'."
    eval "${out_var}=\"${alt_cert}\""
    return 0
  fi

  # If cert_name exists with the wrong domain, recreate it
  if gcloud certificate-manager certificates describe "${cert_name}" --project="${PROJECT_ID}" >/dev/null 2>&1; then
    echo "Recreating certificate '${cert_name}' for domain '${target_domain}'..."
    local entries_to_delete
    entries_to_delete=$(gcloud certificate-manager maps entries list --map="${CERTIFICATE_MAP}" \
      --project="${PROJECT_ID}" --format='json' 2>/dev/null | jq -r --arg cert "${cert_name}" \
      '.[] | select(any(.certificates[]?; endswith("/certificates/" + $cert))) | .name' | awk -F'/' '{print $NF}' || true)
    for entry in ${entries_to_delete}; do
      echo "Removing map entry '${entry}' referencing '${cert_name}' before certificate recreation..."
      gcloud certificate-manager maps entries delete "${entry}" \
        --map="${CERTIFICATE_MAP}" --project="${PROJECT_ID}" --quiet || true
    done
    gcloud certificate-manager certificates delete "${cert_name}" --project="${PROJECT_ID}" --quiet
  fi

  echo "Creating Certificate Manager certificate '${cert_name}' for '${target_domain}'..."
  gcloud certificate-manager certificates create "${cert_name}" \
    --domains="${target_domain}" --project="${PROJECT_ID}"
  eval "${out_var}=\"${cert_name}\""
}

# Helper function to ensure a Certificate Map entry exists for the target hostname
ensure_map_entry() {
  local entry_name="$1"
  local target_host="$2"
  local cert_name="$3"

  # Check if an entry for this exact hostname already exists in the map under any entry name
  local existing_entry_for_host
  existing_entry_for_host=$(gcloud certificate-manager maps entries list --map="${CERTIFICATE_MAP}" \
    --project="${PROJECT_ID}" --format='json' 2>/dev/null | jq -r --arg host "${target_host}" \
    '.[] | select(.hostname == $host) | .name' | awk -F'/' '{print $NF}' | head -n1 || true)

  if [[ -n "${existing_entry_for_host}" ]]; then
    local current_certs
    current_certs=$(gcloud certificate-manager maps entries describe "${existing_entry_for_host}" \
      --map="${CERTIFICATE_MAP}" --project="${PROJECT_ID}" --format='value(certificates)' 2>/dev/null || true)
    if [[ "${current_certs}" != *"${cert_name}"* ]]; then
      echo "Updating certificate on existing map entry '${existing_entry_for_host}' to '${cert_name}'..."
      gcloud certificate-manager maps entries update "${existing_entry_for_host}" \
        --map="${CERTIFICATE_MAP}" --certificates="${cert_name}" --project="${PROJECT_ID}"
    fi
    return 0
  fi

  # If entry_name exists but points to a different hostname, remove it first
  if gcloud certificate-manager maps entries describe "${entry_name}" --map="${CERTIFICATE_MAP}" --project="${PROJECT_ID}" >/dev/null 2>&1; then
    echo "Certificate map entry '${entry_name}' exists with different hostname. Recreating for '${target_host}'..."
    gcloud certificate-manager maps entries delete "${entry_name}" \
      --map="${CERTIFICATE_MAP}" --project="${PROJECT_ID}" --quiet
  fi

  echo "Creating Certificate Map entry '${entry_name}' for '${target_host}'..."
  gcloud certificate-manager maps entries create "${entry_name}" \
    --map="${CERTIFICATE_MAP}" --certificates="${cert_name}" \
    --hostname="${target_host}" --project="${PROJECT_ID}"
}

ACTUAL_WORKSPACES_CERT=""
ensure_certificate "${CERTIFICATE_NAME}" "${WORKSPACES_HOST}" ACTUAL_WORKSPACES_CERT

DESKTOP_CERTIFICATE="${CERTIFICATE_NAME}-desktop"
ACTUAL_DESKTOP_CERT=""
ensure_certificate "${DESKTOP_CERTIFICATE}" "${DESKTOP_HOST}" ACTUAL_DESKTOP_CERT

ensure_map_entry notebooks "${WORKSPACES_HOST}" "${ACTUAL_WORKSPACES_CERT}"
ensure_map_entry notebooks-desktop "${DESKTOP_HOST}" "${ACTUAL_DESKTOP_CERT}"

# Ensure a GKE-node-tagged firewall rule exists for Google Cloud Load Balancer
# health checks and Google Front Ends (35.191.0.0/16, 130.211.0.0/22).
# In Google-internal GCP projects, GCE Enforcer (gceenforcer-enforcer@system.gserviceaccount.com)
# deletes the untagged gkegw1-*-l7-default-global rule every 5 minutes because it
# lacks targetTags, causing periodic 503 failed_to_pick_backend errors in JupyterLab.
# A rule named gke-*-gclb-hc with --target-tags=<gke-node-tag> is exempted by GCE Enforcer.
FIRST_NODE=$(kubectl --context="${CONTEXT}" get nodes -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || true)
if [[ -n "${FIRST_NODE}" ]]; then
  FIRST_NODE_ZONE=$(kubectl --context="${CONTEXT}" get node "${FIRST_NODE}" \
    -o jsonpath='{.metadata.labels.topology\.kubernetes\.io/zone}' 2>/dev/null || true)
  GKE_NODE_TAG=$(gcloud compute instances describe "${FIRST_NODE}" \
    --zone="${FIRST_NODE_ZONE}" --project="${PROJECT_ID}" \
    --format='value(tags.items)' 2>/dev/null | tr ';' '\n' | grep -E '^gke-.*-node$' | head -n1 || true)
  CLUSTER_NETWORK=$(gcloud container clusters describe "${CLUSTER_NAME}" \
    --location="${LOCATION}" --project="${PROJECT_ID}" \
    --format='value(network)' 2>/dev/null || echo "default")
  if [[ -n "${GKE_NODE_TAG}" ]]; then
    GCLB_FW_NAME="${GKE_NODE_TAG%-node}-gclb-hc"
    if ! gcloud compute firewall-rules describe "${GCLB_FW_NAME}" --project="${PROJECT_ID}" >/dev/null 2>&1; then
      echo "Creating GKE-node-tagged firewall rule '${GCLB_FW_NAME}' (target tag: ${GKE_NODE_TAG}) for GCLB health checks..."
      gcloud compute firewall-rules create "${GCLB_FW_NAME}" \
        --project="${PROJECT_ID}" \
        --network="${CLUSTER_NETWORK}" \
        --target-tags="${GKE_NODE_TAG}" \
        --allow=tcp:8080,tcp:8081 \
        --source-ranges=35.191.0.0/16,130.211.0.0/22 \
        --description='{"kubernetes.io/cluster-id":"'"${CLUSTER_NAME}"'","purpose":"allow-gclb-health-checks-and-gfe"}'
    else
      echo "GKE-node-tagged firewall rule '${GCLB_FW_NAME}' already exists."
    fi
  fi
fi

# ==============================================================================
# Step 5: Render & Apply Standalone Kubeflow Workspaces (Fail-Closed Bootstrap)
# ==============================================================================
echo "=================================================================="
echo "Step 5: Rendering & Applying Standalone Kubeflow Workspaces..."
echo "=================================================================="
if [[ -n "${OAUTH_FILE}" && -f "${OAUTH_FILE}" ]]; then
  export IAP_CLIENT_ID=$(jq -er '.web.client_id' "${OAUTH_FILE}")
  export IAP_SECRET_NAME="${IAP_SECRET_NAME:-iap-oauth}"
fi

CONTROL_PLANE_IP=$(gcloud container clusters describe "${CLUSTER_NAME}" \
  --location="${LOCATION}" --project="${PROJECT_ID}" \
  --format='value(privateClusterConfig.privateEndpoint,controlPlaneEndpointsConfig.ipEndpointsConfig.privateEndpoint)' | awk '{print $1}')
if [[ -z "${CONTROL_PLANE_IP}" ]]; then
  CONTROL_PLANE_IP=$(gcloud container clusters describe "${CLUSTER_NAME}" \
    --location="${LOCATION}" --project="${PROJECT_ID}" \
    --format='value(endpoint)')
fi
export CONTROL_PLANE_CIDR="${CONTROL_PLANE_CIDR:-${CONTROL_PLANE_IP}/32}"

resolve_image() {
  local image_ref="$1"
  if [[ "${image_ref}" == *"@sha256:"* ]]; then
    echo "${image_ref}"
    return 0
  fi
  if [[ "${image_ref}" =~ (pkg\.dev|gcr\.io) ]] && command -v gcloud >/dev/null 2>&1; then
    local gar_digest
    gar_digest=$(gcloud artifacts docker images describe "${image_ref}" \
      --project="${PROJECT_ID:-}" --format='value(image_summary.fully_qualified_digest)' 2>/dev/null || true)
    if [[ -n "${gar_digest}" ]]; then
      echo "${gar_digest}"
      return 0
    fi
  fi
  if command -v docker >/dev/null 2>&1; then
    local d
    d=$(docker buildx imagetools inspect "${image_ref}" 2>/dev/null | awk '/Digest:/{print $2; exit}' || true)
    if [[ -n "${d}" ]]; then
      local base="${image_ref%%:*}"
      echo "${base}@${d}"
      return 0
    fi
  fi
  echo "${image_ref}"
}

export PROXY_IMAGE="${PROXY_IMAGE:-$(resolve_image "${REGISTRY}/gke-access-proxy:${TAG}")}"
export SNAPSHOT_IMAGE="${SNAPSHOT_IMAGE:-$(resolve_image "${REGISTRY}/gke-snapshot-addon:${TAG}")}"
export FRONTEND_IMAGE="${FRONTEND_IMAGE:-$(resolve_image "${UPSTREAM_REGISTRY}/workspaces-frontend:${UPSTREAM_TAG}")}"
export CONTROLLER_IMAGE="${CONTROLLER_IMAGE:-$(resolve_image "${UPSTREAM_REGISTRY}/workspaces-controller:${UPSTREAM_TAG}")}"
export BACKEND_IMAGE="${BACKEND_IMAGE:-$(resolve_image "${UPSTREAM_REGISTRY}/workspaces-backend:${UPSTREAM_TAG}")}"

jq -n \
  --arg cidr "${CONTROL_PLANE_CIDR}" \
  --arg host "${WORKSPACES_HOST}" \
  --arg desktopHost "${DESKTOP_HOST}" \
  --arg certificateMap "${CERTIFICATE_MAP}" \
  --arg addressName "${ADDRESS_NAME}" \
  --arg client "${IAP_CLIENT_ID}" \
  --arg secret "${IAP_SECRET_NAME}" \
  --arg tenant "${TENANT_NAMESPACE}" \
  --arg snapshotBucket "${SNAPSHOT_GCS_BUCKET}" \
  --argjson qps "${KUBE_CLIENT_QPS}" \
  --argjson burst "${KUBE_CLIENT_BURST}" \
  --arg proxy "${PROXY_IMAGE}" \
  --arg snapshot "${SNAPSHOT_IMAGE}" \
  --arg frontend "${FRONTEND_IMAGE}" \
  --arg controller "${CONTROLLER_IMAGE}" \
  --arg backend "${BACKEND_IMAGE}" \
  '{controlPlaneCIDR:$cidr,hostname:$host,desktopHostname:$desktopHost,certificateMap:$certificateMap,
    addressName:$addressName,iapClientID:$client,iapSecretName:$secret,
    iapAudience:"",kubeClientQPS:$qps,kubeClientBurst:$burst,snapshotGCSBucket:$snapshotBucket,tenants:[$tenant],
    images:{proxy:$proxy,snapshot:$snapshot,frontend:$frontend,controller:$controller,backend:$backend}}' \
  > "${SCRIPT_DIR}/deployment.local.json"

rm -rf "${SCRIPT_DIR}/rendered/bootstrap"
make -C "${SCRIPT_DIR}" plan CONFIG=deployment.local.json OUTPUT=rendered/bootstrap

kubectl --context="${CONTEXT}" apply --server-side --force-conflicts --field-manager=notebooks-gke \
  -f "${SCRIPT_DIR}/rendered/bootstrap/namespaces.json"
kubectl --context="${CONTEXT}" apply --server-side --force-conflicts --field-manager=notebooks-gke \
  -f "${SCRIPT_DIR}/rendered/bootstrap/isolation.json"

if [[ -n "${OAUTH_FILE}" && -f "${OAUTH_FILE}" && -n "${IAP_SECRET_NAME}" ]]; then
  if ! kubectl --context="${CONTEXT}" -n kubeflow-workspaces get secret "${IAP_SECRET_NAME}" >/dev/null 2>&1; then
    jq -jr '.web.client_secret' "${OAUTH_FILE}" | \
      kubectl --context="${CONTEXT}" -n kubeflow-workspaces create secret generic "${IAP_SECRET_NAME}" \
        --from-file=client_secret=/dev/stdin
  fi
fi

jq '{apiVersion,kind,items:[.items[]|select(.kind=="CustomResourceDefinition")]}' \
  "${SCRIPT_DIR}/rendered/bootstrap/applications.json" | \
  kubectl --context="${CONTEXT}" apply --server-side --force-conflicts --field-manager=notebooks-gke -f -

kubectl --context="${CONTEXT}" wait --for=condition=Established --timeout=2m \
  crd/workspaces.kubeflow.org crd/workspacekinds.kubeflow.org

kubectl --context="${CONTEXT}" apply --server-side --force-conflicts --field-manager=notebooks-gke \
  -f "${SCRIPT_DIR}/rendered/bootstrap/applications.json"
kubectl --context="${CONTEXT}" apply --server-side --force-conflicts --field-manager=notebooks-gke \
  -f "${SCRIPT_DIR}/rendered/bootstrap/edge.json"

# ==============================================================================
# Step 6: Discover IAP Backend Audience & Finalize Access Proxy
# ==============================================================================
echo "=================================================================="
echo "Step 6: Discovering GKE Backend Service Audience for IAP..."
echo "=================================================================="
NEG_NAME=""
for i in {1..60}; do
  NEG_NAME=$(kubectl --context="${CONTEXT}" -n kubeflow-workspaces get service gke-access-proxy \
    -o json 2>/dev/null | jq -er '.metadata.annotations["cloud.google.com/neg-status"] | fromjson | .network_endpoint_groups["8080"]' 2>/dev/null || true)
  if [[ -n "${NEG_NAME}" ]]; then
    break
  fi
  echo "Waiting for gke-access-proxy NEG annotation (${i}/60)..."
  sleep 5
done

MATCHED_BACKEND=""
for i in {1..60}; do
  MATCHED_BACKEND=$(gcloud compute backend-services list --global --project="${PROJECT_ID}" \
    --format='json(name,id,backends,iap.enabled)' | jq -ce --arg neg "${NEG_NAME}" \
    '[.[] | select(any(.backends[]?; .group | endswith("/networkEndpointGroups/"+$neg)))]
     | if length==1 then .[0] else empty end' 2>/dev/null || true)
  if [[ -n "${MATCHED_BACKEND}" ]]; then
    break
  fi
  echo "Waiting for GKE Gateway to attach global backend service for NEG ${NEG_NAME} (${i}/60)..."
  sleep 5
done

export BACKEND_SERVICE=$(jq -er '.name' <<< "${MATCHED_BACKEND}")
BACKEND_ID=$(jq -er '.id' <<< "${MATCHED_BACKEND}")
PROJECT_NUMBER=$(gcloud projects describe "${PROJECT_ID}" --format='value(projectNumber)')
export IAP_AUDIENCE="/projects/${PROJECT_NUMBER}/global/backendServices/${BACKEND_ID}"
echo "Discovered IAP Backend Service: ${BACKEND_SERVICE} (Audience: ${IAP_AUDIENCE})"

rm -rf "${SCRIPT_DIR}/rendered/ready"
jq --arg audience "${IAP_AUDIENCE}" '.iapAudience=$audience' \
  "${SCRIPT_DIR}/deployment.local.json" > "${SCRIPT_DIR}/rendered/deployment.ready.json"
make -C "${SCRIPT_DIR}" plan CONFIG=rendered/deployment.ready.json OUTPUT=rendered/ready

kubectl --context="${CONTEXT}" apply --server-side --force-conflicts --field-manager=notebooks-gke \
  -f "${SCRIPT_DIR}/rendered/ready/applications.json"
kubectl --context="${CONTEXT}" -n kubeflow-workspaces rollout restart deployment/gke-access-proxy

for component in workspaces-controller workspaces-backend workspaces-frontend gke-access-proxy gke-workspace-snapshot-addon; do
  kubectl --context="${CONTEXT}" -n kubeflow-workspaces rollout status deployment/"${component}" --timeout=5m
done

# ==============================================================================
# Step 7: Deploy Kubeflow Trainer (v2) & Kubeflow Spark Operator (No Istio)
# ==============================================================================
if [[ "${INSTALL_TRAINER}" == "true" || "${INSTALL_SPARK_OPERATOR}" == "true" ]]; then
  echo "=================================================================="
  echo "Step 7: Deploying Kubeflow Trainer (v2) & Spark Operator..."
  echo "=================================================================="
  if [[ ! -d "${DIST_DIR}/applications" ]]; then
    rm -rf "${DIST_DIR}"
    git clone https://github.com/kubeflow/community-distribution.git "${DIST_DIR}"
  fi

  # Create kubeflow-system and kubeflow namespaces directly instead of applying
  # common/kubeflow-namespace/base (which contains Istio-specific labels and NetworkPolicies)
  kubectl --context="${CONTEXT}" create namespace kubeflow-system --dry-run=client -o yaml | kubectl --context="${CONTEXT}" apply -f -
  kubectl --context="${CONTEXT}" create namespace kubeflow --dry-run=client -o yaml | kubectl --context="${CONTEXT}" apply -f -
  kubectl --context="${CONTEXT}" apply -k "${DIST_DIR}/common/kubeflow-roles/base"

  if [[ "${INSTALL_TRAINER}" == "true" ]]; then
    echo "Deploying Kubeflow Trainer (v2) in kubeflow-system..."
    TRAINER_SOURCE=(-k "${DIST_DIR}/applications/trainer/overlays")
    if [[ "${IS_AUTOPILOT}" == "true" ]]; then
      # Autopilot's GKE Warden rejects bindings to Group "system:authenticated", which
      # upstream Trainer uses for two read-only bindings. Rewrite those subjects to the
      # closest allowed equivalent: all ServiceAccounts plus the human PILOT_USERS.
      TRAINER_RENDERED="${SCRIPT_DIR}/rendered/ready/trainer.json"
      kubectl kustomize "${DIST_DIR}/applications/trainer/overlays" | \
        python3 -c 'import yaml, json, sys; print(json.dumps({"apiVersion": "v1", "kind": "List", "items": [d for d in yaml.safe_load_all(sys.stdin) if d]}))' | \
        jq --arg users "${PILOT_USERS}" \
          '([ $users | split(",")[] | split(" ")[] | select(length > 0) | {kind: "User", name: ., apiGroup: "rbac.authorization.k8s.io"} ]
            + [{kind: "Group", name: "system:serviceaccounts", apiGroup: "rbac.authorization.k8s.io"}]) as $allowed_subjects |
           .items |= map(
             if (.kind == "RoleBinding" or .kind == "ClusterRoleBinding")
                and any(.subjects[]?; .kind == "Group" and .name == "system:authenticated") then
               .subjects = ([.subjects[] | select(.kind != "Group" or .name != "system:authenticated")] + $allowed_subjects)
             else . end)' > "${TRAINER_RENDERED}"
      TRAINER_SOURCE=(-f "${TRAINER_RENDERED}")
    fi
    kubectl --context="${CONTEXT}" apply "${TRAINER_SOURCE[@]}" --server-side --force-conflicts || true
    kubectl --context="${CONTEXT}" wait --for=condition=Established crd/clustertrainingruntimes.trainer.kubeflow.org --timeout=60s
    kubectl --context="${CONTEXT}" wait --for=condition=Established crd/trainingruntimes.trainer.kubeflow.org --timeout=60s
    kubectl --context="${CONTEXT}" wait --for=condition=Established crd/trainjobs.trainer.kubeflow.org --timeout=60s
    kubectl --context="${CONTEXT}" apply "${TRAINER_SOURCE[@]}" --server-side --force-conflicts
    kubectl --context="${CONTEXT}" rollout status deployment/kubeflow-trainer-controller-manager -n kubeflow-system --timeout=180s
    kubectl --context="${CONTEXT}" rollout status deployment/jobset-controller-manager -n kubeflow-system --timeout=180s
  fi

  if [[ "${INSTALL_SPARK_OPERATOR}" == "true" ]]; then
    echo "Deploying Kubeflow Spark Operator in kubeflow..."
    kubectl --context="${CONTEXT}" apply -k "${DIST_DIR}/applications/spark/spark-operator/overlays/kubeflow" --server-side --force-conflicts
    kubectl --context="${CONTEXT}" wait --for=condition=Established crd/sparkapplications.sparkoperator.k8s.io --timeout=60s
    kubectl --context="${CONTEXT}" wait --for=condition=Established crd/scheduledsparkapplications.sparkoperator.k8s.io --timeout=60s
    kubectl --context="${CONTEXT}" wait --for=condition=Established crd/sparkconnects.sparkoperator.k8s.io --timeout=60s
    kubectl --context="${CONTEXT}" rollout status deployment/spark-operator-controller -n kubeflow --timeout=180s
    kubectl --context="${CONTEXT}" rollout status deployment/spark-operator-webhook -n kubeflow --timeout=180s
  fi
fi

# ==============================================================================
# Step 7b: GKE Pod Migration Controller (gke-labs/pod-migration)
# ==============================================================================
if [[ "${INSTALL_POD_MIGRATION}" == "true" ]]; then
  echo "=================================================================="
  echo "Step 7b: Deploying GKE Pod Migration Controller..."
  echo "=================================================================="
  if [[ "${BUILD_POD_MIGRATION_IMAGE}" == "true" ]]; then
    if [[ ! -d "${POD_MIGRATION_DIR}" ]]; then
      git clone https://github.com/gke-labs/pod-migration.git "${POD_MIGRATION_DIR}"
    fi
    # controller/Dockerfile refuses to build without LDFLAGS; mirror `make docker-build`.
    PM_GIT_COMMIT="$(git -C "${POD_MIGRATION_DIR}" rev-parse HEAD 2>/dev/null || echo unknown)"
    PM_VERSION="$(git -C "${POD_MIGRATION_DIR}" describe --tags --match 'v*' --dirty 2>/dev/null || echo v0.1.0-dev)"
    PM_BUILD_DATE="$(git -C "${POD_MIGRATION_DIR}" log -1 --format=%cI 2>/dev/null || echo unknown)"
    PM_VERSION_PKG="github.com/gke-labs/pod-migration/controller/internal/version"
    PM_LDFLAGS="-w -X '${PM_VERSION_PKG}.Version=${PM_VERSION}' -X '${PM_VERSION_PKG}.GitCommit=${PM_GIT_COMMIT}' -X '${PM_VERSION_PKG}.BuildDate=${PM_BUILD_DATE}'"
    if [[ -z "${POD_MIGRATION_IMAGE}" ]]; then
      POD_MIGRATION_IMAGE="${REGION}-docker.pkg.dev/${PROJECT_ID}/${REPO_NAME}/pod-migration-controller:${PM_GIT_COMMIT:0:12}"
      if ! gcloud artifacts repositories describe "${REPO_NAME}" --location="${REGION}" --project="${PROJECT_ID}" >/dev/null 2>&1; then
        gcloud artifacts repositories create "${REPO_NAME}" --repository-format=docker \
          --location="${REGION}" --project="${PROJECT_ID}"
      fi
    fi
    PM_REGISTRY_HOST="${POD_MIGRATION_IMAGE%%/*}"
    if [[ "${PM_REGISTRY_HOST}" =~ (pkg\.dev|gcr\.io)$ ]]; then
      gcloud auth configure-docker "${PM_REGISTRY_HOST}" --quiet
    fi
    # --mount=type=cache in controller/Dockerfile needs BuildKit (default only on Docker >= 23).
    DOCKER_BUILDKIT=1 docker build --platform=linux/amd64 --build-arg LDFLAGS="${PM_LDFLAGS}" \
      -t "${POD_MIGRATION_IMAGE}" "${POD_MIGRATION_DIR}/controller"
    docker push "${POD_MIGRATION_IMAGE}"
  fi

  # Images in Artifact Registry need reader access for the node service account.
  if [[ "${POD_MIGRATION_IMAGE}" =~ ^([a-z0-9-]+)-docker\.pkg\.dev/([^/]+)/([^/]+)/ ]]; then
    PM_AR_LOCATION="${BASH_REMATCH[1]}"
    PM_AR_PROJECT="${BASH_REMATCH[2]}"
    PM_AR_REPO="${BASH_REMATCH[3]}"
    GKE_SA="$(gcloud iam service-accounts list --project="${PROJECT_ID}" --filter="displayName:Compute Engine default service account" --format='value(email)' 2>/dev/null | head -n1 || true)"
    if [[ -z "${GKE_SA}" ]] || ! gcloud artifacts repositories add-iam-policy-binding "${PM_AR_REPO}" \
        --location="${PM_AR_LOCATION}" --project="${PM_AR_PROJECT}" \
        --member="serviceAccount:${GKE_SA}" --role="roles/artifactregistry.reader" >/dev/null 2>&1; then
      echo "WARNING: could not grant roles/artifactregistry.reader on ${PM_AR_PROJECT}/${PM_AR_LOCATION}/${PM_AR_REPO} to the Compute Engine default service account." >&2
    fi
    echo "NOTE: if your nodes use a custom service account, grant it roles/artifactregistry.reader on ${PM_AR_REPO} or the controller will hit ImagePullBackOff."
  fi

  # Both controller-install.yaml and controller/deploy.yaml use placeholder webhook path
  # secrets (<YOUR_EVICTION_WEBHOOK_PATH_SECRET> and <YOUR_MUTATING_WEBHOOK_PATH_SECRET>)
  # that must be lowercase RFC 1123 strings. Reuse existing secrets on re-runs for idempotency.
  PM_EVICTION_SECRET="$(kubectl --context="${CONTEXT}" -n pod-migration-system get secret pod-migration-webhook-path \
    -o jsonpath='{.data.eviction}' 2>/dev/null | base64 -d 2>/dev/null || true)"
  PM_MUTATING_SECRET="$(kubectl --context="${CONTEXT}" -n pod-migration-system get secret pod-migration-webhook-path \
    -o jsonpath='{.data.mutating}' 2>/dev/null | base64 -d 2>/dev/null || true)"
  if [[ -z "${PM_EVICTION_SECRET}" || "${PM_EVICTION_SECRET}" == *"<YOUR_"* ]]; then
    PM_EVICTION_SECRET="$(openssl rand -hex 16)"
  fi
  if [[ -z "${PM_MUTATING_SECRET}" || "${PM_MUTATING_SECRET}" == *"<YOUR_"* ]]; then
    PM_MUTATING_SECRET="$(openssl rand -hex 16)"
  fi

  if [[ "${BUILD_POD_MIGRATION_IMAGE}" == "true" ]]; then
    echo "Using locally built pod-migration-controller image: ${POD_MIGRATION_IMAGE}"
    # controller/deploy.yaml does not include the CRDs; apply them and wait before starting the controller.
    kubectl --context="${CONTEXT}" apply -f "${POD_MIGRATION_DIR}/controller/config/crd/bases"
    kubectl --context="${CONTEXT}" wait --for=condition=Established \
      crd/podmigrations.podmigration.gke.io crd/podmigrationjobs.podmigration.gke.io --timeout=60s
    sed -E \
      -e "s|image: .*CONTROLLER_IMAGE.*|image: ${POD_MIGRATION_IMAGE}|g" \
      -e "s|<YOUR_EVICTION_WEBHOOK_PATH_SECRET>|${PM_EVICTION_SECRET}|g" \
      -e "s|<YOUR_MUTATING_WEBHOOK_PATH_SECRET>|${PM_MUTATING_SECRET}|g" \
      "${POD_MIGRATION_DIR}/controller/deploy.yaml" | kubectl --context="${CONTEXT}" apply -f -
  else
    mkdir -p "${SCRIPT_DIR}/bin"
    DEFAULT_PM_MANIFEST_URL="https://github.com/gke-labs/pod-migration/releases/download/${POD_MIGRATION_VERSION}/controller-install.yaml"
    if [[ "${POD_MIGRATION_MANIFEST_URL}" == "${DEFAULT_PM_MANIFEST_URL}" ]]; then
      POD_MIGRATION_MANIFEST="${SCRIPT_DIR}/bin/pod-migration-controller-${POD_MIGRATION_VERSION}.yaml"
      if [[ ! -f "${POD_MIGRATION_MANIFEST}" ]]; then
        echo "Downloading pod-migration ${POD_MIGRATION_VERSION} controller manifest..."
        curl -fsSL "${POD_MIGRATION_MANIFEST_URL}" -o "${POD_MIGRATION_MANIFEST}"
      fi
    else
      POD_MIGRATION_MANIFEST="${SCRIPT_DIR}/bin/pod-migration-controller-custom.yaml"
      echo "Downloading pod-migration controller manifest from ${POD_MIGRATION_MANIFEST_URL}..."
      curl -fsSL "${POD_MIGRATION_MANIFEST_URL}" -o "${POD_MIGRATION_MANIFEST}"
    fi
    PM_SED_ARGS=(
      -e "s|<YOUR_EVICTION_WEBHOOK_PATH_SECRET>|${PM_EVICTION_SECRET}|g"
      -e "s|<YOUR_MUTATING_WEBHOOK_PATH_SECRET>|${PM_MUTATING_SECRET}|g"
    )
    if [[ -n "${POD_MIGRATION_IMAGE}" ]]; then
      echo "Using custom pod-migration-controller image: ${POD_MIGRATION_IMAGE}"
      PM_SED_ARGS+=(-e "s|image: ghcr\.io/gke-labs/pod-migration-controller[^[:space:]]*|image: ${POD_MIGRATION_IMAGE}|g")
    else
      echo "Applying published pod-migration ${POD_MIGRATION_VERSION} controller manifest..."
    fi
    sed -E "${PM_SED_ARGS[@]}" "${POD_MIGRATION_MANIFEST}" | kubectl --context="${CONTEXT}" apply -f -
    kubectl --context="${CONTEXT}" wait --for=condition=Established \
      crd/podmigrations.podmigration.gke.io crd/podmigrationjobs.podmigration.gke.io --timeout=60s
  fi
  kubectl --context="${CONTEXT}" -n pod-migration-system rollout status \
    deployment/pod-migration-controller --timeout=180s
fi

# ==============================================================================
# Step 8: Admit Users via IAP & Apply Tenant RBAC + Sample WorkspaceKind
# ==============================================================================
echo "=================================================================="
echo "Step 8: Admitting Users via IAP & Configuring Tenant Workspace..."
echo "=================================================================="
for user_email in $(echo "${PILOT_USERS}" | tr ',' ' '); do
  if [[ -n "${user_email}" ]]; then
    echo "Granting IAP access to ${user_email}..."
    gcloud iap web add-iam-policy-binding --project="${PROJECT_ID}" \
      --resource-type=backend-services --service="${BACKEND_SERVICE}" \
      --member="user:${user_email}" --role=roles/iap.httpsResourceAccessor --condition=None
  fi
done

kubectl kustomize --load-restrictor=LoadRestrictionsNone "${SCRIPT_DIR}/manifests/pilot" | \
  python3 -c 'import yaml, json, sys; print(json.dumps({"apiVersion": "v1", "kind": "List", "items": [d for d in yaml.safe_load_all(sys.stdin) if d]}))' | \
  jq --arg users "${PILOT_USERS}" --arg ns "${TENANT_NAMESPACE}" \
    '([ $users | split(",")[] | split(" ")[] | select(length > 0) | {kind: "User", name: ., apiGroup: "rbac.authorization.k8s.io"} ]) as $user_subjects |
     {apiVersion:"v1",kind:"List",items:(.items | map(
      (if .kind=="Namespace" then .metadata.name=$ns else . end) |
      (if .metadata.namespace != null then .metadata.namespace=$ns else . end) |
      (if .kind=="ValidatingAdmissionPolicy" then .spec.matchConstraints.namespaceSelector.matchLabels["kubernetes.io/metadata.name"]=$ns else . end) |
      (if .kind=="RoleBinding" or .kind=="ClusterRoleBinding" then
        .subjects = (
          (.subjects | map(
            select(.kind != "User") |
            (if .namespace != null then .namespace=$ns else . end) |
            (if .kind=="Group" and (.name | startswith("system:serviceaccounts:")) then .name=("system:serviceaccounts:"+$ns) else . end)
          )) + $user_subjects
        )
      else . end)
    ))}' > "${SCRIPT_DIR}/rendered/ready/customer-pilot.json"

kubectl --context="${CONTEXT}" apply --server-side --field-manager=notebooks-gke-pilot \
  -f "${SCRIPT_DIR}/rendered/ready/customer-pilot.json"

# pod-migration's eviction/scheduling-gate webhooks and restore-order admission policy only
# act on namespaces labeled pod-migration.gke.io/managed=true.
if [[ "${INSTALL_POD_MIGRATION}" == "true" ]]; then
  kubectl --context="${CONTEXT}" label namespace "${TENANT_NAMESPACE}" \
    pod-migration.gke.io/managed=true --overwrite
fi

# Register the example WorkspaceKinds from ../../images/workspacekinds/ so that the
# tenant has ready-to-use Workspace options as soon as the deployment finishes.
# Prebuilt workspace images from GitHub Container Registry (ghcr.io) are used directly.
# GPU/TPU pod options select nodes through the GKE
# ComputeClasses in ../../examples/compute-classes/ (supported on both Autopilot and
# Standard), which are applied first so those options do not stay Pending.
# To switch to the custom images later, build them with ../../images/build.sh and
# re-apply the templates as described in ../../images/README.md.
if [[ "${APPLY_SAMPLE_WORKSPACEKIND}" == "true" ]]; then
  if [[ "${APPLY_COMPUTE_CLASSES}" == "true" ]]; then
    echo "Applying GPU/TPU ComputeClasses from ${COMPUTE_CLASSES_DIR}..."
    kubectl --context="${CONTEXT}" apply --server-side --force-conflicts \
      --field-manager=notebooks-gke-pilot -f "${COMPUTE_CLASSES_DIR}"
  fi

  WORKSPACEKIND_TEMPLATES=()
  for template in ${SAMPLE_WORKSPACEKINDS}; do
    if [[ -f "${template}" ]]; then
      WORKSPACEKIND_TEMPLATES+=("${template}")
    else
      echo "WARNING: WorkspaceKind template '${template}' not found; skipping." >&2
    fi
  done
  if [[ ${#WORKSPACEKIND_TEMPLATES[@]} -gt 0 ]]; then
    echo "Registering example WorkspaceKinds (prebuilt workspace images): ${WORKSPACEKIND_TEMPLATES[*]}"
    mkdir -p "${SCRIPT_DIR}/rendered/ready"
    : > "${SCRIPT_DIR}/rendered/ready/workspacekinds.yaml"
    for template in "${WORKSPACEKIND_TEMPLATES[@]}"; do
      echo "---" >> "${SCRIPT_DIR}/rendered/ready/workspacekinds.yaml"
      if command -v envsubst >/dev/null 2>&1; then
        sed "s|ghcr.io/gke-labs/workspaces|${REGISTRY}|g" "${template}" | envsubst '${GCS_BUCKET}' >> "${SCRIPT_DIR}/rendered/ready/workspacekinds.yaml"
      else
        sed -e "s|\${GCS_BUCKET}|${GCS_BUCKET}|g" -e "s|ghcr.io/gke-labs/workspaces|${REGISTRY}|g" "${template}" >> "${SCRIPT_DIR}/rendered/ready/workspacekinds.yaml"
      fi
    done
    kubectl --context="${CONTEXT}" apply --server-side --force-conflicts \
      --field-manager=notebooks-gke-pilot -f "${SCRIPT_DIR}/rendered/ready/workspacekinds.yaml"
  fi
fi

# ==============================================================================
# Step 9: Configure Snapshot GCS Bucket & Workload Identity IAM Bindings
# ==============================================================================
echo "=================================================================="
echo "Step 9: Configuring Snapshot GCS Bucket & Workload Identity..."
echo "=================================================================="
if ! gcloud storage buckets describe "gs://${SNAPSHOT_GCS_BUCKET}" --project="${PROJECT_ID}" >/dev/null 2>&1; then
  echo "Creating GCS bucket gs://${SNAPSHOT_GCS_BUCKET}..."
  # GKE PodSnapshot's finalizer (gps-controller) requires Hierarchical Namespace
  # (which requires Uniform Bucket-Level Access) to delete GCS snapshot folders.
  gcloud storage buckets create "gs://${SNAPSHOT_GCS_BUCKET}" \
    --location="${REGION}" \
    --uniform-bucket-level-access \
    --enable-hierarchical-namespace \
    --project="${PROJECT_ID}" || true
fi
gcloud storage buckets add-iam-policy-binding "gs://${SNAPSHOT_GCS_BUCKET}" \
  --member="principalSet://iam.googleapis.com/projects/${PROJECT_NUMBER}/locations/global/workloadIdentityPools/${PROJECT_ID}.svc.id.goog/namespace/${TENANT_NAMESPACE}" \
  --role="roles/storage.objectUser" >/dev/null || true
gcloud storage buckets add-iam-policy-binding "gs://${SNAPSHOT_GCS_BUCKET}" \
  --member="principalSet://iam.googleapis.com/projects/${PROJECT_NUMBER}/locations/global/workloadIdentityPools/${PROJECT_ID}.svc.id.goog/namespace/${TENANT_NAMESPACE}" \
  --role="roles/storage.bucketViewer" >/dev/null || true

# Grant GKE Service Agent roles/storage.objectUser on SNAPSHOT_GCS_BUCKET so
# podsnapshot.gke.io/podsnapshot-finalizer can delete consumed/expired snapshot files in GCS
gcloud storage buckets add-iam-policy-binding "gs://${SNAPSHOT_GCS_BUCKET}" \
  --member="serviceAccount:service-${PROJECT_NUMBER}@container-engine-robot.iam.gserviceaccount.com" \
  --role="roles/storage.objectUser" >/dev/null || true

# Configure a GCS Object Lifecycle Delete rule (default 14 days) on SNAPSHOT_GCS_BUCKET
# as a hard billing backstop against orphaned snapshots
export SNAPSHOT_RETENTION_DAYS="${SNAPSHOT_RETENTION_DAYS:-14}"
cat <<EOF > /tmp/snapshot-lifecycle.json
{
  "rule": [
    {
      "action": {"type": "Delete"},
      "condition": {"age": ${SNAPSHOT_RETENTION_DAYS}}
    }
  ]
}
EOF
gcloud storage buckets update "gs://${SNAPSHOT_GCS_BUCKET}" \
  --lifecycle-file=/tmp/snapshot-lifecycle.json --project="${PROJECT_ID}" >/dev/null || true
rm -f /tmp/snapshot-lifecycle.json

echo "=================================================================="
echo "✅ Standalone Kubeflow Workspaces Deployment Complete!"
echo "=================================================================="
echo "  Public HTTPS URL:  https://${WORKSPACES_HOST}/workspaces/"
echo "  VS Code Tokens:    https://${WORKSPACES_HOST}/workspaces/connections"
echo "  Desktop Endpoint:  https://${DESKTOP_HOST}/"
echo "  Admitted Users:    ${PILOT_USERS}"
echo "  Tenant Namespace:  ${TENANT_NAMESPACE}"
echo "  Snapshot Bucket:   gs://${SNAPSHOT_GCS_BUCKET}"
echo ""
echo "Next steps:"
echo "  1. Open https://${WORKSPACES_HOST}/workspaces/ and create a Workspace from the"
echo "     'jupyterlab' or 'codeserver' WorkspaceKind in namespace '${TENANT_NAMESPACE}'."
echo "  2. To build custom workspace images, see ../../images/README.md."
echo "  3. To run the end-to-end examples, see ../../examples/README.md."
echo ""
echo "------------------------------------------------------------------"
echo "ℹ️  Initial Access & Certificate Provisioning Status:"
echo "------------------------------------------------------------------"
echo "Certificate Manager certificates '${ACTUAL_WORKSPACES_CERT}' and '${ACTUAL_DESKTOP_CERT}' use Load Balancer"
echo "authorization (ACME TLS-ALPN-01 on port 443). They begin issuance only after the GKE Gateway"
echo "becomes healthy, and typically take 5-15 minutes to reach ACTIVE state."
echo ""
echo "Current Certificate Status:"
gcloud certificate-manager certificates list --project="${PROJECT_ID}" \
  --filter="name:(${ACTUAL_WORKSPACES_CERT} OR ${ACTUAL_DESKTOP_CERT})" \
  --format="table(name,managed.state:label=STATE,managed.authorizationAttemptInfo[0].state:label=AUTHORIZATION,updateTime:label=UPDATED)" 2>/dev/null || true
echo ""
echo "Troubleshooting connection errors when accessing https://${WORKSPACES_HOST}/workspaces/:"
echo "  • ERR_CONNECTION_CLOSED (or 'unexpectedly closed the connection'):"
echo "    The certificate is still in PROVISIONING / AUTHORIZING state. Google Front End terminates"
echo "    the TLS handshake until the certificate becomes ACTIVE. Wait 5-15 minutes and monitor:"
echo "      gcloud certificate-manager certificates describe ${ACTUAL_WORKSPACES_CERT} --project=${PROJECT_ID}"
echo ""
echo "  • ERR_CONNECTION_RESET (or 'site can’t be reached'):"
echo "    The GKE Gateway has not finished provisioning the load balancer forwarding rule."
echo "    Check Gateway status and sync events for possible org policy or quota issues:"
echo "      kubectl describe gateway notebooks -n kubeflow-workspaces"
echo "=================================================================="

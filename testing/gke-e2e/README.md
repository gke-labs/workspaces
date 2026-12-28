# GKE End-to-End Test

End-to-end test that runs directly on a real Google Kubernetes Engine (GKE)
cluster, validating the full setup documented in
[`examples/README.md`](../../examples/README.md) and stateful CPU pause/resume
with GKE Pod Snapshots using
[`examples/resumable-notebooks/cpu_checkpoint_restore_example.ipynb`](../../examples/resumable-notebooks/cpu_checkpoint_restore_example.ipynb).

## What It Tests

1. **Cluster creation** (`examples/README.md` Step 1):
   - Creates a fresh GKE Standard cluster (`--enable-pod-snapshots`,
     `--enable-dataplane-v2`, `--gateway-api=standard`, Workload Identity,
     `HttpLoadBalancing,RayOperator`, Image Streaming) plus a `gvisor-pool`
     node pool (or a GKE Autopilot cluster with `CLUSTER_MODE=autopilot`).
   - Verifies GKE Pod Snapshot CRDs (`podsnapshots.podsnapshot.gke.io`, etc.).
2. **GCS data bucket & Workload Identity** (`examples/README.md` Step 2):
   - Creates a per-run GCS data bucket and grants `roles/storage.objectUser`
     to the tenant namespace's Workload Identity `principalSet`.
3. **Standalone platform deployment** (`examples/README.md` Steps 3 & 6):
   - Runs `providers/gke/deploy_standalone.sh`.
   - Verifies all platform deployments (`workspaces-controller`,
     `workspaces-backend`, `workspaces-frontend`, `gke-access-proxy`,
     `gke-workspace-snapshot-addon`, and `pod-migration-controller`),
     `WorkspaceKind`s (`jupyterlab`, `codeserver`, `jupyterlab-resumable`),
     `ComputeClass`es (`gpu-t4-spot`), `pod-migration.gke.io/managed=true` on
     `${TENANT_NAMESPACE}`, and `PodSnapshotStorageConfig` (`Ready=True`).
4. **Resumable WorkspaceKind & Workspace** (`examples/resumable-notebooks/`):
   - Registers `jupyterlab-resumable` with `envsubst '${GCS_BUCKET}'`.
   - Creates a `notebooks-gke-rwo` home PVC and a `jupyterlab-resumable` CPU
     `Workspace` (`jupyterlab-cpu`, `small_cpu`).
   - Verifies `runtimeClassName: gvisor` and `$GCS_BUCKET` injection.
5. **Notebook execution + PodSnapshot Pause & Resume**:
   - Connects to the Workspace Pod's JupyterLab server (`http://127.0.0.1:8888`)
     using a short-lived `kubectl exec` HTTP/WebSocket client (which exits before
     pause; the Python kernel is spawned by `jupyter-lab` inside the checkpointed
     init process tree).
   - Uploads `cpu_checkpoint_restore_example.ipynb` via the Jupyter Contents API
     and launches a Python 3 kernel inside `jupyter-lab`'s checkpointed process
     tree.
   - Verifies Workload Identity GCS read/write to `$GCS_BUCKET` from the kernel.
   - Executes **Step 1** and **Step 2** directly from
     `cpu_checkpoint_restore_example.ipynb` (allocating the ~160 MiB NumPy array
     and starting the 1 Hz background ticker thread).
   - Pauses the Workspace (`spec.paused=true`), verifies `status.state=Paused`,
     a `Ready=True` `PodSnapshot`, and 0 running pods.
   - Holds in Paused state (`PAUSE_HOLD_SECONDS=10`), then resumes
     (`spec.paused=false`) and verifies the restored Pod carries
     `podsnapshot.gke.io/ps-name` and `runtimeClassName=gvisor`.
   - Reconnects to the **same** `kernel_id` and executes **only Step 3** from
     `cpu_checkpoint_restore_example.ipynb`, asserting all 6 `[PASS]` checks
     (`same process`, `array bit-identical`, `numerical consistency`,
     `in-memory variables preserved`, `process was frozen during pause`,
     `cpu compute operational`), matching PID, and zero `[FAIL]`.
6. **Eviction-triggered cross-node Pod Migration** (when `VERIFY_POD_MIGRATION=true`, default):
   - Verifies `PodMigration/kubeflow-pod-migration` reaches `Ready=True` with
     namespace-scoped storage (`gs://<snapshot-bucket>/<namespace>/...`) and a
     single managed `PodSnapshotPolicy` (`psp-kubeflow-pod-migration-manual`).
   - Establishes an ephemeral `/tmp` marker file and live Jupyter kernel
     in-memory state (NumPy array + marker variable).
   - Cordons the Pod's origin gVisor node (on Standard clusters with 2 gVisor
     nodes) and submits a `policy/v1` Eviction, verifying `PodMigrationJob`
     reaches `Succeeded` and the replacement Pod restores on a different gVisor
     node.
   - Reconnects to the **same** `kernel_id` on the migrated Pod and asserts
     identical PID, bit-identical in-memory state, preserved `/tmp` marker, and
     automatic GC of the consumed `psmt-*` `PodSnapshot`.
7. **Teardown & Cluster Deletion** (runs automatically on exit):
   - Runs `providers/gke/cleanup_standalone.sh` with
     `DELETE_EDGE_RESOURCES=true` and `DELETE_SNAPSHOT_BUCKET=true`.
   - Deletes the data GCS bucket, the per-cluster GCLB health-check firewall
     rule, and the GKE cluster itself.

## Prerequisites

- Authenticated `gcloud` CLI (`gcloud auth login`) with permissions to create
  GKE clusters, GCS buckets, Global IPs, Certificate Manager resources, IAP
  bindings, and firewall rules in `PROJECT_ID`.
- Local tools: `gcloud`, `kubectl`, `jq`, `python3` (stdlib only — no pip
  packages required), `envsubst`, `git`, `curl`.

## Usage

Run with defaults (`PROJECT_ID="${USER}-gke-dev"`,
`PILOT_USERS="${USER}@google.com"`):

```bash
./testing/gke-e2e/run_gke_e2e.sh
```

Typical end-to-end runtime is **~20–30 minutes** (mostly GKE cluster creation,
platform deployment, and cluster deletion).

### Useful Environment Overrides

| Variable | Default | Description |
| :--- | :--- | :--- |
| `PROJECT_ID` | `${USER}-gke-dev` | GCP project ID |
| `PILOT_USERS` | `${USER}@google.com` | Comma-separated user email(s) admitted via IAP & RBAC |
| `CLUSTER_MODE` | `standard` | `standard` (Standard + `gvisor-pool`) or `autopilot` |
| `REGION` | `us-west1` | GCP region for GCS buckets (and cluster location in Autopilot) |
| `LOCATION` | `us-west1-a` (or `REGION` in Autopilot) | GKE cluster zone or region |
| `CLUSTER_NAME` | `kf-e2e-<MMDD-HHMMSS>` | Unique per-run GKE cluster name |
| `TENANT_NAMESPACE` | `kubeflow-user` | Tenant namespace for Workspaces |
| `PAUSE_HOLD_SECONDS` | `10` | Seconds to stay paused before resuming |
| `VERIFY_POD_MIGRATION` | `true` | Run Step 7 eviction-triggered cross-node Pod Migration verification (`false` to skip) |
| `KEEP_ON_FAILURE` | `false` | Set `true` to preserve the cluster if the test fails (for debugging) |
| `CLEANUP_ON_EXIT` | `true` | Set `false` to skip all teardown steps on exit |
| `SKIP_CLUSTER_CREATE` | `false` | Reuse an existing cluster named `CLUSTER_NAME` |
| `SKIP_CLUSTER_DELETE` | `false` | Skip deleting the GKE cluster during teardown |

Example — run on GKE Autopilot and keep the cluster if anything fails:

```bash
CLUSTER_MODE=autopilot KEEP_ON_FAILURE=true ./testing/gke-e2e/run_gke_e2e.sh
```

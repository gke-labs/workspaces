#!/usr/bin/env python3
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

"""End-to-end verifier for eviction-triggered cross-node Pod Migration on GKE.

Uses only the Python standard library (zero pip dependencies) to verify:
  1. Singleton PodMigration/kubeflow-pod-migration in the tenant namespace reaches
     Ready=True with namespace-scoped GCS storage and single PodSnapshotPolicy
     (psp-kubeflow-pod-migration-manual).
  2. The Workspace Pod carries pod-migration.gke.io/enabled=true,
     runtimeClassName=gvisor, and explicit dshm emptyDir sizeLimit.
  3. A live Jupyter kernel establishes both in-memory state (NumPy array +
     marker variable) and an ephemeral /tmp marker file before eviction.
  4. Cordoning the origin node (on Standard clusters with >=2 gVisor nodes) and
     submitting a policy/v1 Eviction is intercepted by veviction.podmigration.gke.io
     and drives a PodMigrationJob to Succeeded on a different gVisor node.
  5. Reconnecting to the SAME Jupyter kernel_id on the migrated Pod confirms
     identical PID, bit-identical in-memory state, and preserved /tmp marker.
  6. The consumed migration PodSnapshot (psmt-*) is automatically garbage-collected
     by gke-workspace-snapshot-addon once the migrated Pod is Ready.
"""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
import time
import uuid
from typing import Any

from verify_cpu_checkpoint_restore import (
    find_workspace_pod,
    get_container_env,
    get_json,
    invoke_in_pod,
    is_pod_ready,
    run_kubectl,
    wait_for_workspace_running,
)


def log(msg: str) -> None:
    ts = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    print(f"[{ts}] [verify-pod-migration] {msg}", file=sys.stderr, flush=True)


def wait_for_pod_migration_ready(
    context: str,
    namespace: str,
    name: str,
    expected_bucket: str,
    timeout_s: int,
) -> dict[str, Any]:
    log(f"Waiting for PodMigration {namespace}/{name} to reach Ready=True...")
    deadline = time.time() + timeout_s
    last_summary = ""
    while time.time() < deadline:
        res = run_kubectl(
            context,
            ["-n", namespace, "get", "podmigration", name, "-o", "json"],
            check=False,
        )
        if res.returncode == 0:
            pm = json.loads(res.stdout)
            conds = pm.get("status", {}).get("conditions", [])
            ready_cond = next(
                (c for c in conds if c.get("type") == "Ready"), None
            )
            storage_loc = pm.get("spec", {}).get("storage", {}).get("location", "")
            summary = (
                f"ready={ready_cond.get('status') if ready_cond else None}, "
                f"reason={ready_cond.get('reason') if ready_cond else None}, "
                f"storage={storage_loc!r}"
            )
            if summary != last_summary:
                log(f"PodMigration status: {summary}")
                last_summary = summary
            if ready_cond and ready_cond.get("status") == "True":
                expected_prefix = f"gs://{expected_bucket}/{namespace}/"
                if expected_bucket and not storage_loc.startswith(expected_prefix):
                    raise AssertionError(
                        f"Expected namespace-scoped storage location starting with "
                        f"{expected_prefix!r}, got {storage_loc!r}"
                    )
                log(
                    f"Verified PodMigration {namespace}/{name} is Ready=True "
                    f"(storage={storage_loc!r})."
                )
                return pm
        time.sleep(5)
    raise TimeoutError(
        f"Timed out after {timeout_s}s waiting for PodMigration {namespace}/{name} to be Ready=True."
    )


def verify_single_pod_snapshot_policy(
    context: str, namespace: str, workspace: str
) -> None:
    policies = get_json(
        context, ["-n", namespace, "get", "podsnapshotpolicies.podsnapshot.gke.io"]
    )
    names = [p["metadata"]["name"] for p in policies.get("items", [])]
    expected = "psp-kubeflow-pod-migration-manual"
    if expected not in names:
        raise AssertionError(
            f"Expected PodSnapshotPolicy {expected!r} in {namespace}, found: {names}"
        )
    legacy = f"ws-{workspace}-policy"
    if legacy in names:
        raise AssertionError(
            f"Legacy per-Workspace PodSnapshotPolicy {legacy!r} still exists alongside "
            f"{expected!r}: {names}"
        )
    log(f"Verified single managed PodSnapshotPolicy {expected!r} (policies={names}).")


def list_schedulable_gvisor_nodes(context: str) -> list[str]:
    nodes = get_json(
        context,
        ["get", "nodes", "-l", "sandbox.gke.io/runtime=gvisor"],
    )
    out: list[str] = []
    for node in nodes.get("items", []):
        if node.get("spec", {}).get("unschedulable"):
            continue
        conds = node.get("status", {}).get("conditions", [])
        if any(c.get("type") == "Ready" and c.get("status") == "True" for c in conds):
            out.append(node["metadata"]["name"])
    return out


def list_pmj_names(context: str, namespace: str) -> set[str]:
    res = run_kubectl(
        context,
        ["-n", namespace, "get", "podmigrationjobs.podmigration.gke.io", "-o", "json"],
        check=False,
    )
    if res.returncode != 0:
        return set()
    data = json.loads(res.stdout)
    return {item["metadata"]["name"] for item in data.get("items", [])}


def submit_pod_eviction(
    context: str, namespace: str, pod_name: str
) -> subprocess.CompletedProcess[str]:
    eviction_body = json.dumps(
        {
            "apiVersion": "policy/v1",
            "kind": "Eviction",
            "metadata": {
                "name": pod_name,
                "namespace": namespace,
            },
        }
    )
    cmd = [
        "kubectl",
        f"--context={context}",
        "create",
        "--raw",
        f"/api/v1/namespaces/{namespace}/pods/{pod_name}/eviction",
        "-f",
        "-",
    ]
    log(f"Submitting policy/v1 Eviction for Pod {namespace}/{pod_name}...")
    res = subprocess.run(cmd, input=eviction_body, capture_output=True, text=True)
    log(
        f"Eviction API response (rc={res.returncode}): "
        f"{(res.stdout + res.stderr).strip()}"
    )
    return res


def wait_for_pmj_succeeded(
    context: str,
    namespace: str,
    pod_name: str,
    existing_pmjs: set[str],
    timeout_s: int,
) -> dict[str, Any]:
    log(
        f"Waiting for PodMigrationJob for Pod {namespace}/{pod_name} to reach Succeeded..."
    )
    deadline = time.time() + timeout_s
    last_summary = ""
    while time.time() < deadline:
        data = get_json(
            context,
            ["-n", namespace, "get", "podmigrationjobs.podmigration.gke.io"],
        )
        candidates = [
            item
            for item in data.get("items", [])
            if item["metadata"]["name"] not in existing_pmjs
        ]
        # Prefer jobs referencing our pod name if multiple exist
        matching = [
            item
            for item in candidates
            if item.get("spec", {}).get("podName") == pod_name
            or pod_name in item["metadata"]["name"]
        ]
        if not matching:
            matching = candidates

        if matching:
            matching.sort(
                key=lambda i: i["metadata"].get("creationTimestamp", ""), reverse=True
            )
            pmj = matching[0]
            name = pmj["metadata"]["name"]
            status = pmj.get("status", {})
            phase = status.get("phase", "")
            snap_ref = status.get("snapshotRef", "")
            origin = status.get("originNodeName", "")
            summary = (
                f"pmj={name}, phase={phase!r}, originNode={origin!r}, "
                f"snapshotRef={snap_ref!r}"
            )
            if summary != last_summary:
                log(f"PodMigrationJob progress: {summary}")
                last_summary = summary
            if phase == "Succeeded":
                log(f"PodMigrationJob {namespace}/{name} reached Succeeded!")
                return pmj
            if phase in ("Failed", "Cancelled"):
                raise AssertionError(
                    f"PodMigrationJob {namespace}/{name} ended in phase {phase!r}: "
                    f"{json.dumps(status)}"
                )
        time.sleep(3)
    raise TimeoutError(
        f"Timed out after {timeout_s}s waiting for PodMigrationJob to reach Succeeded."
    )


def wait_for_replacement_pod_ready(
    context: str,
    namespace: str,
    workspace: str,
    origin_uid: str,
    timeout_s: int,
) -> dict[str, Any]:
    log(
        f"Waiting for replacement Pod for Workspace {namespace}/{workspace} "
        f"(uid != {origin_uid}) to be Running & Ready..."
    )
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        pod = find_workspace_pod(context, namespace, workspace)
        if (
            pod is not None
            and pod["metadata"].get("uid") != origin_uid
            and is_pod_ready(pod)
        ):
            ws = get_json(context, ["-n", namespace, "get", "workspace", workspace])
            if ws.get("status", {}).get("state") == "Running":
                log(
                    f"Replacement Pod {pod['metadata']['name']} "
                    f"(uid={pod['metadata']['uid']}, node={pod['spec'].get('nodeName')}) "
                    f"is Ready and Workspace is Running."
                )
                return pod
        time.sleep(3)
    raise TimeoutError(
        f"Timed out after {timeout_s}s waiting for replacement Pod to be Ready."
    )


def wait_for_snapshot_gc(
    context: str, namespace: str, snapshot_name: str, timeout_s: int = 120
) -> None:
    if not snapshot_name:
        log("No snapshotRef recorded on PodMigrationJob; skipping snapshot GC check.")
        return
    log(
        f"Waiting for consumed migration PodSnapshot {namespace}/{snapshot_name} "
        f"to be auto-GC'd..."
    )
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        res = run_kubectl(
            context,
            ["-n", namespace, "get", "podsnapshot.podsnapshot.gke.io", snapshot_name],
            check=False,
        )
        if res.returncode != 0 and "NotFound" in res.stderr:
            log(f"Verified consumed migration PodSnapshot '{snapshot_name}' was auto-GC'd.")
            return
        time.sleep(3)
    raise AssertionError(
        f"Consumed migration PodSnapshot {namespace}/{snapshot_name} was not "
        f"garbage-collected within {timeout_s}s."
    )


def dump_diagnostics(context: str, namespace: str, workspace: str) -> None:
    log("=== Collecting Pod Migration failure diagnostics ===")
    for label, args in [
        ("Nodes", ["get", "nodes", "-o", "wide"]),
        ("Workspace", ["-n", namespace, "describe", "workspace", workspace]),
        ("Pods", ["-n", namespace, "get", "pods", "-o", "wide"]),
        ("PodMigrations", ["-n", namespace, "get", "podmigrations.podmigration.gke.io", "-o", "yaml"]),
        ("PodMigrationJobs", ["-n", namespace, "get", "podmigrationjobs.podmigration.gke.io", "-o", "yaml"]),
        ("PodSnapshots", ["-n", namespace, "get", "podsnapshots.podsnapshot.gke.io", "-o", "wide"]),
        ("PodSnapshotPolicies", ["-n", namespace, "get", "podsnapshotpolicies.podsnapshot.gke.io", "-o", "wide"]),
        (
            "Pod Migration Controller Logs",
            [
                "-n",
                "pod-migration-system",
                "logs",
                "-l",
                "app=pod-migration-controller",
                "--tail=120",
            ],
        ),
        (
            "Snapshot Addon Logs",
            [
                "-n",
                "kubeflow-workspaces",
                "logs",
                "-l",
                "app=gke-workspace-snapshot-addon",
                "--tail=120",
            ],
        ),
    ]:
        res = run_kubectl(context, args, check=False)
        log(f"--- {label} ---\n{res.stdout}{res.stderr}")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--context", required=True, help="kubectl context name")
    parser.add_argument("--namespace", required=True, help="tenant namespace")
    parser.add_argument("--workspace", required=True, help="Workspace name")
    parser.add_argument(
        "--snapshot-bucket",
        default="",
        help="Expected SNAPSHOT_GCS_BUCKET for namespace-scoped storage check",
    )
    parser.add_argument(
        "--cluster-mode",
        choices=["standard", "autopilot"],
        default="standard",
        help="Cluster mode (cross-node cordon check is enforced on standard clusters)",
    )
    parser.add_argument(
        "--timeout-seconds",
        type=int,
        default=600,
        help="Timeout for each wait phase",
    )
    args = parser.parse_args()

    cordoned_node: str | None = None
    try:
        # 1. Verify PodMigration CR and single managed PodSnapshotPolicy
        wait_for_pod_migration_ready(
            args.context,
            args.namespace,
            "kubeflow-pod-migration",
            args.snapshot_bucket,
            args.timeout_seconds,
        )
        verify_single_pod_snapshot_policy(args.context, args.namespace, args.workspace)

        # 2. Verify Workspace Pod has pod-migration label, gVisor, and dshm sizeLimit
        pod = wait_for_workspace_running(
            args.context, args.namespace, args.workspace, args.timeout_seconds
        )
        pod_name = pod["metadata"]["name"]
        origin_uid = pod["metadata"]["uid"]
        origin_node = pod.get("spec", {}).get("nodeName", "")
        pod_labels = pod.get("metadata", {}).get("labels", {})

        if pod_labels.get("pod-migration.gke.io/enabled") != "true":
            raise AssertionError(
                f"Expected Pod {pod_name} to have label "
                f"pod-migration.gke.io/enabled='true', got {pod_labels!r}"
            )
        if pod.get("spec", {}).get("runtimeClassName") != "gvisor":
            raise AssertionError(
                f"Expected Pod {pod_name} runtimeClassName='gvisor', "
                f"got {pod.get('spec', {}).get('runtimeClassName')!r}"
            )
        dshm_vol = next(
            (v for v in pod.get("spec", {}).get("volumes", []) if v.get("name") == "dshm"),
            None,
        )
        dshm_limit = (dshm_vol or {}).get("emptyDir", {}).get("sizeLimit", "")
        if not dshm_limit:
            raise AssertionError(
                f"Expected Pod {pod_name} volume 'dshm' to specify emptyDir.sizeLimit "
                f"for cross-node gVisor restore, got {dshm_vol!r}"
            )
        log(
            f"Verified Pod {pod_name} (uid={origin_uid}, node={origin_node}, "
            f"dshm.sizeLimit={dshm_limit}, pod-migration.gke.io/enabled=true)."
        )

        # 3. Establish ephemeral /tmp marker and live Jupyter kernel in-memory state
        nb_prefix = get_container_env(pod, "NB_PREFIX") or ""
        marker_value = f"pm-e2e-{uuid.uuid4().hex}"
        marker_path = "/tmp/pod-migration-e2e-marker"
        pre_code = (
            "import hashlib, os, numpy as np\n"
            f"MIGRATION_MARKER = {marker_value!r}\n"
            f"MARKER_PATH = {marker_path!r}\n"
            "with open(MARKER_PATH, 'w', encoding='utf-8') as f:\n"
            "    f.write(MIGRATION_MARKER)\n"
            "rng = np.random.default_rng(42)\n"
            "MIGRATION_ARR = rng.standard_normal((256, 256), dtype=np.float64)\n"
            "MIGRATION_SHA = hashlib.sha256(MIGRATION_ARR.tobytes()).hexdigest()\n"
            "print(f'PM_PRE_OK pid={os.getpid()} sha={MIGRATION_SHA}')\n"
        )
        pre_res = invoke_in_pod(
            args.context,
            args.namespace,
            pod_name,
            "migration_pre",
            {
                "nb_prefix": nb_prefix,
                "remote_nb_name": "pod_migration_e2e.ipynb",
                "code": pre_code,
            },
        )
        kernel_id = pre_res["kernel_id"]
        pre_out = pre_res.get("stdout", "")
        m = re.search(r"PM_PRE_OK pid=(\d+) sha=([0-9a-f]+)", pre_out)
        if not m:
            raise AssertionError(f"Unexpected pre-migration output: {pre_out!r}")
        origin_pid, origin_sha = m.group(1), m.group(2)
        log(
            f"Established pre-migration state: kernel_id={kernel_id}, "
            f"pid={origin_pid}, sha={origin_sha[:12]}..., marker={marker_path}."
        )

        # 4. Cordon origin node (on Standard with >=2 gVisor nodes) to force cross-node restore
        expect_cross_node = False
        if args.cluster_mode == "standard":
            gvisor_nodes = list_schedulable_gvisor_nodes(args.context)
            log(f"Schedulable gVisor nodes before migration: {gvisor_nodes}")
            if len(gvisor_nodes) < 2:
                raise AssertionError(
                    f"Cross-node Pod Migration E2E requires at least 2 Ready gVisor "
                    f"nodes in standard mode, found {len(gvisor_nodes)}: {gvisor_nodes}"
                )
            if origin_node in gvisor_nodes:
                log(f"Cordoning origin node '{origin_node}' to force cross-node restore...")
                run_kubectl(args.context, ["cordon", origin_node])
                cordoned_node = origin_node
                expect_cross_node = True

        # 5. Trigger Eviction and wait for PodMigrationJob -> Succeeded
        existing_pmjs = list_pmj_names(args.context, args.namespace)
        submit_pod_eviction(args.context, args.namespace, pod_name)

        pmj = wait_for_pmj_succeeded(
            args.context,
            args.namespace,
            pod_name,
            existing_pmjs,
            args.timeout_seconds,
        )
        pmj_status = pmj.get("status", {})
        snapshot_ref = pmj_status.get("snapshotRef", "")
        if pmj_status.get("originNodeName") and pmj_status["originNodeName"] != origin_node:
            raise AssertionError(
                f"PodMigrationJob originNodeName={pmj_status['originNodeName']!r} "
                f"does not match origin node {origin_node!r}"
            )

        # 6. Wait for migrated replacement Pod to be Ready and verify cross-node placement
        restored_pod = wait_for_replacement_pod_ready(
            args.context,
            args.namespace,
            args.workspace,
            origin_uid,
            args.timeout_seconds,
        )
        restored_pod_name = restored_pod["metadata"]["name"]
        restored_node = restored_pod.get("spec", {}).get("nodeName", "")
        if expect_cross_node and restored_node == origin_node:
            raise AssertionError(
                f"Expected cross-node migration away from {origin_node!r}, "
                f"but replacement Pod {restored_pod_name} landed on the same node."
            )
        if restored_pod.get("spec", {}).get("runtimeClassName") != "gvisor":
            raise AssertionError(
                f"Expected migrated Pod {restored_pod_name} runtimeClassName='gvisor', "
                f"got {restored_pod.get('spec', {}).get('runtimeClassName')!r}"
            )
        log(
            f"Verified migrated Pod {restored_pod_name} on node '{restored_node}' "
            f"(origin node was '{origin_node}')."
        )

        # 7. Reconnect to the SAME kernel_id and verify PID, memory, and /tmp marker
        post_code = (
            "import hashlib, os\n"
            f"assert str(os.getpid()) == {origin_pid!r}, f'PID mismatch: {{os.getpid()}}'\n"
            f"assert MIGRATION_MARKER == {marker_value!r}, 'MIGRATION_MARKER mismatch'\n"
            "actual_sha = hashlib.sha256(MIGRATION_ARR.tobytes()).hexdigest()\n"
            f"assert actual_sha == {origin_sha!r}, f'Array SHA mismatch: {{actual_sha}}'\n"
            f"with open({marker_path!r}, 'r', encoding='utf-8') as f:\n"
            "    disk_marker = f.read()\n"
            f"assert disk_marker == {marker_value!r}, f'/tmp marker mismatch: {{disk_marker!r}}'\n"
            "print(f'PM_POST_OK pid={os.getpid()} sha={actual_sha}')\n"
        )
        post_res = invoke_in_pod(
            args.context,
            args.namespace,
            restored_pod_name,
            "migration_post",
            {
                "nb_prefix": nb_prefix,
                "kernel_id": kernel_id,
                "code": post_code,
            },
        )
        post_out = post_res.get("stdout", "")
        if f"PM_POST_OK pid={origin_pid} sha={origin_sha}" not in post_out:
            raise AssertionError(
                f"Post-migration verification did not print expected marker: {post_out!r}"
            )
        log(
            f"Verified live kernel PID={origin_pid}, in-memory NumPy array, and "
            f"ephemeral {marker_path} all survived cross-node migration!"
        )

        # 8. Verify consumed migration PodSnapshot (psmt-*) is auto-GC'd
        wait_for_snapshot_gc(args.context, args.namespace, snapshot_ref)

        log("ALL Pod Migration E2E checks PASSED!")
        return 0
    except Exception:
        dump_diagnostics(args.context, args.namespace, args.workspace)
        raise
    finally:
        if cordoned_node:
            log(f"Uncordoning node '{cordoned_node}'...")
            run_kubectl(args.context, ["uncordon", cordoned_node], check=False)


if __name__ == "__main__":
    sys.exit(main())

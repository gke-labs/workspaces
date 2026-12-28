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

"""End-to-end verifier for cpu_checkpoint_restore_example.ipynb with GKE PodSnapshot.

Uses only the Python standard library (zero pip dependencies) to:
  1. Wait for a jupyterlab-resumable Workspace and its gVisor Pod to be Running & Ready.
  2. Talk to the Workspace Pod's JupyterLab HTTP/WebSocket server on 127.0.0.1:8888
     (via a short-lived `kubectl exec` client that exits before pause; the Python
     kernel itself is spawned and owned by `jupyter-lab` inside the checkpointed
     init process tree, and `kubectl exec` avoids gVisor's `kubectl port-forward`
     netstack limitation).
  3. Upload cpu_checkpoint_restore_example.ipynb via Jupyter Contents API, verify
     Workload Identity GCS access to $GCS_BUCKET, and execute Step 1 and Step 2
     cells directly from the .ipynb file.
  4. Pause the Workspace, wait for status.state == Paused, verify a Ready
     PodSnapshot was created and the Pod terminated.
  5. Hold in Paused state, then Resume the Workspace and verify the restored
     Pod carries podsnapshot.gke.io/ps-name and runtimeClassName == gvisor.
  6. Reconnect to the SAME Jupyter kernel_id and execute ONLY Step 3 from the
     .ipynb file, asserting all 6 [PASS] checks, matching PID, and zero [FAIL].
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import http.cookiejar
import json
import os
import re
import socket
import struct
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from typing import Any


def log(msg: str) -> None:
    ts = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    print(f"[{ts}] [verify-podsnapshot] {msg}", file=sys.stderr, flush=True)


# ------------------------------------------------------------------------------
# Minimal stdlib-only WebSocket + JupyterLab HTTP/WS client (runs inside Pod)
# ------------------------------------------------------------------------------
class SimpleWebSocket:
    """Minimal RFC 6455 WebSocket client using Python stdlib only."""

    def __init__(
        self,
        host: str,
        port: int,
        path: str,
        cookies: str = "",
        timeout: float = 120.0,
    ) -> None:
        self._sock = socket.create_connection((host, port), timeout=timeout)
        self._sock.settimeout(timeout)
        self._buf = bytearray()

        key = base64.b64encode(os.urandom(16)).decode("ascii")
        headers = [
            f"GET {path} HTTP/1.1",
            f"Host: {host}:{port}",
            "Upgrade: websocket",
            "Connection: Upgrade",
            f"Sec-WebSocket-Key: {key}",
            "Sec-WebSocket-Version: 13",
            f"Origin: http://{host}:{port}",
        ]
        if cookies:
            headers.append(f"Cookie: {cookies}")
        request = ("\r\n".join(headers) + "\r\n\r\n").encode("ascii")
        self._sock.sendall(request)

        while b"\r\n\r\n" not in self._buf:
            chunk = self._sock.recv(4096)
            if not chunk:
                raise ConnectionError("WebSocket closed during HTTP handshake")
            self._buf.extend(chunk)

        sep = self._buf.index(b"\r\n\r\n")
        header_bytes = bytes(self._buf[:sep])
        del self._buf[: sep + 4]

        status_line = header_bytes.split(b"\r\n", 1)[0].decode("ascii", errors="replace")
        if "101" not in status_line:
            raise ConnectionError(
                f"WebSocket handshake failed: {status_line}\n"
                f"{header_bytes.decode('ascii', errors='replace')}"
            )

        expected_accept = base64.b64encode(
            hashlib.sha1(
                (key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").encode()
            ).digest()
        ).decode("ascii")
        if expected_accept.encode("ascii") not in header_bytes:
            raise ConnectionError("WebSocket Sec-WebSocket-Accept mismatch")

    def _read_exact(self, n: int) -> bytes:
        while len(self._buf) < n:
            chunk = self._sock.recv(max(4096, n - len(self._buf)))
            if not chunk:
                raise ConnectionError("Unexpected EOF on WebSocket")
            self._buf.extend(chunk)
        out = bytes(self._buf[:n])
        del self._buf[:n]
        return out

    def _send_frame(self, opcode: int, payload: bytes) -> None:
        header = bytearray()
        header.append(0x80 | opcode)  # FIN=1
        length = len(payload)
        if length < 126:
            header.append(0x80 | length)  # MASK=1
        elif length < 65536:
            header.append(0x80 | 126)
            header.extend(struct.pack("!H", length))
        else:
            header.append(0x80 | 127)
            header.extend(struct.pack("!Q", length))
        mask = os.urandom(4)
        header.extend(mask)
        masked = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
        self._sock.sendall(bytes(header) + masked)

    def send_text(self, text: str) -> None:
        self._send_frame(0x1, text.encode("utf-8"))

    def recv_text(self) -> str:
        fragments: list[bytes] = []
        msg_opcode: int | None = None
        while True:
            b1, b2 = self._read_exact(2)
            fin = (b1 & 0x80) != 0
            opcode = b1 & 0x0F
            masked = (b2 & 0x80) != 0
            length = b2 & 0x7F
            if length == 126:
                length = struct.unpack("!H", self._read_exact(2))[0]
            elif length == 127:
                length = struct.unpack("!Q", self._read_exact(8))[0]
            mask = self._read_exact(4) if masked else b""
            payload = self._read_exact(length)
            if masked:
                payload = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))

            if opcode == 0x8:  # Close
                self._send_frame(0x8, b"")
                raise ConnectionError("WebSocket closed by server")
            if opcode == 0x9:  # Ping -> Pong
                self._send_frame(0xA, payload)
                continue
            if opcode == 0xA:  # Pong
                continue

            if opcode != 0x0:
                msg_opcode = opcode
            fragments.append(payload)
            if fin:
                data = b"".join(fragments)
                if msg_opcode == 0x1:
                    return data.decode("utf-8")
                fragments.clear()
                msg_opcode = None

    def close(self) -> None:
        try:
            self._send_frame(0x8, b"")
        except OSError:
            pass
        try:
            self._sock.close()
        except OSError:
            pass


class JupyterClient:
    """Minimal Jupyter Server REST + Kernel WebSocket client."""

    def __init__(self, port: int, nb_prefix: str) -> None:
        self.host = "127.0.0.1"
        self.port = port
        self.prefix = nb_prefix.rstrip("/")
        self.base_url = f"http://{self.host}:{self.port}{self.prefix}"
        self.cj = http.cookiejar.CookieJar()
        self.opener = urllib.request.build_opener(
            urllib.request.ProxyHandler({}),
            urllib.request.HTTPCookieProcessor(self.cj),
        )
        self.session_id = uuid.uuid4().hex

    def _xsrf_token(self) -> str | None:
        for cookie in self.cj:
            if cookie.name == "_xsrf":
                return cookie.value
        return None

    def _cookie_header(self) -> str:
        return "; ".join(f"{c.name}={c.value}" for c in self.cj)

    def request(
        self, method: str, path: str, body: dict[str, Any] | None = None
    ) -> dict[str, Any] | list[Any]:
        url = f"{self.base_url}{path}"
        data = json.dumps(body).encode("utf-8") if body is not None else None
        headers = {"Accept": "application/json"}
        if data is not None:
            headers["Content-Type"] = "application/json"
        xsrf = self._xsrf_token()
        if xsrf:
            headers["X-XSRFToken"] = xsrf
        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with self.opener.open(req, timeout=30) as resp:
                raw = resp.read().decode("utf-8")
                return json.loads(raw) if raw else {}
        except urllib.error.HTTPError as e:
            err_body = e.read().decode("utf-8", errors="replace")
            raise RuntimeError(
                f"Jupyter HTTP {e.code} on {method} {url}: {err_body}"
            ) from e

    def wait_ready(self, timeout_s: int = 120) -> None:
        deadline = time.time() + timeout_s
        last_err: Exception | None = None
        while time.time() < deadline:
            try:
                self.request("GET", "/api/status")
                # /api/status does not set the _xsrf cookie; fetch /lab (or /)
                # so Tornado issues Set-Cookie: _xsrf=... for subsequent PUT/POST calls.
                for page in ("/lab", "/tree", "/"):
                    if self._xsrf_token():
                        break
                    try:
                        req = urllib.request.Request(
                            f"{self.base_url}{page}", method="GET"
                        )
                        with self.opener.open(req, timeout=30) as resp:
                            resp.read()
                    except Exception:
                        pass
                return
            except Exception as e:
                last_err = e
                time.sleep(2)
        raise TimeoutError(
            f"Jupyter server at {self.base_url} did not become ready: {last_err}"
        )

    def upload_notebook(self, remote_path: str, nb_dict: dict[str, Any]) -> None:
        encoded = urllib.parse.quote(remote_path.lstrip("/"))
        self.request(
            "PUT",
            f"/api/contents/{encoded}",
            body={
                "type": "notebook",
                "format": "json",
                "content": nb_dict,
            },
        )
        log(f"Uploaded notebook to JupyterLab at '{remote_path}'.")

    def create_session(self, notebook_path: str) -> str:
        resp = self.request(
            "POST",
            "/api/sessions",
            body={
                "path": notebook_path,
                "name": os.path.basename(notebook_path),
                "type": "notebook",
                "kernel": {"name": "python3"},
            },
        )
        assert isinstance(resp, dict)
        kernel_id = resp["kernel"]["id"]
        log(f"Created Jupyter session for '{notebook_path}' (kernel_id={kernel_id}).")
        return str(kernel_id)

    def list_kernels(self) -> list[dict[str, Any]]:
        resp = self.request("GET", "/api/kernels")
        assert isinstance(resp, list)
        return resp

    def execute_code(
        self, kernel_id: str, code: str, label: str, timeout_s: float = 180.0
    ) -> tuple[str, str]:
        ws_path = (
            f"{self.prefix}/api/kernels/{kernel_id}/channels"
            f"?session_id={self.session_id}"
        )
        ws = SimpleWebSocket(
            self.host,
            self.port,
            ws_path,
            cookies=self._cookie_header(),
            timeout=timeout_s,
        )
        try:
            msg_id = uuid.uuid4().hex
            req = {
                "header": {
                    "msg_id": msg_id,
                    "username": "e2e",
                    "session": self.session_id,
                    "msg_type": "execute_request",
                    "version": "5.3",
                },
                "parent_header": {},
                "metadata": {},
                "content": {
                    "code": code,
                    "silent": False,
                    "store_history": True,
                    "user_expressions": {},
                    "allow_stdin": False,
                    "stop_on_error": True,
                },
                "buffers": [],
                "channel": "shell",
            }
            log(f"Executing '{label}' on kernel {kernel_id}...")
            ws.send_text(json.dumps(req))

            stdout_parts: list[str] = []
            stderr_parts: list[str] = []
            got_reply = False
            got_idle = False
            reply_status = ""
            error_detail = ""
            deadline = time.time() + timeout_s

            while not (got_reply and got_idle):
                if time.time() > deadline:
                    raise TimeoutError(
                        f"Timed out executing '{label}' on kernel {kernel_id}"
                    )
                msg = json.loads(ws.recv_text())
                if msg.get("parent_header", {}).get("msg_id") != msg_id:
                    continue
                mtype = msg.get("msg_type", "")
                content = msg.get("content", {})
                if mtype == "stream":
                    if content.get("name") == "stderr":
                        stderr_parts.append(content.get("text", ""))
                    else:
                        stdout_parts.append(content.get("text", ""))
                elif mtype == "error":
                    ename = content.get("ename", "Error")
                    evalue = content.get("evalue", "")
                    tb = "\n".join(content.get("traceback", []))
                    error_detail = f"{ename}: {evalue}\n{tb}"
                elif mtype == "execute_reply":
                    got_reply = True
                    reply_status = content.get("status", "")
                    if reply_status != "ok" and not error_detail:
                        error_detail = (
                            f"{content.get('ename')}: {content.get('evalue')}"
                        )
                elif mtype == "status" and content.get("execution_state") == "idle":
                    got_idle = True

            stdout = "".join(stdout_parts)
            stderr = "".join(stderr_parts)
            if stdout.strip():
                log(f"--- {label} stdout ---\n{stdout.rstrip()}\n--- end {label} ---")
            if stderr.strip():
                log(f"--- {label} stderr ---\n{stderr.rstrip()}\n--- end {label} ---")

            if reply_status != "ok" or error_detail:
                raise RuntimeError(
                    f"Cell '{label}' failed (status={reply_status}): {error_detail}"
                )
            return stdout, stderr
        finally:
            ws.close()


def run_in_pod_phase(phase: str, payload: dict[str, Any]) -> dict[str, Any]:
    """Executes the pre-pause or post-restore Jupyter API calls inside the Pod."""
    nb_prefix = os.environ.get("NB_PREFIX", payload.get("nb_prefix", ""))
    client = JupyterClient(8888, nb_prefix)
    client.wait_ready(timeout_s=120)

    if phase == "pre":
        remote_nb_name = payload["remote_nb_name"]
        client.upload_notebook(remote_nb_name, payload["nb_dict"])
        kernel_id = client.create_session(remote_nb_name)

        gcs_out = ""
        gcs_bucket = payload.get("gcs_bucket", "")
        if gcs_bucket:
            gcs_check_code = (
                "import os\n"
                "from google.cloud import storage\n"
                "bucket_name = os.environ['GCS_BUCKET']\n"
                "client = storage.Client()\n"
                "blob = client.bucket(bucket_name).blob('e2e-check/hello.txt')\n"
                "blob.upload_from_string('ok-from-workspace')\n"
                "assert blob.download_as_text() == 'ok-from-workspace'\n"
                "blob.delete()\n"
                "print(f'GCS_WI_OK:{bucket_name}')\n"
            )
            gcs_out, _ = client.execute_code(
                kernel_id, gcs_check_code, "GCS Workload Identity Check"
            )

        step1_out, _ = client.execute_code(
            kernel_id, payload["step1_code"], "Notebook Step 1 (Environment)"
        )
        step2_out, _ = client.execute_code(
            kernel_id,
            payload["step2_code"],
            "Notebook Step 2 (Allocate In-Memory State)",
        )
        return {
            "kernel_id": kernel_id,
            "gcs_out": gcs_out,
            "step1_out": step1_out,
            "step2_out": step2_out,
        }

    if phase == "post":
        kernel_id = payload["kernel_id"]
        kernels = client.list_kernels()
        live_ids = [k.get("id") for k in kernels]
        if kernel_id not in live_ids:
            raise AssertionError(
                f"Original kernel_id {kernel_id!r} not found after restore! "
                f"Active kernels: {live_ids}"
            )
        log(f"Verified original kernel_id '{kernel_id}' is still alive after restore!")
        step3_out, _ = client.execute_code(
            kernel_id,
            payload["step3_code"],
            "Notebook Step 3 (Post-Restore Verification)",
        )
        return {
            "live_ids": live_ids,
            "step3_out": step3_out,
        }

    if phase == "migration_pre":
        remote_nb_name = payload.get("remote_nb_name", "pod_migration_e2e.ipynb")
        client.upload_notebook(
            remote_nb_name,
            {
                "cells": [],
                "metadata": {},
                "nbformat": 4,
                "nbformat_minor": 5,
            },
        )
        kernel_id = client.create_session(remote_nb_name)
        pre_out, _ = client.execute_code(
            kernel_id, payload["code"], "Pod Migration Pre-Eviction Setup"
        )
        return {
            "kernel_id": kernel_id,
            "stdout": pre_out,
        }

    if phase == "migration_post":
        kernel_id = payload["kernel_id"]
        kernels = client.list_kernels()
        live_ids = [k.get("id") for k in kernels]
        if kernel_id not in live_ids:
            raise AssertionError(
                f"Original kernel_id {kernel_id!r} not found after pod migration! "
                f"Active kernels: {live_ids}"
            )
        log(
            f"Verified original kernel_id '{kernel_id}' is still alive after migration!"
        )
        post_out, _ = client.execute_code(
            kernel_id, payload["code"], "Pod Migration Post-Restore Verification"
        )
        return {
            "live_ids": live_ids,
            "stdout": post_out,
        }

    raise ValueError(f"Unknown in-pod phase: {phase!r}")


# ------------------------------------------------------------------------------
# Host-side orchestration helpers (kubectl + assertions)
# ------------------------------------------------------------------------------
def run_kubectl(
    context: str,
    args: list[str],
    check: bool = True,
) -> subprocess.CompletedProcess[str]:
    cmd = ["kubectl", f"--context={context}", *args]
    res = subprocess.run(cmd, capture_output=True, text=True)
    if check and res.returncode != 0:
        raise RuntimeError(
            f"kubectl failed ({res.returncode}): {' '.join(cmd)}\n"
            f"stdout: {res.stdout}\nstderr: {res.stderr}"
        )
    return res


def get_json(context: str, args: list[str]) -> dict[str, Any]:
    res = run_kubectl(context, [*args, "-o", "json"])
    return json.loads(res.stdout)


def invoke_in_pod(
    context: str,
    namespace: str,
    pod_name: str,
    phase: str,
    payload: dict[str, Any],
) -> dict[str, Any]:
    """Runs this script inside the Workspace Pod via short-lived `kubectl exec`."""
    with open(os.path.abspath(__file__), "r", encoding="utf-8") as f:
        script_src = f.read()
    payload_b64 = base64.b64encode(json.dumps(payload).encode("utf-8")).decode("ascii")
    cmd = [
        "kubectl",
        f"--context={context}",
        "-n",
        namespace,
        "exec",
        "-i",
        f"pod/{pod_name}",
        "-c",
        "main",
        "--",
        "python3",
        "-",
        "--in-pod-phase",
        phase,
        "--payload-b64",
        payload_b64,
    ]
    log(f"Running in-pod Jupyter API client (phase={phase}) on {namespace}/{pod_name}...")
    res = subprocess.run(cmd, input=script_src, capture_output=True, text=True)
    if res.stderr:
        sys.stderr.write(res.stderr)
        sys.stderr.flush()
    if res.returncode != 0:
        raise RuntimeError(
            f"In-pod phase '{phase}' failed (exit {res.returncode}).\n"
            f"stdout: {res.stdout}"
        )
    return json.loads(res.stdout)


def find_workspace_pod(
    context: str, namespace: str, workspace: str
) -> dict[str, Any] | None:
    data = get_json(
        context,
        [
            "-n",
            namespace,
            "get",
            "pods",
            "-l",
            f"workspaces.kubeflow.org/workspace-name={workspace}",
        ],
    )
    items = [
        p
        for p in data.get("items", [])
        if not p.get("metadata", {}).get("deletionTimestamp")
    ]
    if not items:
        return None
    items.sort(key=lambda p: p["metadata"].get("creationTimestamp", ""), reverse=True)
    return items[0]


def is_pod_ready(pod: dict[str, Any]) -> bool:
    if pod.get("status", {}).get("phase") != "Running":
        return False
    for cond in pod.get("status", {}).get("conditions", []):
        if cond.get("type") == "Ready" and cond.get("status") == "True":
            return True
    return False


def wait_for_workspace_running(
    context: str, namespace: str, workspace: str, timeout_s: int
) -> dict[str, Any]:
    log(f"Waiting for Workspace {namespace}/{workspace} to reach Running + Ready Pod...")
    deadline = time.time() + timeout_s
    last_state = ""
    while time.time() < deadline:
        ws = get_json(context, ["-n", namespace, "get", "workspace", workspace])
        state = ws.get("status", {}).get("state", "")
        msg = ws.get("status", {}).get("stateMessage", "")
        if state != last_state:
            log(f"Workspace state: {state!r} ({msg})")
            last_state = state
        pod = find_workspace_pod(context, namespace, workspace)
        if state == "Running" and pod is not None and is_pod_ready(pod):
            pod_name = pod["metadata"]["name"]
            log(f"Workspace is Running and Pod {pod_name} is Ready.")
            return pod
        time.sleep(5)
    raise TimeoutError(
        f"Timed out after {timeout_s}s waiting for Workspace {namespace}/{workspace} to be Running+Ready."
    )


def wait_for_workspace_paused(
    context: str, namespace: str, workspace: str, timeout_s: int
) -> str:
    log(f"Waiting for Workspace {namespace}/{workspace} to checkpoint and reach Paused...")
    deadline = time.time() + timeout_s
    last_summary = ""
    while time.time() < deadline:
        ws = get_json(context, ["-n", namespace, "get", "workspace", workspace])
        state = ws.get("status", {}).get("state", "")
        anns = ws.get("metadata", {}).get("annotations", {})
        ckpt_state = anns.get("snapshot.workspaces.gke.io/checkpoint-state", "")
        last_ckpt = anns.get("snapshot.workspaces.gke.io/last-checkpoint-name", "")
        pod = find_workspace_pod(context, namespace, workspace)
        summary = (
            f"state={state!r}, checkpoint-state={ckpt_state!r}, "
            f"last-checkpoint={last_ckpt!r}, active_pod={pod['metadata']['name'] if pod else None}"
        )
        if summary != last_summary:
            log(f"Pause progress: {summary}")
            last_summary = summary
        if state == "Paused" and pod is None:
            if not last_ckpt:
                raise AssertionError(
                    "Workspace reached Paused, but annotation "
                    "'snapshot.workspaces.gke.io/last-checkpoint-name' is empty! "
                    "PodSnapshot checkpoint did not occur."
                )
            log(f"Workspace is Paused with snapshot '{last_ckpt}' and 0 active pods.")
            return last_ckpt
        time.sleep(5)
    raise TimeoutError(
        f"Timed out after {timeout_s}s waiting for Workspace {namespace}/{workspace} to reach Paused."
    )


def verify_pod_snapshot_ready(
    context: str, namespace: str, snapshot_name: str
) -> None:
    snap = get_json(context, ["-n", namespace, "get", "podsnapshot", snapshot_name])
    conditions = snap.get("status", {}).get("conditions", [])
    ready = any(
        c.get("type") == "Ready" and c.get("status") == "True" for c in conditions
    )
    if not ready:
        raise AssertionError(
            f"PodSnapshot {namespace}/{snapshot_name} is not Ready: {json.dumps(conditions)}"
        )
    log(f"Verified PodSnapshot {namespace}/{snapshot_name} has Ready=True.")


def get_container_env(pod: dict[str, Any], var_name: str) -> str | None:
    for container in pod.get("spec", {}).get("containers", []):
        for env in container.get("env", []):
            if env.get("name") == var_name:
                return env.get("value")
    return None


def load_notebook_cells(notebook_path: str) -> tuple[dict[str, Any], list[str]]:
    with open(notebook_path, "r", encoding="utf-8") as f:
        nb = json.load(f)
    code_cells = [
        "".join(c.get("source", []))
        for c in nb.get("cells", [])
        if c.get("cell_type") == "code"
    ]
    if len(code_cells) < 3:
        raise ValueError(
            f"Expected at least 3 code cells in {notebook_path}, found {len(code_cells)}"
        )
    return nb, code_cells


def dump_diagnostics(context: str, namespace: str, workspace: str) -> None:
    log("=== Collecting failure diagnostics ===")
    for label, args in [
        ("Workspace", ["-n", namespace, "describe", "workspace", workspace]),
        ("Pods", ["-n", namespace, "get", "pods", "-o", "wide"]),
        ("PodSnapshots", ["-n", namespace, "get", "podsnapshots", "-o", "wide"]),
        (
            "PodSnapshotPolicies",
            ["-n", namespace, "get", "podsnapshotpolicies", "-o", "wide"],
        ),
        (
            "Workspace Pod Logs",
            [
                "-n",
                namespace,
                "logs",
                "-l",
                f"workspaces.kubeflow.org/workspace-name={workspace}",
                "--tail=80",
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
                "--tail=100",
            ],
        ),
    ]:
        res = run_kubectl(context, args, check=False)
        log(f"--- {label} ---\n{res.stdout}{res.stderr}")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--context", help="kubectl context name")
    parser.add_argument("--namespace", help="tenant namespace")
    parser.add_argument("--workspace", help="Workspace name")
    parser.add_argument(
        "--notebook", help="Path to cpu_checkpoint_restore_example.ipynb"
    )
    parser.add_argument(
        "--gcs-bucket",
        default="",
        help="Expected GCS_BUCKET env var; if set, also verifies Workload Identity GCS access",
    )
    parser.add_argument(
        "--pause-hold-seconds",
        type=int,
        default=10,
        help="Seconds to stay paused before resuming (must exceed 5s for Step 3 check)",
    )
    parser.add_argument(
        "--timeout-seconds",
        type=int,
        default=600,
        help="Timeout for each wait phase (Running / Paused / Restored)",
    )
    # Internal flags used when invoked inside the Workspace Pod via `kubectl exec`
    parser.add_argument(
        "--in-pod-phase",
        choices=["pre", "post", "migration_pre", "migration_post"],
        default=None,
    )
    parser.add_argument("--payload-b64", default="")
    args = parser.parse_args()

    if args.in_pod_phase is not None:
        payload = json.loads(base64.b64decode(args.payload_b64).decode("utf-8"))
        result = run_in_pod_phase(args.in_pod_phase, payload)
        print(json.dumps(result), flush=True)
        return 0

    for req_arg in ("context", "namespace", "workspace", "notebook"):
        if not getattr(args, req_arg):
            parser.error(f"--{req_arg} is required")

    try:
        nb_dict, code_cells = load_notebook_cells(args.notebook)
        step1_code, step2_code, step3_code = code_cells[0], code_cells[1], code_cells[2]

        # 1. Wait for initial Workspace Pod to be Running & Ready
        pod = wait_for_workspace_running(
            args.context, args.namespace, args.workspace, args.timeout_seconds
        )
        pod_name = pod["metadata"]["name"]

        runtime_class = pod.get("spec", {}).get("runtimeClassName", "")
        if runtime_class != "gvisor":
            raise AssertionError(
                f"Expected Pod {pod_name} to have runtimeClassName='gvisor', "
                f"got {runtime_class!r}. Check gke-workspace-snapshot-addon webhook."
            )
        log(f"Verified Pod {pod_name} has runtimeClassName='gvisor'.")

        nb_prefix = get_container_env(pod, "NB_PREFIX") or ""
        log(f"Detected NB_PREFIX={nb_prefix!r} on Pod {pod_name}.")

        if args.gcs_bucket:
            pod_bucket = get_container_env(pod, "GCS_BUCKET") or ""
            if pod_bucket != args.gcs_bucket:
                raise AssertionError(
                    f"Expected GCS_BUCKET={args.gcs_bucket!r} on Pod {pod_name}, "
                    f"got {pod_bucket!r}."
                )
            log(f"Verified GCS_BUCKET={pod_bucket!r} injected into Pod {pod_name}.")

        # 2. Upload notebook, verify GCS WI, and run Steps 1 & 2 on jupyter-lab kernel
        pre_result = invoke_in_pod(
            args.context,
            args.namespace,
            pod_name,
            "pre",
            {
                "nb_prefix": nb_prefix,
                "remote_nb_name": os.path.basename(args.notebook),
                "nb_dict": nb_dict,
                "gcs_bucket": args.gcs_bucket,
                "step1_code": step1_code,
                "step2_code": step2_code,
            },
        )

        kernel_id = pre_result["kernel_id"]
        if args.gcs_bucket:
            gcs_out = pre_result.get("gcs_out", "")
            if f"GCS_WI_OK:{args.gcs_bucket}" not in gcs_out:
                raise AssertionError(
                    f"GCS Workload Identity check did not print expected marker: {gcs_out}"
                )
        step1_out = pre_result.get("step1_out", "")
        if "CPU environment verified" not in step1_out:
            raise AssertionError(
                f"Unexpected Step 1 output (missing verification line): {step1_out}"
            )
        step2_out = pre_result.get("step2_out", "")
        if "In-memory state established!" not in step2_out:
            raise AssertionError(
                f"Unexpected Step 2 output (missing established line): {step2_out}"
            )
        pid_match = re.search(r"pid\s*:\s*(\d+)", step2_out)
        if not pid_match:
            raise AssertionError(f"Could not parse PID from Step 2 output: {step2_out}")
        original_pid = pid_match.group(1)
        log(f"Captured original kernel PID={original_pid}, kernel_id={kernel_id}.")

        # 3. Pause the Workspace and verify GKE PodSnapshot creation
        log(f"Pausing Workspace {args.namespace}/{args.workspace}...")
        run_kubectl(
            args.context,
            [
                "-n",
                args.namespace,
                "patch",
                "workspace",
                args.workspace,
                "--type=merge",
                "-p",
                '{"spec":{"paused":true}}',
            ],
        )

        snapshot_name = wait_for_workspace_paused(
            args.context, args.namespace, args.workspace, args.timeout_seconds
        )
        verify_pod_snapshot_ready(args.context, args.namespace, snapshot_name)

        # Hold in Paused state so Step 3's `frozen_seconds > 5` assertion is guaranteed.
        log(f"Holding Workspace in Paused state for {args.pause_hold_seconds}s...")
        time.sleep(args.pause_hold_seconds)

        # 4. Resume the Workspace and verify restored Pod
        log(f"Resuming Workspace {args.namespace}/{args.workspace}...")
        run_kubectl(
            args.context,
            [
                "-n",
                args.namespace,
                "patch",
                "workspace",
                args.workspace,
                "--type=merge",
                "-p",
                '{"spec":{"paused":false}}',
            ],
        )

        restored_pod = wait_for_workspace_running(
            args.context, args.namespace, args.workspace, args.timeout_seconds
        )
        restored_pod_name = restored_pod["metadata"]["name"]
        restored_anns = restored_pod.get("metadata", {}).get("annotations", {})
        restored_ps = restored_anns.get("podsnapshot.gke.io/ps-name", "")
        if restored_ps != snapshot_name:
            raise AssertionError(
                f"Expected restored Pod {restored_pod_name} to carry annotation "
                f"podsnapshot.gke.io/ps-name={snapshot_name!r}, got {restored_ps!r}."
            )
        restored_rc = restored_pod.get("spec", {}).get("runtimeClassName", "")
        if restored_rc != "gvisor":
            raise AssertionError(
                f"Expected restored Pod {restored_pod_name} runtimeClassName='gvisor', "
                f"got {restored_rc!r}."
            )
        log(
            f"Verified restored Pod {restored_pod_name} restored from "
            f"PodSnapshot '{restored_ps}' with runtimeClassName='gvisor'."
        )

        # 5. Reconnect to the SAME kernel_id and run ONLY Step 3
        post_result = invoke_in_pod(
            args.context,
            args.namespace,
            restored_pod_name,
            "post",
            {
                "nb_prefix": nb_prefix,
                "kernel_id": kernel_id,
                "step3_code": step3_code,
            },
        )
        step3_out = post_result.get("step3_out", "")

        # 6. Assert all Step 3 verification checks passed
        if "[FAIL]" in step3_out:
            raise AssertionError(
                f"Step 3 reported one or more [FAIL] checks:\n{step3_out}"
            )
        if "Final Result: CPU checkpoint/restore PASSED" not in step3_out:
            raise AssertionError(f"Step 3 did not report PASSED:\n{step3_out}")
        for expected_check in (
            "same process",
            "array bit-identical",
            "numerical consistency",
            "in-memory variables preserved",
            "process was frozen during pause",
            "cpu compute operational",
        ):
            if not re.search(rf"\[PASS\]\s+{re.escape(expected_check)}", step3_out):
                raise AssertionError(
                    f"Missing [PASS] for check {expected_check!r} in Step 3 output:\n{step3_out}"
                )
        if f"pid {original_pid} matches original {original_pid}" not in step3_out:
            raise AssertionError(
                f"Expected PID {original_pid} continuity in Step 3 output:\n{step3_out}"
            )

        log("ALL 6 CPU checkpoint/restore verification checks PASSED with GKE PodSnapshot!")
        return 0
    except Exception:
        dump_diagnostics(args.context, args.namespace, args.workspace)
        raise


if __name__ == "__main__":
    sys.exit(main())

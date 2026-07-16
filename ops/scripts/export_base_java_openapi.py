from __future__ import annotations

import argparse
import json
import os
import pathlib
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request
from typing import Any


def find_java_home(explicit: str) -> pathlib.Path:
    candidates = [
        explicit,
        os.environ.get("JAVA_HOME", ""),
        r"D:\Environments\Java\Java21",
    ]
    for root in (r"C:\Program Files\Java", r"C:\Program Files\Microsoft", r"C:\Program Files\Eclipse Adoptium"):
        path = pathlib.Path(root)
        if path.exists():
            candidates.extend(str(item) for item in path.iterdir() if item.is_dir())
    executable = "java.exe" if os.name == "nt" else "java"
    for candidate in candidates:
        if not candidate:
            continue
        home = pathlib.Path(candidate)
        java = home / "bin" / executable
        if not java.exists():
            continue
        version = subprocess.run([str(java), "-version"], capture_output=True, text=True).stderr
        if 'version "21' in version or "openjdk 21" in version:
            return home
    raise RuntimeError("Java 21 JDK is required to export the Base Java OpenAPI contract")


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def get_json(url: str) -> dict[str, Any]:
    with urllib.request.urlopen(url, timeout=2) as response:
        return json.loads(response.read().decode("utf-8"))


def post_json(url: str, payload: dict[str, Any]) -> dict[str, Any]:
    request = urllib.request.Request(
        url,
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(request, timeout=3) as response:
        return json.loads(response.read().decode("utf-8"))


def export_spec(root: pathlib.Path, java_home: pathlib.Path, skip_build: bool) -> dict[str, Any]:
    project = root / "apps" / "base-java"
    env = os.environ.copy()
    env["JAVA_HOME"] = str(java_home)
    env["PATH"] = str(java_home / "bin") + os.pathsep + env.get("PATH", "")
    if not skip_build:
        mvn = shutil.which("mvn.cmd" if os.name == "nt" else "mvn", path=env["PATH"]) or shutil.which("mvn")
        if not mvn:
            raise RuntimeError("Maven is required to export the Base Java OpenAPI contract")
        subprocess.run([mvn, "-q", "-DskipTests", "package"], cwd=project, env=env, check=True)

    jars = sorted(
        (item for item in (project / "target").glob("aiwf-base-*.jar") if not item.name.startswith("original-")),
        key=lambda item: item.stat().st_mtime_ns,
        reverse=True,
    )
    if not jars:
        raise RuntimeError("Base Java executable jar is missing; run Maven package first")

    port = free_port()
    java = java_home / "bin" / ("java.exe" if os.name == "nt" else "java")
    with tempfile.TemporaryDirectory(prefix="aiwf-openapi-") as data_dir:
        command = [
            str(java),
            "-jar",
            str(jars[0]),
            f"--server.port={port}",
            "--spring.datasource.url=jdbc:h2:mem:openapi;MODE=MSSQLServer;DATABASE_TO_UPPER=false;DB_CLOSE_DELAY=-1",
        ]
        creationflags = subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0
        process = subprocess.Popen(
            command,
            cwd=project,
            env={
                **env,
                "AIWF_DATA_DIR": data_dir,
                "AIWF_RELEASE_VERSION": "openapi-export",
                "AIWF_CONTRACT_VERSION": "workflow.v1",
            },
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            creationflags=creationflags,
        )
        try:
            deadline = time.monotonic() + 45
            while time.monotonic() < deadline:
                if process.poll() is not None:
                    raise RuntimeError(f"Base Java stopped before OpenAPI export (exit {process.returncode})")
                try:
                    health = get_json(f"http://127.0.0.1:{port}/actuator/health")
                    details = (((health.get("components") or {}).get("runtimeRelease") or {}).get("details") or {})
                    if (
                        health.get("status") == "UP"
                        and details.get("release_version") == "openapi-export"
                        and details.get("contract_version") == "workflow.v1"
                    ):
                        break
                except Exception:
                    time.sleep(0.25)
            else:
                raise RuntimeError("Base Java did not become healthy for OpenAPI export")
            created = post_json(f"http://127.0.0.1:{port}/api/v1/jobs/create?owner=openapi-export", {})
            job_id = str(created.get("job_id") or "")
            if not job_id or get_json(f"http://127.0.0.1:{port}/api/v1/jobs/{job_id}").get("job_id") != job_id:
                raise RuntimeError("Base Java embedded lifecycle store smoke test failed")
            spec = get_json(f"http://127.0.0.1:{port}/v3/api-docs")
        finally:
            process.terminate()
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=5)

    version = str(spec.get("openapi") or "")
    if not version.startswith("3.1"):
        raise ValueError(f"Base Java must export OpenAPI 3.1, got {version!r}")
    operation_ids = {
        str(operation.get("operationId") or "")
        for path_item in (spec.get("paths") or {}).values()
        for method, operation in path_item.items()
        if method in {"get", "post", "put", "delete", "patch"} and isinstance(operation, dict)
    }
    required = {"createLifecycleJob", "getLifecycleJob", "startLifecycleStep", "completeLifecycleStep", "registerLifecycleArtifact"}
    missing = sorted(required - operation_ids)
    if missing:
        raise ValueError("Base Java lifecycle operations missing: " + ", ".join(missing))
    spec.pop("servers", None)
    return spec


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", default=str(pathlib.Path(__file__).resolve().parents[2]))
    parser.add_argument("--java-home", default="")
    parser.add_argument("--skip-build", action="store_true")
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    root = pathlib.Path(args.root).resolve()
    output = root / "contracts" / "base-java" / "openapi.v1.json"
    expected = json.dumps(export_spec(root, find_java_home(args.java_home), args.skip_build), ensure_ascii=False, indent=2, sort_keys=True) + "\n"
    current = output.read_text(encoding="utf-8") if output.exists() else ""
    if current == expected:
        return 0
    if args.check:
        print(f"stale server-generated OpenAPI: {output}", file=sys.stderr)
        return 1
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(expected, encoding="utf-8", newline="\n")
    print(f"generated: {output}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

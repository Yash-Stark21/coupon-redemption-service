from __future__ import annotations

import argparse
import os
import subprocess
import sys
import time
from pathlib import Path

import httpx
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent


def _wait_for_health(
    url: str,
    proc: subprocess.Popen[bytes] | None = None,
    timeout_seconds: float = 20.0,
) -> dict:
    deadline = time.monotonic() + timeout_seconds
    last_error: str | None = None
    while time.monotonic() < deadline:
        if proc is not None and proc.poll() is not None:
            raise RuntimeError(
                f"Instance at {url} (PID={proc.pid}) exited prematurely with code {proc.returncode}"
            )
        try:
            resp = httpx.get(f"{url}/health", timeout=2.0)
            if resp.status_code == 200:
                return resp.json()
            last_error = f"HTTP {resp.status_code}: {resp.text}"
        except Exception as exc:
            last_error = str(exc)
        time.sleep(0.25)
    raise RuntimeError(f"Instance at {url} did not become healthy within {timeout_seconds}s: {last_error}")


def _terminate_processes(processes: list[subprocess.Popen[bytes]]) -> None:
    for proc in processes:
        if proc.poll() is None:
            proc.terminate()
    for proc in processes:
        try:
            proc.wait(timeout=5.0)
        except subprocess.TimeoutExpired:
            proc.kill()


def main() -> int:
    load_dotenv(override=False)

    parser = argparse.ArgumentParser(
        description="Run two independent local FastAPI/uvicorn OS processes against the same local PostgreSQL database."
    )
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port1", type=int, default=8001)
    parser.add_argument("--port2", type=int, default=8002)
    args = parser.parse_args()

    instances = [
        ("app1", args.port1),
        ("app2", args.port2),
    ]

    processes: list[subprocess.Popen[bytes]] = []
    try:
        for instance_id, port in instances:
            env = os.environ.copy()
            env["INSTANCE_ID"] = instance_id
            proc = subprocess.Popen(
                [
                    sys.executable,
                    "-m",
                    "uvicorn",
                    "app.main:app",
                    "--host",
                    args.host,
                    "--port",
                    str(port),
                ],
                cwd=str(ROOT_DIR),
                env=env,
            )
            processes.append(proc)

        health_infos: list[tuple[str, dict]] = []
        for (_instance_id, port), proc in zip(instances, processes):
            base_url = f"http://{args.host}:{port}"
            health = _wait_for_health(base_url, proc=proc)
            health_infos.append((base_url, health))

        print("\n=== Two independent FastAPI processes are LIVE ===")
        for base_url, health in health_infos:
            print(
                f"  - {health['instance_id']}: {base_url} "
                f"(PID={health['pid']}, docs={base_url}/docs)"
            )
        print("Press Ctrl+C to stop both instances.\n")

        while True:
            for proc in processes:
                if proc.poll() is not None:
                    raise RuntimeError(f"Child process PID={proc.pid} exited unexpectedly with code {proc.returncode}")
            time.sleep(0.5)

    except KeyboardInterrupt:
        print("\nShutting down both FastAPI instances...")
        return 0
    except Exception as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1
    finally:
        _terminate_processes(processes)


if __name__ == "__main__":
    raise SystemExit(main())

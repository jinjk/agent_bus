#!/usr/bin/env python3
"""Manage the disposable Agent Bus integration stack, independently of development."""

import argparse
import fcntl
import json
import os
import shutil
import socket
import subprocess
import sys
import time
import urllib.request
from contextlib import ExitStack, contextmanager
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
STATE = ROOT / "build/test-stack"
ENV_FILE = STATE / ".env"
PROJECT = "agentbus-test"
COMPOSE = [
    "docker", "compose", "-p", PROJECT, "--env-file", str(ENV_FILE),
    "-f", str(ROOT / "deploy/docker-compose.yml"),
]
PORTS = ("POSTGRES", "MINIO", "MINIO_CONSOLE", "NATS", "NATS_MONITOR", "REGISTRY")


def configure():
    STATE.mkdir(mode=0o700, exist_ok=True)
    if not ENV_FILE.exists():
        subprocess.run(["node", ROOT / "deploy/init.mjs", "--test"], check=True)
        # Reserve distinct loopback ports together. The public URL must be
        # known before registry startup because the registry signs MinIO URLs.
        with ExitStack() as stack, ENV_FILE.open("a") as out:
            for service in PORTS:
                sock = stack.enter_context(socket.socket())
                sock.bind(("127.0.0.1", 0))
                port = sock.getsockname()[1]
                print(f"{service}_PORT={port}", file=out)
                if service == "MINIO":
                    print(f"S3_PUBLIC_ENDPOINT=http://127.0.0.1:{port}", file=out)
    return read_settings()


def read_settings():
    return dict(line.split("=", 1) for line in ENV_FILE.read_text().splitlines() if "=" in line)


def compose_env():
    # Shell values take precedence over --env-file in Compose. Do not inherit
    # development secrets, port overrides, profiles, or project selectors.
    settings = read_settings()
    return {key: value for key, value in os.environ.items()
            if key not in settings and not key.startswith("COMPOSE_")}


def compose(*args, **options):
    return subprocess.run([*COMPOSE, *args], check=True, env=compose_env(), **options)


def test_python():
    # Prefer an explicitly activated environment, then a checkout-local one.
    python = sys.executable
    if sys.prefix == sys.base_prefix:
        for candidate in (ROOT / ".venv/bin/python", ROOT / "build/test-venv/bin/python"):
            if candidate.is_file():
                python = str(candidate)
                break
    subprocess.run([python, "-I", "-c", "import pytest, pytest_asyncio, mcp, agentbus_harness, agentbus"], check=True)
    return python


def clean():
    compose("down", "--volumes")
    shutil.rmtree(STATE)


def seed(settings):
    result = compose("exec", "-T", "registryd", "/app/busctl", "seed-dev", stdout=subprocess.PIPE)
    tokens = json.loads(result.stdout)
    if set(tokens) != {"manager-1", "planner-1", "planner-2", "reviewer-1"} or not all(tokens.values()):
        raise RuntimeError("Incomplete demo credentials")
    counts = compose(
        "exec", "-T", "postgres", "psql", "-U", "agentbus", "-d", "agentbus", "-Atc",
        "SELECT (SELECT count(*) FROM project_members), (SELECT count(*) FROM tasks), "
        "(SELECT count(*) FROM messages), (SELECT count(*) FROM task_md_files)",
        stdout=subprocess.PIPE, text=True,
    )
    if counts.stdout.strip() != "4|0|0|0":
        raise RuntimeError(f"Unexpected worker, task, message and file counts: {counts.stdout.strip()}")

    # The registry provisions consumers asynchronously after membership changes.
    monitor = f"http://127.0.0.1:{settings['NATS_MONITOR_PORT']}/jsz?accounts=true&streams=true"
    http = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        with http.open(monitor, timeout=3) as response:
            accounts = json.load(response).get("account_details", [])
        streams = {s["name"]: s["state"] for a in accounts for s in a.get("stream_detail", [])}
        if (streams.get("ROLE_QUEUES", {}).get("consumer_count") == 3
                and "TASK_QUEUES" in streams and not any(s["messages"] for s in streams.values())):
            break
        time.sleep(0.5)
    else:
        raise RuntimeError("Timed out waiting for clean JetStream queues and three role consumers")

    with (STATE / "dev-credentials.json").open("xb") as out:
        os.fchmod(out.fileno(), 0o600)
        out.write(result.stdout)
    print(f"Ready at http://127.0.0.1:{settings['REGISTRY_PORT']} with four workers and zero tasks.", flush=True)


@contextmanager
def locked_stack():
    if STATE.parent.is_symlink() or STATE.is_symlink() or ENV_FILE.is_symlink():
        raise RuntimeError("Refusing to manage a symlinked test directory or environment file")
    STATE.parent.mkdir(exist_ok=True)
    with (STATE.parent / "test-stack.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise RuntimeError("Another integration stack command is running") from None
        if STATE.exists() and not ENV_FILE.is_file() and any(STATE.iterdir()):
            raise RuntimeError(f"Refusing to remove an unrecognized directory: {STATE}")
        yield


@contextmanager
def fresh_stack(*, keep=False):
    """Hold the lock from the initial reset through the end of the test session."""
    with locked_stack():
        # Regenerate configuration even if a previous run left a partial .env.
        # Compose identifies old containers and volumes by project name.
        if STATE.exists():
            shutil.rmtree(STATE)
        settings = configure()
        compose("down", "--volumes")
        try:
            compose("build", "registryd")
            compose("up", "-d", "--no-build", "--wait", "--wait-timeout", "120", "registryd")
            seed(settings)
            yield
        except Exception:
            subprocess.run([*COMPOSE, "logs", "--tail", "30", "--no-color"],
                           env=compose_env(), check=False)
            raise
        finally:
            if not keep:
                clean()


def run(action):
    if action == "test":
        # The session fixture owns the stack for both this command and direct pytest.
        env = dict(os.environ, AGENTBUS_INTEGRATION="1", AGENTBUS_OUTAGE_TEST="1")
        subprocess.run([test_python(), "-m", "pytest", "-q", "tests/integration"],
                       cwd=ROOT, env=env, check=True)
    elif action == "reset":
        with fresh_stack(keep=True):
            pass
    elif action == "clean":
        with locked_stack():
            configure()
            clean()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["reset", "test", "clean"],
                        help="reset and seed, run fresh tests with teardown, or remove test data")
    try:
        run(parser.parse_args().action)
    except subprocess.CalledProcessError as error:
        sys.exit(error.returncode)
    except (RuntimeError, OSError) as error:
        sys.exit(str(error))

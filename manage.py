import json
import os
import secrets
import subprocess
import sys
import time
import urllib.request as web
from pathlib import Path

from download import models
from seed import generate

WORK = Path(".work")


def env(path=".env"):
    return dict(
        line.strip().split("=", 1)
        for line in Path(path).read_text(encoding="utf-8-sig").splitlines()
        if "=" in line and not line.lstrip().startswith("#")
    )


def cmd(*args, capture=False):
    r = subprocess.run(args, check=True, stdout=subprocess.PIPE if capture else None)
    if capture:
        return r.stdout.decode("utf8").strip()


def dc(*args, **kw):
    return cmd("docker", "compose", *args, **kw)


def request(port, path, data=None, token="", method=None, headers=None, raw=False, timeout=120):
    headers = dict(headers or {})
    if token:
        headers["Authorization"] = "Bearer " + token
    if data is not None:
        headers["Content-Type"] = "application/json"
        data = json.dumps(data).encode()
    req = web.Request(f"http://127.0.0.1:{port}" + path, data, headers, method=method)
    with web.urlopen(req, timeout=timeout) as r:
        value = r.read().decode()
        return value if raw else json.loads(value)


def wait(fn, seconds=240):
    end = time.monotonic() + seconds
    while True:
        try:
            if value := fn():
                return value
        except (OSError, ValueError, KeyError) as err:
            if time.monotonic() > end:
                raise RuntimeError(type(err).__name__) from None
        if time.monotonic() > end:
            raise TimeoutError("Service not ready")
        time.sleep(3)


def init():
    mask = os.umask(0o077) if os.name != "nt" else None
    WORK.mkdir(exist_ok=True)
    WORK.chmod(0o700)
    path = Path(".env")
    current = env() if path.exists() else {}
    prefix = {"LF_PUBLIC": "pk-lf-", "LF_PRIVATE": "sk-lf-"}
    for name in env(".env.example"):
        if name.startswith("LLM_") or current.get(name):
            continue
        base = (
            "sk-"
            if name in ("AGENT_KEY", "KNOW_KEY", "RESEARCH_KEY", "PIPE_KEY", "LITELLM_MASTER_KEY")
            else ""
        )
        current[name] = prefix.get(name, base) + secrets.token_hex(32)
    path.write_text("".join(f"{k}={v}\n" for k, v in current.items()), encoding="utf8")
    path.chmod(0o600)
    llm = Path(".llm.env")
    if not llm.exists():
        llm.write_text("LLM_MODEL=openai/qwen\nLLM_API_KEY=" + secrets.token_hex(20) + "\n")
    llm.chmod(0o600)
    if mask is not None:
        os.umask(mask)
    local = env(llm).get("LLM_MODEL") == "openai/qwen"
    gateway = Path("config/gateway.yaml").read_text()
    gateway = gateway.replace("# local-base", "api_base: http://qwen:8080/v1" if local else "")
    (WORK / "gateway.yaml").write_text(gateway)
    if not (WORK / "seed/documents.json").exists():
        generate(int(os.getenv("SEED", "28")), WORK / "seed")
    from monitoring import provision

    provision(WORK, current)
    return local


def keys():
    e = env()

    def proxy(path, data):
        return request(28108, path, data, e["LITELLM_MASTER_KEY"])

    for name, budget, model in [
        ("AGENT", 1, "llm"),
        ("RESEARCH", 0.5, "llm"),
        ("PIPE", 0.5, "embed"),
        ("KNOW", 0.5, "embed"),
    ]:
        key = e[name + "_KEY"]
        try:
            request(28108, "/v1/models", token=key)
        except web.HTTPError:
            result = proxy(
                "/key/generate",
                dict(key=key, models=[model], max_budget=budget, key_alias=name.lower()),
            )
            if result["key"] != key:
                raise RuntimeError("Unexpected virtual key")


def step(name, run="manual"):
    return request(28116, "/steps/" + name, {"airflow_run_id": run}, env()["PIPELINE_TOKEN"])


def up():
    local = init()
    models(local)
    if subprocess.run(
        ["docker", "image", "inspect", "python:3.12-slim"],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    ).returncode:
        cmd("docker", "pull", "python:3.12-slim")
    cmd("docker", "build", "-t", "vin-day28-app", ".")
    dc(
        "up",
        "-d",
        "--wait",
        "--wait-timeout",
        "480",
        "postgres",
        "minio",
        "kafka",
        "connect",
        "qdrant",
        "vllm-embedding",
        "pipeline",
        *(["qwen"] if local else []),
    )
    dc("run", "--rm", "--no-deps", "register-cdc")

    def streaming():
        status = request(28115, "/connectors/day28/status")
        return (
            status["connector"]["state"] == "RUNNING"
            and status["tasks"]
            and status["tasks"][0]["state"] == "RUNNING"
        )

    wait(streaming)
    dc(
        "up",
        "-d",
        "--wait",
        "--wait-timeout",
        "480",
        "langfuse-web",
        "langfuse-worker",
        "mcp-data",
        "mcp-knowledge",
        "mcp-actions",
        "litellm",
        "sandbox-runner",
        "research-agent",
        "agent-api",
        "prometheus",
        "grafana",
    )
    keys()
    if not request(28116, "/publication", token=env()["PIPELINE_TOKEN"]):

        def snapshot():
            step("bronze")
            tables = request(28116, "/tables", token=env()["PIPELINE_TOKEN"])
            return tables.get("bronze/cdc", {}).get("rows", 0) >= 2500

        wait(snapshot)
        for name in ["silver", "contract", "gold", "publish"]:
            print(name, step(name))
    for name in ["docs_bronze", "docs_silver", "docs_contract", "docs_embed"]:
        print(name, step(name))
    dc("up", "-d", "--wait", "--wait-timeout", "480", "airflow", "scheduler")
    wait(
        lambda: (
            len(
                [
                    t
                    for t in request(28106, "/api/v1/targets")["data"]["activeTargets"]
                    if t["health"] == "up"
                ]
            )
            == 10
        )
    )
    print("Ready at http://127.0.0.1:28101")


if __name__ == "__main__":
    action = sys.argv[1]
    if action == "init-env":
        init()
    elif action == "models":
        models(init())
    elif action == "up":
        up()
    elif action == "stop":
        dc("--profile", "local", "stop")
    elif action == "status":
        dc("--profile", "local", "ps", "-a")
    else:
        from checks import main

        main(action)

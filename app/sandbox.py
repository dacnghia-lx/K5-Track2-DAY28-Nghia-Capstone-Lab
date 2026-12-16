import time

import docker
import requests
from fastapi import Depends, FastAPI
from prometheus_client import Counter
from pydantic import BaseModel, Field

from .common import require

app = FastAPI()
client = docker.from_env()
secure = [Depends(require("SANDBOX_TOKEN"))]
runs = Counter("day28_sandbox_runs", "Isolated processes", ["outcome"])


class Program(BaseModel, extra="forbid"):
    code: str = Field(min_length=1, max_length=8000)


@app.get("/probe", dependencies=secure)
def probe():
    info = client.info()
    return dict(
        kernel=info["KernelVersion"], runtime="runsc" if "runsc" in info["Runtimes"] else "runc"
    )


@app.post("/run", dependencies=secure)
def execute(body: Program):
    start = time.monotonic()
    c = client.containers.create(
        "python:3.12-slim",
        ["python", "-I", "-c", body.code],
        network_mode="none",
        read_only=True,
        cap_drop=["ALL"],
        security_opt=["no-new-privileges:true"],
        user="65534:65534",
        pids_limit=32,
        mem_limit="96m",
        memswap_limit="96m",
        nano_cpus=500000000,
        tmpfs={"/tmp": "rw,noexec,nosuid,nodev,size=8m"},
        runtime=probe()["runtime"],
        log_config=docker.types.LogConfig(
            type="json-file", config={"max-size": "64k", "max-file": "1"}
        ),
    )
    timed = False
    try:
        c.start()
        try:
            result = c.wait(timeout=10)["StatusCode"]
        except requests.exceptions.RequestException:
            timed = True
            c.kill()
            result = 137
        c.reload()
        runs.labels("timeout" if timed else "error" if result else "ok").inc()
        return dict(
            exit_code=result,
            timed_out=timed,
            stdout=c.logs(stderr=False)[:4000].decode(errors="replace"),
            stderr=c.logs(stdout=False)[:2000].decode(errors="replace"),
            oom_killed=c.attrs["State"]["OOMKilled"],
            runtime=c.attrs["HostConfig"]["Runtime"],
            seconds=round(time.monotonic() - start, 3),
        )
    finally:
        c.remove(force=True)

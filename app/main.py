import os
from importlib import import_module

import uvicorn
from fastapi import Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

service = os.environ["SERVICE"]
module = import_module(
    "app." + ("tools" if service in {"data", "knowledge", "actions"} else service)
)
app = module.app


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/metrics")
def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8000, access_log=False)

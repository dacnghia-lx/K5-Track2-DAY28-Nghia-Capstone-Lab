import hashlib
import json
import os
import secrets
import time

import httpx
import jwt
from fastapi import HTTPException, Request
from prometheus_client import Counter

env = os.environ
ROLES = {
    "describe_dataset": "viewer analyst admin research",
    "read_crm": "viewer analyst admin",
    "read_erp": "analyst admin",
    "query_gold": "viewer analyst admin",
    "get_lineage": "viewer analyst admin",
    "search_documents": "viewer analyst admin research",
    "get_document": "viewer analyst admin research",
    "create_credit_request": "analyst admin",
    "run_python": "viewer analyst admin",
    "ask_research_agent": "analyst admin",
}
denied = Counter("day28_agent_tool_denied", "Denied tools", ["tool", "role"])
calls = Counter("day28_tool_calls", "Tool invocations", ["tool"])


def authorize(tool, role):
    if tool not in ROLES:
        raise HTTPException(404, "Unknown tool")
    if role not in ROLES[tool].split():
        denied.labels(tool, role).inc()
        raise HTTPException(403, "Forbidden")


def issue(sub, role, ttl=3600, **claims):
    now = int(time.time())
    return jwt.encode(
        dict(iss="vin-day28", iat=now, exp=now + ttl, sub=sub, role=role, **claims),
        env["JWT_SECRET"],
        algorithm="HS256",
    )


def verify(header):
    try:
        if not header.startswith("Bearer "):
            raise HTTPException(401)
        c = jwt.decode(
            header[7:],
            env["JWT_SECRET"],
            algorithms=["HS256"],
            issuer="vin-day28",
            options={"require": ["exp", "iat", "role", "sub"]},
        )
        if c["role"] not in ("viewer", "analyst", "admin", "research") or not c["sub"]:
            raise HTTPException(403)
        return c
    except jwt.InvalidTokenError:
        raise HTTPException(401, "Invalid credentials") from None


def bearer(key):
    return {"Authorization": "Bearer " + key}


def require(name):
    def dependency(request: Request):
        if not secrets.compare_digest(
            request.headers.get("authorization", "").encode(), ("Bearer " + env[name]).encode()
        ):
            raise HTTPException(401)

    return dependency


def gateway(path, body, headers=None):
    h = bearer(env["VIRTUAL_KEY"])
    h.update(headers or {})
    r = httpx.post("http://litellm:4000/v1/" + path, headers=h, json=body, timeout=100)
    r.raise_for_status()
    return r.json()


def embed(texts):
    data = gateway("embeddings", dict(model="embed", input=texts, encoding_format="float"))["data"]
    vectors = [x["embedding"] for x in sorted(data, key=lambda x: x["index"])]
    if len(vectors) != len(texts) or any(len(v) != 384 for v in vectors):
        raise ValueError("Embedding shape mismatch")
    return vectors


def qdrant(method, path, body=None):
    r = httpx.request(
        method,
        "http://qdrant:6333/collections/docs" + path,
        json=body,
        headers={"api-key": env["QDRANT_API_KEY"]},
        timeout=20,
    )
    if r.status_code == 404 and method == "GET":
        return None
    r.raise_for_status()
    return r.json()["result"]


def digest(obj):
    return hashlib.sha256(json.dumps(obj, sort_keys=True, ensure_ascii=False).encode()).hexdigest()

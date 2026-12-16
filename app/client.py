"""Streamable HTTP JSON-RPC through LiteLLM with per-request user credentials."""

import json
import time
import uuid

import httpx

from .common import authorize, bearer, env, gateway, verify

cache = {}
servers = ["data", "knowledge", "actions"]


def rpc(token, method, params, trace=""):
    headers = bearer(env["VIRTUAL_KEY"])
    headers.update(
        {
            "Accept": "application/json, text/event-stream",
            **{f"x-mcp-{server}-authorization": "Bearer " + token for server in servers},
        }
    )
    if trace:
        headers["traceparent"] = trace
    req = dict(jsonrpc="2.0", method=method, params=params, id=str(uuid.uuid4()))
    r = httpx.post("http://litellm:4000/mcp", json=req, headers=headers, timeout=50)
    r.raise_for_status()
    raw = next((s[5:] for s in r.text.splitlines() if s.startswith("data:")), r.text)
    reply = json.loads(raw)
    if "error" in reply or reply["result"].get("isError"):
        raise ValueError("MCP refused request")
    return reply["result"]


def catalog(token):
    role = verify("Bearer " + token)["role"]
    if role not in cache or cache[role][0] < time.monotonic():
        items = rpc(token, "tools/list", {})["tools"]
        tools = {}
        for item in items:
            name = item["name"]
            for prefix in servers:
                if name.startswith(prefix + "-") or name.startswith(prefix + "_"):
                    name = name[len(prefix) :].lstrip("-_")
                    break
            tools[name] = item["name"]
        if not tools:
            raise ValueError("Empty MCP catalog")
        cache[role] = (time.monotonic() + 300, tools)
    return cache[role][1]


def invoke(token, name, args, trace=""):
    authorize(name, verify("Bearer " + token)["role"])
    entry = catalog(token)[name]
    response = rpc(token, "tools/call", dict(name=entry, arguments=args), trace)
    if response.get("structuredContent"):
        return response["structuredContent"]
    return json.loads(response["content"][0]["text"])


def llm(system, text, trace="", limit=150):
    payload = dict(
        model="llm",
        temperature=0,
        max_tokens=limit,
        messages=[dict(role="system", content=system), dict(role="user", content=text)],
    )
    return (
        gateway("chat/completions", payload, {"traceparent": trace} if trace else {})["choices"][0][
            "message"
        ]["content"]
        or ""
    )

import hmac
import secrets
import uuid
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import datetime, timezone
from typing import Annotated, TypedDict

import httpx
from fastapi import Depends, FastAPI, HTTPException, Request
from langgraph.checkpoint.postgres import PostgresSaver
from langgraph.graph import END, START, StateGraph
from langgraph.types import Command, interrupt
from prometheus_client import Counter, Histogram
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool
from pydantic import BaseModel, Field, StrictBool

from .client import invoke
from .common import authorize, bearer, digest, env, issue, verify
from .intent import ACTION, intent, render

app = FastAPI()
chats = Counter("day28_agent_chats", "Chat outcomes", ["outcome"])
latency = Histogram(
    "day28_agent_chat_seconds",
    "Chat latency",
    buckets=(0.1, 0.5, 1, 2, 4, 8, 12, 16, 20, 30, 60, 120),
)
ctx = ContextVar("ctx")
pool = ConnectionPool(
    conninfo=f"postgresql://agent_state:{env['AGENT_DB_PASSWORD']}@postgres/agent",
    min_size=1,
    max_size=10,
    kwargs=dict(autocommit=True, prepare_threshold=0, row_factory=dict_row),
    open=False,
)
saver = PostgresSaver(pool)


@app.on_event("startup")
def start():
    pool.open(wait=True)
    saver.setup()


def now():
    return datetime.now(timezone.utc).isoformat()


class Trace:
    def __init__(self, key):
        self.id = uuid.uuid4().hex
        self.parent = secrets.token_hex(8)
        self.header = f"00-{self.id}-{self.parent}-01"
        self.events = []
        self.begin = now()
        self.add(
            "trace-create", dict(id=self.id, name="agent-chat", sessionId=key, timestamp=self.begin)
        )

    def add(self, kind, body):
        self.events.append(dict(id=str(uuid.uuid4()), timestamp=now(), type=kind, body=body))

    @contextmanager
    def tool(self, name):
        start = now()
        try:
            yield
        finally:
            self.add(
                "span-create",
                dict(
                    id=secrets.token_hex(8),
                    traceId=self.id,
                    name="TOOL " + name,
                    parentObservationId=self.parent,
                    startTime=start,
                    endTime=now(),
                ),
            )

    def send(self):
        self.add(
            "span-create",
            dict(id=self.parent, traceId=self.id, name="CHAT", startTime=self.begin, endTime=now()),
        )
        try:
            httpx.post(
                "http://langfuse-web:3000/api/public/ingestion",
                json=dict(batch=self.events),
                timeout=5,
                auth=(env["LF_PUBLIC"], env["LF_PRIVATE"]),
            ).raise_for_status()
        except httpx.HTTPError:
            print("Trace delivery failed", self.id)


class Credentials(BaseModel):
    username: str
    password: str


@app.post("/auth/login")
def login(body: Credentials):
    user = body.username
    if user not in ("analyst", "viewer") or not secrets.compare_digest(
        body.password.encode(), env[user.upper() + "_PASSWORD"].encode()
    ):
        raise HTTPException(401)
    return dict(access_token=issue(user, user), role=user, token_type="bearer")


def auth(request: Request):
    header = request.headers.get("authorization", "")
    claims = verify(header)
    return dict(**claims, token=header[7:])


def sandbox(path, args=None):
    response = httpx.request(
        "POST" if args else "GET",
        "http://sandbox-runner:8000/" + path,
        headers=bearer(env["SANDBOX_TOKEN"]),
        json=args,
        timeout=25,
    )
    response.raise_for_status()
    return response.json()


@app.get("/sandbox/probe")
def probe(user=Depends(auth)):
    authorize("run_python", user["role"])
    return sandbox("probe")


def call(user, tool, args, trace="", approval=False):
    authorize(tool, user["role"])
    token = user["token"]
    if tool == ACTION:
        if not approval:
            raise HTTPException(403, "Cần duyệt qua /chat/resume")
        signature = hmac.digest(
            env["APPROVAL_SECRET"].encode(),
            digest(
                [args[k] for k in ("account_id", "requested_vnd", "reason", "idempotency_key")]
            ).encode(),
            "sha256",
        ).hex()
        token = issue(user["sub"], user["role"], ttl=60, approval=signature)
    if tool == "run_python":
        return sandbox("run", args)
    if tool == "ask_research_agent":
        msg = dict(
            kind="message",
            role="user",
            messageId=uuid.uuid4().hex,
            parts=[dict(kind="text", text=args["question"])],
        )
        body = dict(
            jsonrpc="2.0", id=uuid.uuid4().hex, method="message/send", params={"message": msg}
        )
        r = httpx.post(
            "http://research-agent:8000/", json=body, headers=bearer(env["A2A_TOKEN"]), timeout=105
        )
        task = r.raise_for_status().json()["result"]
        if task["status"]["state"] != "completed":
            raise ValueError("Research failed")
        return {a["name"]: a["parts"][0]["text"] for a in task["artifacts"]}
    return invoke(token, tool, args, trace)


class Tool(BaseModel):
    tool: str
    args: dict = Field(default_factory=dict)


@app.post("/tools/call")
def tool(body: Tool, user=Depends(auth)):
    try:
        return dict(tool=body.tool, result=call(user, body.tool, body.args))
    except (ValueError, httpx.HTTPError, KeyError):
        raise HTTPException(422, "Không thể thực hiện công cụ") from None


class State(TypedDict, total=False):
    text: str
    messages: list
    account: str | None
    calls: list
    denied: list
    lines: list
    pending: dict | None
    error: bool


def plan(state):
    user, trace, key = ctx.get()
    lines, tools, blocked = [], [], []
    error = False
    pending = None
    account, steps, _ = intent(state["text"], state.get("account"), trace.header)
    for name, args in steps.items():
        try:
            authorize(name, user["role"])
        except HTTPException:
            blocked.append(name)
            lines.append("Từ chối " + name + " do thiếu quyền.")
            continue
        if name == ACTION:
            if not all(args.values()) or len(args["reason"]) > 500:
                lines.append("Cần một mã khách, số tiền hợp lệ và lý do rõ ràng.")
            else:
                pending = dict(**args, action=name, message="Xác nhận gửi yêu cầu này đến ERP?")
            continue
        tools.append(name)
        try:
            with trace.tool(name):
                lines.append(render(name, call(user, name, args, trace.header)))
        except (ValueError, KeyError, httpx.HTTPError):
            error = True
            lines.append(f"Không lấy được dữ liệu từ {name}.")
    return dict(
        account=account,
        calls=tools,
        denied=blocked,
        pending=pending,
        lines=lines,
        error=error,
        messages=state.get("messages", []) + [dict(role="user", content=state["text"])],
    )


def approval(state):
    pending = state["pending"]
    decision = interrupt(pending)
    user, trace, key = ctx.get()
    if not decision["approved"]:
        return dict(pending=None, lines=state["lines"] + ["Người duyệt đã từ chối. Không ghi ERP."])
    args = {k: pending[k] for k in ("account_id", "requested_vnd", "reason")}
    args["idempotency_key"] = digest([key, args])
    with trace.tool(ACTION):
        value = call(user, ACTION, args, trace.header, True)
    return dict(
        pending=None,
        calls=state["calls"] + [ACTION],
        lines=state["lines"] + [render(ACTION, value)],
    )


def finish(state):
    answer = (
        "\n".join(state["lines"])
        or "Chưa đủ dữ liệu để trả lời. Vui lòng nêu rõ nghiệp vụ cần tra cứu."
    )
    return dict(messages=state["messages"] + [dict(role="assistant", content=answer)])


builder = StateGraph(State)
for fn in [plan, approval, finish]:
    builder.add_node(fn)
builder.add_edge(START, "plan")
builder.add_conditional_edges("plan", lambda s: "approval" if s["pending"] else "finish")
builder.add_edge("approval", "finish")
builder.add_edge("finish", END)
graph = builder.compile(checkpointer=saver)

Thread = Annotated[str, Field(pattern="^[A-Za-z0-9_-]{1,96}$")]


class Chat(BaseModel):
    message: str = Field(min_length=1, max_length=8000)
    thread_id: Thread = Field(default_factory=lambda: uuid.uuid4().hex)


class Resume(BaseModel):
    thread_id: Thread
    approve: StrictBool


@latency.time()
def run(user, body):
    key = user["sub"] + ":" + body.thread_id
    config = {"configurable": {"thread_id": key}}
    trace = Trace(key)
    handle = ctx.set((user, trace, key))
    outcome = "error"
    try:
        with pool.connection() as conn, conn.transaction():
            conn.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s,0))", [key])
            current = graph.get_state(config)
            waiting = "approval" in current.next
            if isinstance(body, Resume):
                if not waiting:
                    raise HTTPException(409, "Không có yêu cầu chờ duyệt")
                inp = Command(resume={"approved": body.approve, "by": user["sub"]})
            elif waiting:
                raise HTTPException(409, "Đang chờ duyệt")
            else:
                inp = {"text": body.message}
            state = graph.invoke(inp, config)
        pending = state.get("pending")
        status = "approval_required" if pending else "done"
        outcome = "error" if state.get("error") else status
        return dict(
            thread_id=body.thread_id,
            status=status,
            interrupt=pending,
            tool_calls=state["calls"],
            denied_tools=state["denied"],
            answer=pending["message"] if pending else state["messages"][-1]["content"],
        )
    except (httpx.HTTPError, ValueError, KeyError) as err:
        print("Agent failure", type(err).__name__)
        raise HTTPException(502, "Dịch vụ công cụ hoặc mô hình không sẵn sàng") from None
    finally:
        chats.labels(outcome).inc()
        ctx.reset(handle)
        trace.send()


@app.post("/chat")
def chat(body: Chat, user=Depends(auth)):
    return run(user, body)


@app.post("/chat/resume")
def resume(body: Resume, user=Depends(auth)):
    authorize(ACTION, user["role"])
    return run(user, body)


@app.get("/threads/{id}")
def thread(id: str, user=Depends(auth)):
    snapshot = graph.get_state({"configurable": {"thread_id": user["sub"] + ":" + id}})
    if not snapshot.values:
        raise HTTPException(404)
    msgs = snapshot.values["messages"]
    return dict(
        thread_id=id,
        messages=len(msgs),
        last=msgs[-6:],
        checkpoint_id=snapshot.config["configurable"]["checkpoint_id"],
    )

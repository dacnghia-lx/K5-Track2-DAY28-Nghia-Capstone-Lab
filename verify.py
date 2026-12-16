"""Run checkpoint probes on this lab's disposable, synthetic database."""

import json
import tempfile
import time
import urllib.error
import uuid
from pathlib import Path

from checks import (
    RUN,
    E,
    api,
    begin,
    chat,
    count,
    expect,
    lf,
    log,
    pipe,
    resume,
    sql,
    token,
    tool,
)
from manage import cmd, dc, request, step, wait
from seed import generate


def core():
    begin("cp1-core")
    log(dc("exec", "-T", "postgres", "pg_isready", "-U", "postgres", capture=True))
    log(
        "wal_level",
        sql("SHOW wal_level"),
        "vector",
        sql("SELECT extversion FROM pg_extension WHERE extname='vector'"),
    )
    log(
        "buckets",
        dc(
            "exec",
            "-T",
            "pipeline",
            "python",
            "-c",
            "from app.pipeline import s3;print([x['Name'] for x in s3.list_buckets()['Buckets']])",
            capture=True,
        ),
    )
    expect(401, lambda: request(28107, "/collections"))
    log("Qdrant missing key 401")
    log("LiteLLM", request(28108, "/health/liveliness", raw=True)[:45])
    expect(401, lambda: request(28108, "/v1/models", token="sk-invalid-test"))
    log("LiteLLM invalid key 401")
    r = request(
        28108,
        "/v1/chat/completions",
        dict(model="llm", messages=[dict(role="user", content="Chào bạn")], max_tokens=25),
        E["AGENT_KEY"],
    )
    log("llm", r["choices"][0]["message"]["content"])
    v = request(
        28108,
        "/v1/embeddings",
        dict(model="embed", input=["hạn mức"], encoding_format="float"),
        E["KNOW_KEY"],
    )
    assert len(v["data"][0]["embedding"]) == 384
    log("embed 384", v["usage"])
    metrics = request(28108, "/metrics/", token=E["LITELLM_MASTER_KEY"], raw=True)
    assert "litellm_" in metrics
    log("LiteLLM metric families", metrics.count("# HELP litellm_"))
    log(
        "spend records",
        sql(
            'SELECT model_group,count(*),sum(spend) FROM "LiteLLM_SpendLogs" GROUP BY model_group',
            "litellm",
        ),
    )


def cdc():
    begin("cp2-cdc")
    with tempfile.TemporaryDirectory() as temp:
        p = Path(temp)
        a = generate(28, p)
        assert a == generate(28, p) and a != generate(29, p)
        log("seed 28 x2 identical, seed 29 different", a)
    status = request(28115, "/connectors/day28/status")
    assert status["tasks"][0]["state"] == "RUNNING"
    log(status)
    log(
        "source",
        sql(
            "SELECT (SELECT count(*) FROM crm.accounts),(SELECT count(*) FROM erp.orders),(SELECT count(*) FROM erp.credit_requests)"
        ),
    )
    log(
        dc(
            "exec",
            "-T",
            "pipeline",
            "python",
            "-c",
            "from app.pipeline import read,duckdb; t=read('bronze/cdc'); print(duckdb.sql('SELECT topic,op,count(*),max(offset_id) FROM t GROUP BY ALL ORDER BY 1,2').fetchall())",
            capture=True,
        )
    )
    log(pipe("/tables"))


def cycle():
    for name in ("bronze", "silver", "contract", "gold", "publish"):
        val = step(name, RUN)
        log(name, val["changed"], val["rows"], val.get("gold_version", ""))


def lake(auto=False):
    begin("cp3-lakehouse")
    cid = "C-" + str(uuid.uuid4().int % 1000000000000 + 10000)
    test = lambda: pipe("/facts/" + cid)

    def sync():
        if not auto:
            time.sleep(3)
            cycle()

    sql(
        f"INSERT INTO crm.accounts VALUES ('{cid}','Công ty kiểm thử','Huế','sme','active',100000000,now())"
    )
    try:
        sync()
        old = wait(test, 185)
        log("insert", old)
        sql(f"UPDATE crm.accounts SET credit_vnd=110000000 WHERE id='{cid}'")
        sync()
        wait(lambda: test()["credit_vnd"] == 110000000, 240)
        new = test()
        assert new["gold_version"] > old["gold_version"]
        log("update", new)
        before = pipe("/tables")["bronze/cdc"]["rows"]
        for _ in range(2):
            log("replay", step("bronze", RUN))
        assert before == pipe("/tables")["bronze/cdc"]["rows"]
        sql(f"UPDATE crm.accounts SET credit_vnd=401000000 WHERE id='{cid}'")
        time.sleep(4)
        if auto:
            wait(
                lambda: any(
                    e["eventType"] == "FAIL" and e["job"]["name"] == "contract"
                    for e in pipe("/lineage/events?limit=3")
                ),
                240,
            )
            time.sleep(5)
            log(
                "Airflow",
                sql(
                    "SELECT task_id,state FROM task_instance WHERE dag_id='cdc_lake' AND run_id=(SELECT run_id FROM task_instance WHERE dag_id='cdc_lake' AND task_id='contract_check' AND state='failed' ORDER BY end_date DESC LIMIT 1)",
                    "airflow",
                ),
            )
        else:
            step("bronze", RUN)
            step("silver", RUN)
        for name in ["contract", "gold", "publish"]:
            expect(422, lambda: step(name, RUN))
            log(name, 422)
        assert test() == new
        log(
            "frozen",
            test(),
            "quarantine",
            dc(
                "exec",
                "-T",
                "pipeline",
                "python",
                "-c",
                "from app.pipeline import s3,get; k=s3.list_objects_v2(Bucket='lake',Prefix='quarantine/')['Contents'];print(get(max(k,key=lambda x:x['LastModified'])['Key']))",
                capture=True,
            ),
        )
        sql(f"UPDATE crm.accounts SET credit_vnd=120000000 WHERE id='{cid}'")
        sync()
        wait(lambda: test()["credit_vnd"] == 120000000, 240)
        log("recovered", test())
        if auto:
            r = chat(f"Doanh thu và hạn mức của {cid}?", ["read_crm", "query_gold"])
            tid = r["thread_id"]
            log("demo", tid)
            chat(
                f"Tạo yêu cầu nâng hạn mức 10000000 VND cho {cid}, lý do nhập máy in",
                thread=tid,
                status="approval_required",
            )
            log(resume(tid))
            traces = wait(
                lambda: (
                    lf("traces?sessionId=analyst:" + tid)["data"]
                    if len(lf("traces?sessionId=analyst:" + tid)["data"]) >= 3
                    else None
                ),
                60,
            )
            for t in traces:
                log(t["id"], [s["name"] for s in lf("traces/" + t["id"])["observations"]])
    finally:
        sql(f"DELETE FROM crm.accounts WHERE id='{cid}'")
        sync()

    def gone():
        try:
            test()
        except urllib.error.HTTPError as e:
            return e.code == 404

    wait(gone, 185)
    assert sql(f"SELECT count(*) FROM serving.account_features WHERE account_id='{cid}'") == "0"
    log("delete", cid, 404, "serving=0")
    log("lineage", pipe("/lineage/events?limit=2"))
    hits = tool("search_documents", query="Ai được phê duyệt hạn mức tín dụng?")
    log("policy", [x["id"] for x in hits["documents"]])
    assert any("phê duyệt" in x["title"] for x in hits["documents"])


def permissions():
    begin("cp4-access")
    headers = {"Accept": "application/json, text/event-stream"}
    for port in (28112, 28113, 28114):
        r = request(
            port,
            "/mcp",
            dict(jsonrpc="2.0", id=1, method="tools/list", params={}),
            token(),
            headers=headers,
        )
        log(port, [i["name"] for i in r["result"]["tools"]])
    for port, name in [(28112, "read_erp"), (28114, "create_credit_request")]:
        expect(403, lambda: tool(name, "viewer"))
        expect(
            403,
            lambda: request(
                port,
                "/mcp",
                dict(
                    jsonrpc="2.0", id=1, method="tools/call", params=dict(name=name, arguments={})
                ),
                token("viewer"),
                headers=headers,
            ),
        )
        log("viewer denied backend + MCP", name)
    doc = next(
        x
        for x in json.loads(Path(".work/seed/documents.json").read_text(encoding="utf8"))
        if x["min_role"] == "analyst"
    )
    assert not tool("get_document", "viewer", doc_id=doc["id"])["documents"]
    assert tool("get_document", doc_id=doc["id"])["documents"]
    log("Qdrant filter", doc["id"], "viewer=0 analyst=1")
    expect(401, lambda: request(28111, "/", {}))
    log("Anonymous A2A 401", request(28111, "/.well-known/agent-card.json")["skills"])
    begin("cp5-agent")
    log("runtime", api("/sandbox/probe"))
    for program in [
        "import os;print(os.getuid())",
        "open('/blocked','w')",
        "import socket;socket.create_connection(('example.org',443),1)",
    ]:
        log(tool("run_python", code=program))
    cid = tool("read_crm", limit=1)["rows"][0]["id"]
    action = f"Tạo yêu cầu nâng hạn mức 7000000 VND cho {cid}, lý do kiểm thử {RUN}"
    n = count()
    tid = chat(action, status="approval_required")["thread_id"]
    expect(403, lambda: resume(tid, user="viewer"))
    log(resume(tid))
    chat(action, thread=tid, status="approval_required")
    log(resume(tid))
    assert count() == n + 1
    log("viewer=403 replay adds 0 rows")


def observe():
    begin("cp6-observability")
    targets = request(28106, "/api/v1/targets")["data"]["activeTargets"]
    log([(t["labels"]["job"], t["health"]) for t in targets])
    assert len(targets) == 10 and all(t["health"] == "up" for t in targets)
    log(
        "rules",
        [r["name"] for g in request(28106, "/api/v1/rules")["data"]["groups"] for r in g["rules"]],
    )

    def down():
        return any(
            x["labels"]["alertname"] == "ScrapeDown"
            and x["labels"]["job"] == "pipeline"
            and x["state"] == "firing"
            for x in request(28106, "/api/v1/alerts")["data"]["alerts"]
        )

    dc("stop", "pipeline")
    try:
        wait(down, 115)
        log("ScrapeDown firing")
    finally:
        dc("start", "pipeline")
    wait(lambda: not down(), 90)
    log("ScrapeDown resolved")
    log("traces", [(t["name"], t["id"]) for t in lf("traces?limit=4")["data"]])
    begin("cp7-services")
    log(dc("ps", "-a", "--format", "{{.Service}} {{.Status}}", capture=True))
    log(
        cmd(
            "docker",
            "stats",
            "--no-stream",
            "--format",
            "{{.Name}} {{.MemUsage}}",
            *dc("ps", "-q", capture=True).split(),
            capture=True,
        )
    )


def verify(action):
    if action == "demo":
        lake(True)
        permissions()
    else:
        core()
        cdc()
        lake(True)
        permissions()
        observe()

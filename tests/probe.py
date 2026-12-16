"""Low-volume, read-only integration probes. Run with python -m tests.probe."""

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from math import ceil
from time import monotonic

from checks import count, expect, token, tool
from manage import dc, request


def latency(account):
    start = monotonic()
    result = tool("read_crm", account_id=account)
    assert result["rows"][0]["id"] == account
    return monotonic() - start


def main():
    print(datetime.now(timezone.utc).isoformat(), "read-only probes")
    accounts = [r["id"] for r in tool("read_crm", limit=12)["rows"]]
    before = count()
    begin = monotonic()
    with ThreadPoolExecutor(max_workers=3) as workers:
        times = sorted(workers.map(latency, accounts))
    print(f"CRM via LiteLLM MCP, parallelism=3, n={len(times)}, wall={monotonic() - begin:.3f}s")
    print(
        f"p50={times[ceil(0.5 * len(times)) - 1]:.3f}s p95={times[ceil(0.95 * len(times)) - 1]:.3f}s"
    )
    for port in (28112, 28113, 28114):
        for bad in ("", token() + "invalid"):
            expect(401, lambda: request(port, "/mcp", {}, bad))
        print(port, "missing and invalid JWT: 401")
    expect(401, lambda: request(28101, "/tools/call", {"tool": "read_crm"}, token() + "invalid"))
    expect(
        403,
        lambda: tool(
            "create_credit_request",
            account_id=accounts[0],
            requested_vnd=1,
            reason="direct write",
            idempotency_key="direct-test",
        ),
    )
    expect(403, lambda: tool("ask_research_agent", "viewer", question="private research"))
    expect(404, lambda: tool("unknown"))
    print("invalid JWT=401 direct write=403 viewer A2A=403 unknown tool=404")
    assert count() == before
    print("ERP credit_requests count unchanged", before)
    print("Check independently aggregated Silver revenue against Gold and serving")
    print(
        dc(
            "exec",
            "-T",
            "pipeline",
            "python",
            "-c",
            """
import duckdb, psycopg
from app.pipeline import read, env, publication
m=publication()
v=m["versions"]
orders=read("silver/orders",v["orders"])
accounts=read("silver/accounts",v["accounts"])
facts=read("gold/account_facts",m["gold_version"])
want=duckdb.sql('''SELECT a.id,coalesce(sum(o.amount_vnd) FILTER (WHERE o.status IN ('confirmed','paid')),0)
FROM accounts a LEFT JOIN orders o ON a.id=o.account_id GROUP BY a.id ORDER BY a.id''').fetchall()
actual=duckdb.sql("SELECT account_id,confirmed_total_vnd FROM facts ORDER BY account_id").fetchall()
with psycopg.connect(host="postgres",dbname="capstone",user="ingest",password=env["INGEST_DB_PASSWORD"]) as c:
    serving=c.execute('SELECT account_id,confirmed_total_vnd FROM serving.account_features WHERE gold_version=%s ORDER BY account_id',[m["gold_version"]]).fetchall()
assert want==actual==serving
print('gold_version',m["gold_version"],'rows',len(actual),'sum VND',sum(v for k,v in actual),'mismatches',0)
""",
            capture=True,
        )
    )


if __name__ == "__main__":
    main()

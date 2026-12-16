import json
from pathlib import Path

PANELS = [
    ("Targets up", "sum(up)"),
    ("Chi phí USD", "sum(litellm_spend_metric_total)"),
    ("Gold version", "day28_pipeline_gold_version"),
    ("Giây từ khi công bố", "time()-day28_pipeline_published_seconds"),
    ("Agent p95 (s)", "day28:latency_p95_5m"),
    (
        "LiteLLM p95 (s)",
        "histogram_quantile(0.95,sum by(le)(rate(litellm_request_total_latency_metric_bucket[5m])))",
    ),
    ("Token vào", "sum(litellm_input_tokens_metric_total)"),
    ("Token ra", "sum(litellm_output_tokens_metric_total)"),
    ("Công cụ", "sum by(tool)(day28_tool_calls_total)"),
    ("Từ chối", "sum by(role)(day28_agent_tool_denied_total)"),
    ("Độ trễ CDC (s)", "day28_pipeline_cdc_delay_seconds"),
    ("Sandbox", "sum by(outcome)(day28_sandbox_runs_total)"),
    ("Chat", "sum by(outcome)(day28_agent_chats_total)"),
    ("Pipeline", "sum by(step)(day28_pipeline_steps_total)"),
    ("A2A", "sum by(outcome)(day28_a2a_tasks_total)"),
    ("Sẵn sàng (1 giờ)", "day28:availability_1h"),
]


def provision(work, env):
    prom, dash = work / "prometheus", work / "dashboard"
    for d in (prom, dash):
        d.mkdir(exist_ok=True)
        d.chmod(0o755)
    jobs = []
    for name in "agent-api mcp-data mcp-actions mcp-knowledge pipeline sandbox-runner research-agent qdrant litellm prometheus".split():
        port = {"qdrant": 6333, "litellm": 4000, "prometheus": 9090}.get(name, 8000)
        job = dict(job_name=name, static_configs=[dict(targets=[f"{name}:{port}"])])
        if name == "qdrant":
            job["authorization"] = dict(credentials=env["QDRANT_API_KEY"])
        if name == "litellm":
            job["metrics_path"] = "/metrics/"
            job["authorization"] = dict(credentials=env["LITELLM_MASTER_KEY"])
        jobs.append(job)
    rules = prom / "slo.yaml"
    rules.write_bytes(Path("config/slo.yaml").read_bytes())
    target = prom / "prometheus.yml"
    target.write_text(
        json.dumps(
            {
                "global": {"scrape_interval": "10s", "evaluation_interval": "10s"},
                "rule_files": ["slo.yaml"],
                "scrape_configs": jobs,
            }
        )
    )
    panels = []
    for i, (title, expr) in enumerate(PANELS):
        panels.append(
            dict(
                id=i + 1,
                title=title,
                type="stat" if i < 4 else "timeseries",
                datasource={"type": "prometheus", "uid": "vin"},
                targets=[dict(expr=expr, refId="A")],
                gridPos=dict(x=i % 4 * 6, y=i // 4 * 7, w=6, h=7),
            )
        )
    dashboard = dash / "day28.json"
    dashboard.write_text(
        json.dumps(
            dict(
                uid="day28",
                title="Day 28 • Vận hành trợ lý",
                schemaVersion=39,
                refresh="10s",
                time={"from": "now-30m", "to": "now"},
                panels=panels,
            )
        )
    )
    for f in (target, rules, dashboard):
        f.chmod(0o644)

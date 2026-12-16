import json
import re
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

import boto3
import duckdb
import psycopg
import pyarrow as pa
import yaml
from confluent_kafka import Consumer, TopicPartition
from deltalake import DeltaTable, write_deltalake
from deltalake.exceptions import TableNotFoundError
from fastapi import Depends, FastAPI, HTTPException, Query
from prometheus_client import Counter, Gauge
from pydantic import BaseModel

from .common import digest, embed, env, qdrant, require

app = FastAPI()
auth = [Depends(require("PIPELINE_TOKEN"))]
lock = threading.Lock()
tables = {
    "accounts": "vin.crm.accounts",
    "orders": "vin.erp.orders",
    "credit_requests": "vin.erp.credit_requests",
}
buckets = ["lake", "artifacts", "langfuse"]
opts = dict(
    AWS_ACCESS_KEY_ID="day28",
    AWS_SECRET_ACCESS_KEY=env["MINIO_ROOT_PASSWORD"],
    AWS_ENDPOINT_URL="http://minio:9000",
    AWS_REGION="us-east-1",
    AWS_ALLOW_HTTP="true",
    AWS_S3_ALLOW_UNSAFE_RENAME="true",
    AWS_EC2_METADATA_DISABLED="true",
)
s3 = boto3.client(
    "s3",
    endpoint_url=opts["AWS_ENDPOINT_URL"],
    aws_access_key_id="day28",
    aws_secret_access_key=opts["AWS_SECRET_ACCESS_KEY"],
    region_name="us-east-1",
)
counts = Counter("day28_pipeline_steps", "Pipeline steps", ["step", "outcome"])
bad = Counter("day28_contract_failure", "Invalid envelopes or datasets")
version = Gauge("day28_pipeline_gold_version", "Published Gold snapshot")
published = Gauge("day28_pipeline_published_seconds", "Publication time")
delay = Gauge("day28_pipeline_cdc_delay_seconds", "CDC lag at publication")
heartbeat = Gauge("day28_pipeline_last_bronze_seconds", "Most recent successful bronze")
manifest = "manifests/latest.json"


def put(key, obj):
    s3.put_object(
        Bucket="lake",
        Key=key,
        Body=json.dumps(obj, ensure_ascii=False).encode(),
        ContentType="application/json",
    )


def get(key):
    try:
        return json.load(s3.get_object(Bucket="lake", Key=key)["Body"])
    except s3.exceptions.NoSuchKey:
        return {}


def restore(m):
    if m:
        version.set(m["gold_version"])
        published.set(m["published_seconds"])
        delay.set(m["cdc_delay"])


@app.on_event("startup")
def init():
    for bucket in set(buckets) - {x["Name"] for x in s3.list_buckets()["Buckets"]}:
        s3.create_bucket(Bucket=bucket)
    restore(get(manifest))
    heartbeat.set(get("manifests/heartbeat.json").get("time", time.time()))


def delta(name, v=None):
    try:
        return DeltaTable("s3://lake/" + name, version=v, storage_options=opts)
    except TableNotFoundError:
        return None


def store(name, data, append=False):
    write_deltalake(
        "s3://lake/" + name, data, mode="append" if append else "overwrite", storage_options=opts
    )
    return delta(name).version()


def read(name, v=None):
    t = delta(name, v)
    if t is None:
        raise HTTPException(409, "Missing " + name)
    return t.to_pyarrow_table()


def result(changed, rows=0, **more):
    return dict(changed=changed, rows=rows, **more)


def envelope(record):
    topic = record.topic()
    key = json.loads(record.key())["id"]
    val = json.loads(record.value())
    op = val["op"]
    prefix = dict(zip(tables.values(), "COR"))[topic]
    if not re.fullmatch(prefix + r"-[0-9]+", key) or op not in ("r", "c", "u", "d"):
        raise ValueError()
    if op != "d" and val["after"]["id"] != key:
        raise ValueError()
    return dict(
        topic=topic,
        offset_id=record.offset(),
        key_id=key,
        op=op,
        after_json=json.dumps(val["after"]),
        source_ms=int(val["source"]["ts_ms"] or val["ts_ms"]),
    )


def bronze(db):
    current = delta("bronze/cdc")
    offsets = {}
    if current:
        db.register("existing", current.to_pyarrow_table(columns=["topic", "offset_id"]))
        offsets = dict(
            db.sql("SELECT topic,max(offset_id)+1 FROM existing GROUP BY topic").fetchall()
        )
    consumer = Consumer(
        {
            "bootstrap.servers": "kafka:9092",
            "group.id": "delta-reader",
            "enable.auto.commit": False,
            "enable.partition.eof": True,
            "auto.offset.reset": "earliest",
        }
    )
    events = []
    try:
        for topic in tables.values():
            tp = TopicPartition(topic, 0)
            lo, hi = consumer.get_watermark_offsets(tp, timeout=12)
            start = offsets.get(topic, lo)
            if start >= hi:
                continue
            tp.offset = start
            consumer.assign([tp])
            while True:
                record = consumer.poll(10)
                if record is None:
                    raise TimeoutError("Kafka poll")
                if record.error():
                    if record.error().name() == "_PARTITION_EOF":
                        break
                    raise RuntimeError(record.error().name())
                if record.value():
                    try:
                        events.append(envelope(record))
                    except (ValueError, TypeError, KeyError):
                        bad.inc()
                        put(
                            f"quarantine/{topic}-{record.offset()}.json",
                            {"topic": topic, "offset": record.offset()},
                        )
                if record.offset() + 1 >= hi or len(events) >= 50000:
                    break
    finally:
        consumer.close()
    if events:
        store("bronze/cdc", pa.Table.from_pylist(events), True)
    now = time.time()
    put("manifests/heartbeat.json", {"time": now})
    heartbeat.set(now)
    return result(bool(events), len(events))


def silver(db):
    b = delta("bronze/cdc")
    if not b:
        raise HTTPException(409, "No source snapshot")
    if get("manifests/silver.json").get("bronze") == b.version():
        return result(False)
    db.register("cdc", b.to_pyarrow_table())
    n = 0
    for name, topic in tables.items():
        data = [
            json.loads(x[0])
            for x in db.execute(
                """
          SELECT after_json FROM (
          SELECT *,row_number() OVER(PARTITION BY key_id ORDER BY offset_id DESC) rn
          FROM cdc WHERE topic=?) WHERE rn=1 AND op<>'d' ORDER BY key_id""",
                [topic],
            ).fetchall()
        ]
        if data:
            table = pa.Table.from_pylist(data)
        elif delta("silver/" + name):
            table = read("silver/" + name).slice(0, 0)
        else:
            raise HTTPException(409, "Incomplete snapshot")
        store("silver/" + name, table)
        n += len(data)
    put(
        "manifests/silver.json",
        dict(bronze=b.version(), source_ms=db.sql("SELECT max(source_ms) FROM cdc").fetchone()[0]),
    )
    return result(True, n)


def snapshot(db, docs=False):
    versions = {}
    for name in ["documents"] if docs else tables:
        source = delta("silver/" + name)
        if source is None:
            raise HTTPException(409, "Missing silver")
        versions[name] = source.version()
        db.register(name, source.to_pyarrow_table())
    return versions


def validate(db, docs, run):
    versions = snapshot(db, docs)
    group = "documents" if docs else "sources"
    checks = yaml.safe_load(Path("config/contracts.yaml").read_text())[group]
    violations = {name: db.sql(sql).fetchone()[0] for name, sql in checks.items()}
    failed = {k: v for k, v in violations.items() if v}
    report = dict(
        versions=versions, checks=len(checks), failed=failed, ok=not failed, contract=digest(checks)
    )
    put(f"contracts/{run}.json", report)
    put(f"manifests/{group}-check.json", report)
    if failed:
        bad.inc()
        put(f"quarantine/{run}.json", report)
        raise HTTPException(422, report)
    return result(True, **report)


def gate(db, docs=False):
    group = "documents" if docs else "sources"
    report = get(f"manifests/{group}-check.json")
    checks = yaml.safe_load(Path("config/contracts.yaml").read_text())[group]
    if (
        not report.get("ok")
        or snapshot(db, docs) != report["versions"]
        or report["contract"] != digest(checks)
    ):
        raise HTTPException(422, "No passing contract for this Silver version")
    return report["versions"]


def gold(db):
    vs = gate(db)
    if get("manifests/silver.json").get("bronze") != delta("bronze/cdc").version():
        raise HTTPException(422, "Stale Silver snapshot")
    if get("manifests/candidate.json").get("versions") == vs:
        return result(False)
    facts = db.sql(Path("config/gold.sql").read_text()).to_arrow_table()
    db.register("facts", facts)
    regions = db.sql("""SELECT region,count(*) accounts,sum(credit_vnd)::BIGINT credit_vnd,
        sum(confirmed_orders)::BIGINT confirmed_orders,sum(confirmed_total_vnd)::BIGINT confirmed_total_vnd,
        sum(open_requests)::BIGINT open_requests FROM facts GROUP BY region ORDER BY region""").to_arrow_table()
    candidate = dict(
        versions=vs,
        gold_version=store("gold/account_facts", facts),
        region_version=store("gold/region_summary", regions),
        **get("manifests/silver.json"),
    )
    put("manifests/candidate.json", candidate)
    return result(True, len(facts), **candidate)


def publish(db):
    vs = gate(db)
    c = get("manifests/candidate.json")
    if vs != c.get("versions") or c["bronze"] != delta("bronze/cdc").version():
        raise HTTPException(422, "Stale candidate")
    if get(manifest).get("gold_version") == c["gold_version"]:
        return result(False)
    rows = read("gold/account_facts", c["gold_version"]).to_pylist()
    with psycopg.connect(
        host="postgres", dbname="capstone", user="ingest", password=env["INGEST_DB_PASSWORD"]
    ) as conn:
        conn.execute("DELETE FROM serving.account_features")
        with conn.cursor().copy("COPY serving.account_features FROM STDIN") as copy:
            for row in rows:
                copy.write_row([*row.values(), c["gold_version"]])
    now = time.time()
    c.update(
        published_at=datetime.now(timezone.utc).isoformat(),
        published_seconds=now,
        cdc_delay=max(0, now - c["source_ms"] / 1000),
    )
    put(manifest, c)
    restore(c)
    return result(True, len(rows), **c)


def docs_bronze(db):
    docs = json.loads(Path("/seed/documents.json").read_text())
    rev = digest(docs)
    t = delta("bronze/documents")
    if (
        t
        and t.to_pyarrow_table(columns=["revision", "seq"])
        .sort_by("seq")[-1:]["revision"][0]
        .as_py()
        == rev
    ):
        return result(False)
    record = dict(revision=rev, seq=t.version() + 1 if t else 0, content=json.dumps(docs))
    store("bronze/documents", pa.Table.from_pylist([record]), True)
    return result(True, len(docs))


def docs_silver(db):
    latest = read("bronze/documents").sort_by("seq").to_pylist()[-1]
    if get("manifests/doc-silver.json").get("seq") == latest["seq"]:
        return result(False)
    keys = ["id", "title", "content", "category", "min_role"]
    docs = [{k: str(doc.get(k) or "") for k in keys} for doc in json.loads(latest["content"])]
    store(
        "silver/documents",
        pa.Table.from_pylist(docs, schema=pa.schema([(k, pa.string()) for k in keys])),
    )
    put("manifests/doc-silver.json", dict(seq=latest["seq"]))
    return result(True, len(docs))


def docs_embed(db):
    vs = gate(db, True)
    docs = read("silver/documents").to_pylist()
    if qdrant("GET", "") is None:
        qdrant("PUT", "", dict(vectors=dict(size=384, distance="Cosine")))
    elif get("manifests/indexed.json").get("versions") == vs:
        return result(False)
    for field in ["doc_id", "category", "min_role"]:
        qdrant("PUT", "/index?wait=true", dict(field_name=field, field_schema="keyword"))
    ids = []
    for i in range(0, len(docs), 16):
        batch = docs[i : i + 16]
        vectors = embed([x["title"] + ". " + x["content"] for x in batch])
        points = []
        for doc, v in zip(batch, vectors):
            key = str(uuid.uuid5(uuid.NAMESPACE_DNS, doc["id"]))
            ids.append(key)
            points.append(dict(id=key, vector=v, payload=dict(**doc, doc_id=doc["id"])))
        qdrant("PUT", "/points?wait=true", dict(points=points))
    qdrant("POST", "/points/delete?wait=true", {"filter": {"must_not": [{"has_id": ids}]}})
    put("manifests/indexed.json", dict(versions=vs))
    return result(True, len(ids))


steps = {
    f.__name__: f for f in [bronze, silver, gold, publish, docs_bronze, docs_silver, docs_embed]
}


class Run(BaseModel):
    airflow_run_id: str


@app.post("/steps/{name}", dependencies=auth)
def step(name: str, body: Run):
    if name not in steps and name not in ("contract", "docs_contract"):
        raise HTTPException(404)
    run = str(uuid.uuid4())

    def event(state, n=0):
        now = datetime.now(timezone.utc)
        obj = dict(
            eventTime=now.isoformat(),
            eventType=state,
            producer="https://github.com/dacnghia-lx",
            schemaURL="https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent",
            job=dict(namespace="vin-day28", name=name),
            run=dict(runId=run),
            airflow_run_id=body.airflow_run_id,
            outputs=[
                dict(
                    namespace="s3://lake",
                    name=name,
                    outputFacets=dict(outputStatistics=dict(rowCount=n)),
                )
            ],
        )
        put(f"lineage/{now:%Y%m%d}/{time.time_ns()}-{run}.json", obj)

    with lock:
        event("START")
        try:
            with duckdb.connect(config={"threads": 2}) as db:
                out = (
                    steps[name](db) if name in steps else validate(db, name.startswith("docs"), run)
                )
            event("COMPLETE", out["rows"])
            counts.labels(name, "ok").inc()
            return out
        except Exception as err:
            event("FAIL")
            counts.labels(name, "failed" if isinstance(err, HTTPException) else "error").inc()
            raise


@app.get("/publication", dependencies=auth)
def publication():
    return get(manifest)


@app.get("/facts/{account_id}", dependencies=auth)
def facts(account_id: str):
    m = get(manifest)
    if m:
        for row in read("gold/account_facts", m["gold_version"]).to_pylist():
            if row["account_id"] == account_id:
                return dict(**row, gold_version=m["gold_version"])
    raise HTTPException(404)


@app.get("/gold/{view}", dependencies=auth)
def summary(view: str):
    m = get(manifest)
    if view not in ("account_facts", "region_summary") or not m:
        raise HTTPException(404)
    v = m["region_version" if view == "region_summary" else "gold_version"]
    return dict(gold_version=m["gold_version"], rows=read("gold/" + view, v).to_pylist())


@app.get("/tables", dependencies=auth)
def describe():
    names = [
        "bronze/cdc",
        "bronze/documents",
        "silver/documents",
        "gold/account_facts",
        "gold/region_summary",
    ]
    names.extend("silver/" + n for n in tables)
    return {
        name: dict(version=t.version(), rows=t.to_pyarrow_table().num_rows)
        for name in names
        if (t := delta(name))
    }


@app.get("/lineage/events", dependencies=auth)
def events(limit: int = Query(10, ge=1, le=100)):
    pages = s3.get_paginator("list_objects_v2").paginate(Bucket="lake", Prefix="lineage/")
    keys = [x["Key"] for page in pages for x in page.get("Contents", [])]
    return [get(k) for k in reversed(keys[-limit:])]

import httpx

config = {
    "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
    "database.hostname": "postgres",
    "database.port": "5432",
    "database.user": "cdc",
    "database.password": "${env:CDC_PASSWORD}",
    "database.dbname": "capstone",
    "plugin.name": "pgoutput",
    "publication.name": "day28_publication",
    "publication.autocreate.mode": "disabled",
    "slot.name": "vin_day28",
    "table.include.list": "crm.accounts,erp.orders,erp.credit_requests",
    "topic.prefix": "vin",
    "snapshot.mode": "initial",
}
for part in ("key", "value"):
    config[part + ".converter"] = "org.apache.kafka.connect.json.JsonConverter"
    config[part + ".converter.schemas.enable"] = "false"
url = "http://connect:8083/connectors/day28"
httpx.put(url + "/config", json=config, timeout=60).raise_for_status()
if httpx.get(url + "/status").status_code == 200:
    httpx.post(url + "/restart?includeTasks=true&onlyFailed=true").raise_for_status()

# Databricks notebook source
# MAGIC %md
# MAGIC # Quick Test: Read dim.dimdate from OneLake via ABFSS

# COMMAND ----------

import requests

WORKSPACE_ID = "91b2dca3-5729-4e7d-a473-bfeb85c16aa1"
LAKEHOUSE_ID = "5df617b4-324c-4132-8bf0-5991ba528741"
ONELAKE_ENDPOINT = "onelake.dfs.fabric.microsoft.com"

SPN_CLIENT_ID = dbutils.secrets.get(scope="onelake-secrets", key="spn-client-id")
SPN_CLIENT_SECRET = dbutils.secrets.get(scope="onelake-secrets", key="spn-client-secret")
TENANT_ID = dbutils.secrets.get(scope="onelake-secrets", key="spn-tenant-id")

LAKEHOUSE_TABLES_PATH = f"abfss://{WORKSPACE_ID}@{ONELAKE_ENDPOINT}/{LAKEHOUSE_ID}/Tables/"

# Configure SPN auth
spark.conf.set(f"fs.azure.account.auth.type.{ONELAKE_ENDPOINT}", "OAuth")
spark.conf.set(f"fs.azure.account.oauth.provider.type.{ONELAKE_ENDPOINT}", "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider")
spark.conf.set(f"fs.azure.account.oauth2.client.id.{ONELAKE_ENDPOINT}", SPN_CLIENT_ID)
spark.conf.set(f"fs.azure.account.oauth2.client.secret.{ONELAKE_ENDPOINT}", SPN_CLIENT_SECRET)
spark.conf.set(f"fs.azure.account.oauth2.client.endpoint.{ONELAKE_ENDPOINT}", f"https://login.microsoftonline.com/{TENANT_ID}/oauth2/token")
print("Auth configured")

# COMMAND ----------

# Step 1: List top-level items in Tables/
print("=== Listing Tables/ folder ===")
for f in dbutils.fs.ls(LAKEHOUSE_TABLES_PATH):
    print(f"  {f.name}  (size={f.size})")

# COMMAND ----------

# Step 2: List contents of dim/ subfolder
print("=== Listing Tables/dim/ ===")
try:
    for f in dbutils.fs.ls(f"{LAKEHOUSE_TABLES_PATH}dim/"):
        print(f"  {f.name}  (size={f.size})")
except Exception as e:
    print(f"Error: {e}")
    # Try without subfolder — maybe tables are flat
    print("\n=== Trying flat structure — looking for dimdate directly ===")
    for f in dbutils.fs.ls(LAKEHOUSE_TABLES_PATH):
        if "dim" in f.name.lower():
            print(f"  {f.name}  (size={f.size})")

# COMMAND ----------

# Step 3: Read dim/dimdate via direct ABFSS
print("=== Reading dim/dimdate ===")
try:
    df = spark.read.format("delta").load(f"{LAKEHOUSE_TABLES_PATH}dim/dimdate")
    print(f"Columns: {len(df.columns)} -> {df.columns}")
    df.show(5, truncate=False)
except Exception as e:
    print(f"Error with dim/dimdate: {e}")
    # Fallback: try flat path
    try:
        df = spark.read.format("delta").load(f"{LAKEHOUSE_TABLES_PATH}dimdate")
        print(f"Columns (flat): {len(df.columns)} -> {df.columns}")
        df.show(5, truncate=False)
    except Exception as e2:
        print(f"Error with flat dimdate: {e2}")

# COMMAND ----------

# Step 4: Delta Table API — get table details
def get_storage_token():
    token_url = f"https://login.microsoftonline.com/{TENANT_ID}/oauth2/v2.0/token"
    resp = requests.post(token_url, data={
        "grant_type": "client_credentials",
        "client_id": SPN_CLIENT_ID,
        "client_secret": SPN_CLIENT_SECRET,
        "scope": "https://storage.azure.com/.default"
    })
    resp.raise_for_status()
    return resp.json()["access_token"]

TABLE_API_DELTA_BASE = "https://onelake.table.fabric.microsoft.com/delta"
TABLE_API_ICEBERG_BASE = "https://onelake.table.fabric.microsoft.com/iceberg"
token = get_storage_token()

print("=== Delta Table API: dim.dimdate ===")
full_name = f"{LAKEHOUSE_ID}.dim.dimdate"
url = f"{TABLE_API_DELTA_BASE}/{WORKSPACE_ID}/{LAKEHOUSE_ID}/api/2.1/unity-catalog/tables/{full_name}"
resp = requests.get(url, headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"})
print(f"Status: {resp.status_code}")
if resp.ok:
    data = resp.json()
    print(f"Table: {data.get('schema_name')}.{data['name']}")
    print(f"Format: {data.get('data_source_format')}")
    print(f"Location: {data.get('storage_location')}")
    for col in data.get('columns', []):
        print(f"  - {col['name']} ({col.get('type_name')})")
else:
    print(f"Error: {resp.text[:500]}")

# COMMAND ----------

# Step 5: Iceberg Table API — get table metadata
print("=== Iceberg Table API: dim.dimdate ===")
warehouse = f"{WORKSPACE_ID}/{LAKEHOUSE_ID}"
# Get prefix
cfg_resp = requests.get(f"{TABLE_API_ICEBERG_BASE}/v1/config", params={"warehouse": warehouse}, headers={"Authorization": f"Bearer {token}"})
prefix = warehouse
if cfg_resp.ok:
    prefix = cfg_resp.json().get("overrides", {}).get("prefix", warehouse)

irc_url = f"{TABLE_API_ICEBERG_BASE}/v1/{prefix}/namespaces/dim/tables/dimdate"
irc_resp = requests.get(irc_url, headers={"Authorization": f"Bearer {token}"})
print(f"Status: {irc_resp.status_code}")
if irc_resp.ok:
    meta = irc_resp.json().get("metadata", {})
    print(f"Format version: {meta.get('format-version')}")
    print(f"Location: {meta.get('location')}")
    for schema in meta.get('schemas', []):
        for field in schema.get('fields', []):
            print(f"  - {field['name']} ({field['type']})")
else:
    print(f"Error: {irc_resp.text[:500]}")

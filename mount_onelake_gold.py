# Databricks notebook source
# MAGIC %md
# MAGIC # Access OneLake Lakehouse "GoldLH" from Databricks
# MAGIC
# MAGIC This notebook provides **three methods** to access the Fabric OneLake Lakehouse **GoldLH**
# MAGIC from workspace `91b2dca3-5729-4e7d-a473-bfeb85c16aa1` using a **Service Principal (Entra ID App Registration)**:
# MAGIC
# MAGIC | Method | Protocol | Best For |
# MAGIC |---|---|---|
# MAGIC | **1. ABFSS Endpoint** | `abfss://` (ADLS Gen2 compatible) | Reading/writing Delta files, bulk data access, ETL pipelines |
# MAGIC | **2. OneLake Delta Table API** | REST (Unity Catalog compatible) | Schema/table discovery, metadata reads, Unity Catalog integration |
# MAGIC | **3. OneLake Iceberg Table API** | REST (IRC standard) | Cross-engine catalog, Iceberg-compatible reads |
# MAGIC
# MAGIC **Prerequisites:**
# MAGIC 1. An **Entra ID App Registration** (Service Principal) with Azure Storage API permission.
# MAGIC 2. The SPN must be granted **Contributor** (or Viewer) access to the Fabric workspace.
# MAGIC 3. Client ID, Client Secret, and Tenant ID stored in Databricks **Secret Scope** `onelake-secrets`.
# MAGIC 4. In Fabric Admin Portal, OneLake external access must be allowed.
# MAGIC 5. **Service principals can access Fabric APIs** must be enabled in the Fabric Admin Portal.
# MAGIC 6. For Iceberg Table API: Delta-to-Iceberg conversion must be enabled in the Fabric tenant/workspace.
# MAGIC
# MAGIC **Reference:** [OneLake Table APIs Overview](https://learn.microsoft.com/en-us/fabric/onelake/table-apis/table-apis-overview)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration

# COMMAND ----------

import requests, json

# OneLake / Fabric configuration
WORKSPACE_ID = "91b2dca3-5729-4e7d-a473-bfeb85c16aa1"
LAKEHOUSE_NAME = "GoldLH"
LAKEHOUSE_ID = "5df617b4-324c-4132-8bf0-5991ba528741"
ONELAKE_ENDPOINT = "onelake.dfs.fabric.microsoft.com"

# ──────────────────────────────────────────────
# Service Principal credentials from Databricks Secrets
# Scope: onelake-secrets (keys: spn-client-id, spn-client-secret, spn-tenant-id)
# ──────────────────────────────────────────────
SPN_CLIENT_ID = dbutils.secrets.get(scope="onelake-secrets", key="spn-client-id")
SPN_CLIENT_SECRET = dbutils.secrets.get(scope="onelake-secrets", key="spn-client-secret")
TENANT_ID = dbutils.secrets.get(scope="onelake-secrets", key="spn-tenant-id")

print(f"✅ Loaded SPN credentials from secret scope 'onelake-secrets'")
print(f"   Client ID:  {SPN_CLIENT_ID[:8]}...{SPN_CLIENT_ID[-4:]}")
print(f"   Tenant ID:  {TENANT_ID}")

# ──────────────────────────────────────────────
# ABFSS Endpoint paths (file-level Delta access)
# Using the Lakehouse GUID instead of name — more reliable and name-change-proof.
# OneLake supports: abfss://<workspaceId>@onelake.dfs.fabric.microsoft.com/<itemId>/Tables/
# ──────────────────────────────────────────────
LAKEHOUSE_TABLES_PATH = f"abfss://{WORKSPACE_ID}@{ONELAKE_ENDPOINT}/{LAKEHOUSE_ID}/Tables/"
LAKEHOUSE_FILES_PATH = f"abfss://{WORKSPACE_ID}@{ONELAKE_ENDPOINT}/{LAKEHOUSE_ID}/Files/"

# ──────────────────────────────────────────────
# OneLake Table API endpoints
# Docs: https://learn.microsoft.com/en-us/fabric/onelake/table-apis/table-apis-overview
# ──────────────────────────────────────────────
TABLE_API_DELTA_BASE = "https://onelake.table.fabric.microsoft.com/delta"
TABLE_API_ICEBERG_BASE = "https://onelake.table.fabric.microsoft.com/iceberg"

# Mount points in DBFS
MOUNT_POINT_TABLES = "/mnt/fabric_gold/Tables"
MOUNT_POINT_FILES = "/mnt/fabric_gold/Files"

def get_storage_token():
    """Get an access token for Azure Storage / OneLake using Service Principal (client credentials flow).
    This token works for both ABFSS and OneLake Table APIs."""
    token_url = f"https://login.microsoftonline.com/{TENANT_ID}/oauth2/v2.0/token"
    resp = requests.post(token_url, data={
        "grant_type": "client_credentials",
        "client_id": SPN_CLIENT_ID,
        "client_secret": SPN_CLIENT_SECRET,
        "scope": "https://storage.azure.com/.default"
    })
    resp.raise_for_status()
    return resp.json()["access_token"]

print("=" * 60)
print("ABFSS Endpoint (file-level access):")
print(f"  Tables: {LAKEHOUSE_TABLES_PATH}")
print(f"  Files:  {LAKEHOUSE_FILES_PATH}")
print()
print("OneLake Delta Table API:")
print(f"  Base URL: {TABLE_API_DELTA_BASE}")
print(f"  Scope:    {WORKSPACE_ID}/{LAKEHOUSE_ID}")
print()
print("OneLake Iceberg Table API (IRC):")
print(f"  Base URL: {TABLE_API_ICEBERG_BASE}")
print(f"  Scope:    {WORKSPACE_ID}/{LAKEHOUSE_ID}")
print("=" * 60)

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC # METHOD 1: ABFSS Endpoint (File-Level Delta Access)
# MAGIC
# MAGIC Access OneLake data directly through the ABFS protocol — reads/writes Delta Lake files.
# MAGIC Best for: ETL pipelines, bulk reads, Spark DataFrame operations, writing back to OneLake.

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1a. Direct ABFSS Access (Recommended — No Mount Needed)
# MAGIC
# MAGIC Uses the Service Principal (client credentials) to authenticate to OneLake via ABFSS.

# COMMAND ----------

# Configure Spark to use Service Principal for OneLake (Client Credentials flow)
spark.conf.set(f"fs.azure.account.auth.type.{ONELAKE_ENDPOINT}", "OAuth")
spark.conf.set(f"fs.azure.account.oauth.provider.type.{ONELAKE_ENDPOINT}", "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider")
spark.conf.set(f"fs.azure.account.oauth2.client.id.{ONELAKE_ENDPOINT}", SPN_CLIENT_ID)
spark.conf.set(f"fs.azure.account.oauth2.client.secret.{ONELAKE_ENDPOINT}", SPN_CLIENT_SECRET)
spark.conf.set(f"fs.azure.account.oauth2.client.endpoint.{ONELAKE_ENDPOINT}", f"https://login.microsoftonline.com/{TENANT_ID}/oauth2/token")
print(f"✅ ABFSS OAuth config set (SPN client_id={SPN_CLIENT_ID[:8]}..., tenant={TENANT_ID})")

# Test direct access - list files in the lakehouse Tables folder
try:
    files = dbutils.fs.ls(LAKEHOUSE_TABLES_PATH)
    print("✅ Direct access to OneLake Tables successful!")
    print(f"Found {len(files)} items:")
    for f in files:
        print(f"  - {f.name} (size: {f.size})")
except Exception as e:
    print(f"❌ Direct access failed: {e}")
    print("Ensure the SPN has Contributor access to the Fabric workspace.")

# COMMAND ----------

# Test direct access - list files in the lakehouse Files folder
try:
    files = dbutils.fs.ls(LAKEHOUSE_FILES_PATH)
    print("✅ Direct access to OneLake Files successful!")
    print(f"Found {len(files)} items:")
    for f in files:
        print(f"  - {f.name} (size: {f.size})")
except Exception as e:
    print(f"❌ Direct access failed: {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1b. Mount OneLake to DBFS (ABFSS)
# MAGIC
# MAGIC This creates persistent mount points so all users/notebooks on this cluster can access
# MAGIC the lakehouse data via `/mnt/fabric_gold/Tables` and `/mnt/fabric_gold/Files`.

# COMMAND ----------

# Service Principal configuration for mount (Client Credentials flow)
configs = {
    "fs.azure.account.auth.type": "OAuth",
    "fs.azure.account.oauth.provider.type": "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider",
    "fs.azure.account.oauth2.client.id": SPN_CLIENT_ID,
    "fs.azure.account.oauth2.client.secret": SPN_CLIENT_SECRET,
    "fs.azure.account.oauth2.client.endpoint": f"https://login.microsoftonline.com/{TENANT_ID}/oauth2/token",
}

def mount_onelake(source_path, mount_point, configs):
    """Mount an OneLake path to a DBFS mount point (non-fatal)."""
    # Check if already mounted
    existing_mounts = [m.mountPoint for m in dbutils.fs.mounts()]
    if mount_point in existing_mounts:
        print(f"⚠️  {mount_point} is already mounted. Unmounting first...")
        dbutils.fs.unmount(mount_point)

    try:
        dbutils.fs.mount(
            source=source_path,
            mount_point=mount_point,
            extra_configs=configs
        )
        print(f"✅ Successfully mounted {source_path}")
        print(f"   → {mount_point}")

        # Verify by listing contents
        files = dbutils.fs.ls(mount_point)
        print(f"   Found {len(files)} items at mount point.")
        for f in files[:10]:  # Show first 10
            print(f"     - {f.name}")
    except Exception as e:
        print(f"⚠️  Mount failed (non-fatal): {e}")
        print("   → Direct ABFSS access (section 1a) is still available.")

# COMMAND ----------

# Mount the Tables folder (non-fatal — continues on failure)
mount_onelake(LAKEHOUSE_TABLES_PATH, MOUNT_POINT_TABLES, configs)

# COMMAND ----------

# Mount the Files folder (non-fatal — continues on failure)
mount_onelake(LAKEHOUSE_FILES_PATH, MOUNT_POINT_FILES, configs)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verify Mounts

# COMMAND ----------

# List all current mounts
display(dbutils.fs.mounts())

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC # METHOD 2: OneLake Delta Table API (Unity Catalog Compatible)
# MAGIC
# MAGIC Access the lakehouse table metadata through the **OneLake Delta Table API** REST endpoint.
# MAGIC This API is compatible with the **Unity Catalog API open standard** and uses the same
# MAGIC `https://storage.azure.com/` token audience as ABFSS.
# MAGIC
# MAGIC - **Endpoint:** `https://onelake.table.fabric.microsoft.com/delta`
# MAGIC - **Docs:** [Delta Table API Overview](https://learn.microsoft.com/en-us/fabric/onelake/table-apis/delta-table-apis-overview)
# MAGIC - **Operations:** List schemas, List tables, Get table, Schema/Table exists

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2a. List Schemas via Delta Table API

# COMMAND ----------

# Get a storage token (same audience for ABFSS and Table APIs)
table_api_token = get_storage_token()
print("✅ Obtained access token for OneLake Table APIs")

# List schemas in the lakehouse
try:
    schemas_url = f"{TABLE_API_DELTA_BASE}/{WORKSPACE_ID}/{LAKEHOUSE_ID}/api/2.1/unity-catalog/schemas"
    schemas_resp = requests.get(
        schemas_url,
        params={"catalog_name": LAKEHOUSE_ID},
        headers={"Authorization": f"Bearer {table_api_token}", "Content-Type": "application/json"}
    )
    schemas_resp.raise_for_status()
    schemas_data = schemas_resp.json()
    print("📋 Schemas in lakehouse via Delta Table API:")
    for s in schemas_data.get("schemas", []):
        print(f"  📁 {s['name']} (full: {s.get('full_name', '')})")
except Exception as e:
    print(f"❌ Delta Table API - List schemas failed: {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2b. List Tables via Delta Table API

# COMMAND ----------

# List tables across ALL schemas discovered above
try:
    schemas_url2 = f"{TABLE_API_DELTA_BASE}/{WORKSPACE_ID}/{LAKEHOUSE_ID}/api/2.1/unity-catalog/schemas"
    schemas_resp2 = requests.get(
        schemas_url2,
        params={"catalog_name": LAKEHOUSE_ID},
        headers={"Authorization": f"Bearer {table_api_token}", "Content-Type": "application/json"}
    )
    schemas_resp2.raise_for_status()
    all_schemas = [s["name"] for s in schemas_resp2.json().get("schemas", [])]
    print("\U0001f4cb Tables in lakehouse via Delta Table API (all schemas):")
    total_tables = 0
    for schema_name in all_schemas:
        tables_url = f"{TABLE_API_DELTA_BASE}/{WORKSPACE_ID}/{LAKEHOUSE_ID}/api/2.1/unity-catalog/tables"
        tables_resp = requests.get(
            tables_url,
            params={"catalog_name": LAKEHOUSE_ID, "schema_name": schema_name},
            headers={"Authorization": f"Bearer {table_api_token}", "Content-Type": "application/json"}
        )
        tables_resp.raise_for_status()
        tables_data = tables_resp.json()
        schema_tables = tables_data.get("tables", [])
        if schema_tables:
            print(f"\n  \U0001f4c1 Schema: {schema_name} ({len(schema_tables)} tables)")
            for t in schema_tables:
                print(f"    \U0001f4ca {t['schema_name']}.{t['name']}  (format: {t.get('data_source_format', 'N/A')})")
                total_tables += 1
        else:
            print(f"\n  \U0001f4c1 Schema: {schema_name} (empty)")
    print(f"\n\u2705 Total: {total_tables} tables across {len(all_schemas)} schemas")
except Exception as e:
    print(f"❌ Delta Table API - List tables failed: {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC # METHOD 3: OneLake Iceberg Table API (IRC Standard)
# MAGIC
# MAGIC Access the lakehouse tables using the **Iceberg REST Catalog (IRC)** standard API.
# MAGIC This enables cross-engine compatibility (Spark, PyIceberg, Snowflake, DuckDB, etc.).
# MAGIC
# MAGIC - **Endpoint:** `https://onelake.table.fabric.microsoft.com/iceberg`
# MAGIC - **Docs:** [Iceberg Table API Overview](https://learn.microsoft.com/en-us/fabric/onelake/table-apis/iceberg-table-apis-overview)
# MAGIC - **Prerequisite:** Delta-to-Iceberg conversion must be enabled in the Fabric tenant/workspace.
# MAGIC - **Operations:** Get config, List namespaces, List tables, Get table

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3a. Get IRC Configuration & List Namespaces

# COMMAND ----------

# Get Iceberg REST Catalog configuration
warehouse = f"{WORKSPACE_ID}/{LAKEHOUSE_ID}"

try:
    config_url = f"{TABLE_API_ICEBERG_BASE}/v1/config"
    config_resp = requests.get(
        config_url,
        params={"warehouse": warehouse},
        headers={"Authorization": f"Bearer {table_api_token}"}
    )
    config_resp.raise_for_status()
    irc_config = config_resp.json()
    irc_prefix = irc_config.get("overrides", {}).get("prefix", warehouse)
    print(f"✅ IRC Config retrieved. Prefix: {irc_prefix}")
    print(f"   Supported endpoints: {irc_config.get('endpoints', [])}")
except Exception as e:
    irc_prefix = warehouse
    print(f"⚠️  IRC Config failed (using default prefix): {e}")

# List namespaces (schemas)
try:
    ns_url = f"{TABLE_API_ICEBERG_BASE}/v1/{irc_prefix}/namespaces"
    ns_resp = requests.get(
        ns_url,
        headers={"Authorization": f"Bearer {table_api_token}"}
    )
    ns_resp.raise_for_status()
    ns_data = ns_resp.json()
    print(f"\n📋 Namespaces (schemas) via Iceberg REST Catalog:")
    for ns in ns_data.get("namespaces", []):
        print(f"  📁 {ns}")
except Exception as e:
    print(f"❌ IRC List namespaces failed: {e}")
    print("   Ensure Delta-to-Iceberg conversion is enabled in the Fabric admin portal.")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3b. List Tables via Iceberg REST Catalog

# COMMAND ----------

# List tables across ALL namespaces discovered above
try:
    ns_url2 = f"{TABLE_API_ICEBERG_BASE}/v1/{irc_prefix}/namespaces"
    ns_resp2 = requests.get(ns_url2, headers={"Authorization": f"Bearer {table_api_token}"})
    ns_resp2.raise_for_status()
    all_namespaces = [ns[0] if isinstance(ns, list) else ns for ns in ns_resp2.json().get("namespaces", [])]
    print("\U0001f4cb Tables via Iceberg REST Catalog (all namespaces):")
    total_irc_tables = 0
    for ns_name in all_namespaces:
        irc_tables_url = f"{TABLE_API_ICEBERG_BASE}/v1/{irc_prefix}/namespaces/{ns_name}/tables"
        irc_tables_resp = requests.get(
            irc_tables_url,
            headers={"Authorization": f"Bearer {table_api_token}"}
        )
        irc_tables_resp.raise_for_status()
        irc_tables_data = irc_tables_resp.json()
        ns_tables = irc_tables_data.get("identifiers", [])
        if ns_tables:
            print(f"\n  \U0001f4c1 Namespace: {ns_name} ({len(ns_tables)} tables)")
            for tbl in ns_tables:
                ns_display = tbl.get('namespace', [''])
                if isinstance(ns_display, list):
                    ns_display = ns_display[0] if ns_display else ''
                print(f"    \U0001f4ca {ns_display}.{tbl['name']}")
                total_irc_tables += 1
        else:
            print(f"\n  \U0001f4c1 Namespace: {ns_name} (empty)")
    print(f"\n\u2705 Total: {total_irc_tables} tables across {len(all_namespaces)} namespaces")
except Exception as e:
    print(f"❌ IRC List tables failed: {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC # Summary: When to Use Which?
# MAGIC
# MAGIC | Feature | ABFSS Endpoint | Delta Table API | Iceberg Table API |
# MAGIC |---|---|---|---|
# MAGIC | **Protocol** | `abfss://` (ADLS Gen2) | REST (Unity Catalog) | REST (IRC standard) |
# MAGIC | **Data Access** | Full read/write | Metadata only (read) | Metadata only (read) |
# MAGIC | **Format** | Delta Lake files | Unity Catalog JSON | Iceberg metadata |
# MAGIC | **Schema Discovery** | Manual (`dbutils.fs.ls`) | `list-schemas` / `list-tables` | `list-namespaces` / `list-tables` |
# MAGIC | **Cross-Engine** | Databricks/Spark only | Unity Catalog clients | Snowflake, DuckDB, PyIceberg, Spark |
# MAGIC | **Write Support** | Yes (Delta write) | No (read-only today) | No (read-only today) |
# MAGIC | **Token Audience** | `https://storage.azure.com/` | `https://storage.azure.com/` | `https://storage.azure.com/` |
# MAGIC | **Best For** | ETL, bulk load, data engineering | Metadata discovery, UC integration | Cross-engine catalog, Iceberg reads |

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cleanup (Optional)
# MAGIC
# MAGIC Uncomment and run the cells below to unmount.

# COMMAND ----------

# dbutils.fs.unmount(MOUNT_POINT_TABLES)
# dbutils.fs.unmount(MOUNT_POINT_FILES)
# print("Mounts removed.")

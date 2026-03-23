# 🔗 Fabric ↔ Databricks · OneLake Gold Access

> **Connect Azure Databricks to a Microsoft Fabric OneLake Lakehouse using a Service Principal — then read Delta and Iceberg tables seamlessly.**

---

## ✨ What's Inside

| File | Purpose |
|---|---|
| `mount_onelake_gold.py` | Databricks notebook — authenticates via SPN and exposes the **GoldLH** lakehouse through ABFSS, Delta Table API, and Iceberg Table API |
| `deploy_and_run.ps1` | PowerShell script — automates the full deploy-and-run lifecycle on Databricks (auth → cluster → import → execute) |
| `test_read_dimdate.py` | Databricks notebook — quick smoke test that reads `dim.dimdate` via all three access methods |

---

## 🏗️ Architecture

```
┌──────────────────┐       ABFSS / REST        ┌──────────────────────────┐
│  Azure Databricks │ ◄─────────────────────── │  Microsoft Fabric        │
│                    │    Service Principal      │  OneLake (GoldLH)        │
│  • Spark (Delta)   │    (Entra ID)             │  • Delta Tables          │
│  • DBFS Mounts     │                           │  • Files                 │
└──────────────────┘                            └──────────────────────────┘
```

**Three access methods are provided:**

| # | Method | Protocol | Best For |
|---|---|---|---|
| 1 | **ABFSS Endpoint** | `abfss://` (ADLS Gen2) | ETL pipelines, bulk reads/writes, Spark DataFrames |
| 2 | **OneLake Delta Table API** | REST (Unity Catalog) | Schema discovery, metadata reads |
| 3 | **OneLake Iceberg Table API** | REST (IRC) | Cross-engine catalog, Iceberg-compatible reads |

---

## 📋 Prerequisites

- **Azure Databricks** workspace (14.3+ runtime recommended)
- **Microsoft Fabric** workspace with a Lakehouse (`GoldLH`)
- **Entra ID App Registration** (Service Principal) with:
  - Azure Storage API permission
  - **Contributor** role on the Fabric workspace
- **Databricks Secret Scope** `onelake-secrets` containing:
  - `spn-client-id`
  - `spn-client-secret`
  - `spn-tenant-id`
- **Fabric Admin Portal** settings:
  - OneLake external access → **Allowed**
  - Service principals can access Fabric APIs → **Enabled**
  - *(For Iceberg)* Delta-to-Iceberg conversion → **Enabled**

---

## 🚀 Quick Start

### Option A — One-click deploy & run (recommended)

```powershell
# Authenticate, create cluster, import notebook, and run — all in one go
.\deploy_and_run.ps1
```

The script will:
1. Authenticate to Azure via device code flow
2. Acquire a Databricks access token
3. Create (or reuse) a single-node cluster
4. Import `mount_onelake_gold.py` to your Databricks workspace
5. Submit a notebook run and poll until completion

**Custom parameters:**

```powershell
.\deploy_and_run.ps1 `
    -DatabricksWorkspaceUrl "https://adb-xxxxx.azuredatabricks.net" `
    -ClusterName "MyCluster" `
    -AutoTerminationMinutes 15
```

### Option B — Manual import

1. Upload `mount_onelake_gold.py` to your Databricks workspace
2. Attach to a cluster with the Databricks runtime 14.3+
3. Run all cells

### Smoke Test

Upload and run `test_read_dimdate.py` — it will attempt to read `dim.dimdate` via ABFSS, Delta Table API, and Iceberg Table API and print results.

---

## 🔐 Security Notes

- Credentials are stored in **Databricks Secrets** — never hard-coded
- The Service Principal uses **client credentials flow** (OAuth 2.0)
- ABFSS paths use **Lakehouse GUIDs** instead of names for resilience against renames

---

## 📚 References

- [OneLake Table APIs Overview](https://learn.microsoft.com/en-us/fabric/onelake/table-apis/table-apis-overview)
- [Access OneLake from Databricks](https://learn.microsoft.com/en-us/fabric/onelake/onelake-access-databricks)
- [Databricks Secret Scopes](https://learn.microsoft.com/en-us/azure/databricks/security/secrets/secret-scopes)

---

<sub>Built for the Oracle → PostgreSQL / Fabric migration initiative.</sub>

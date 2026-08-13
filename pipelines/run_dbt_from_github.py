import os
import subprocess
import sys

# 1. CONFIGURATION (Updated with your credentials) 
REPO_URL = "https://github.com/Ahmed-Gomaa1/dbt_ecommerce.git"
PROJECT_DIR = "/tmp/dbt_ecommerce"
DATABRICKS_HOST = "adb-7405608348189132.12.azuredatabricks.net"
DATABRICKS_TOKEN = dbutils.secrets.get(scope="ecommerce-secrets", key="databricks-token")
SQL_WAREHOUSE_HTTP_PATH = "/sql/1.0/warehouses/abdee02f17d240fb"

# 2. CLONE OR PULL THE REPO
if os.path.exists(PROJECT_DIR):
    print("🔄 Pulling latest code from GitHub...")
    subprocess.run(["git", "-C", PROJECT_DIR, "pull", "origin", "main"])
else:
    print("📥 Cloning repo from GitHub...")
    subprocess.run(["git", "clone", REPO_URL, PROJECT_DIR])

# 3. INSTALL DBT
print("⚙️ Installing dbt-core and dbt-databricks...")
subprocess.run([sys.executable, "-m", "pip", "install", "dbt-core", "dbt-databricks", "--quiet"])

# 4. GENERATE PROFILES.YML (So dbt can connect to Databricks)
profiles_dir = os.path.expanduser("~/.dbt")
os.makedirs(profiles_dir, exist_ok=True)
with open(f"{profiles_dir}/profiles.yml", "w") as f:
    f.write(f"""
dbt_ecommerce:
  target: dev
  outputs:
    dev:
      type: databricks
      catalog: dbw_ecommerce_lakehouse_01
      schema: gold
      host: {DATABRICKS_HOST}
      http_path: {SQL_WAREHOUSE_HTTP_PATH}
      token: {DATABRICKS_TOKEN}
      threads: 4
    """)

# 5. RUN DBT MODELS AND TESTS
print("🚀 Running dbt models...")
os.chdir(PROJECT_DIR)
result_run = subprocess.run(["dbt", "run", "--target", "dev"], capture_output=True, text=True)
print(result_run.stdout)
if result_run.returncode != 0:
    print("❌ DBT RUN FAILED!")
    print(result_run.stderr)
    sys.exit(1)

print("🧪 Running dbt tests...")
result_test = subprocess.run(["dbt", "test", "--target", "dev"], capture_output=True, text=True)
print(result_test.stdout)
if result_test.returncode != 0:
    print("❌ DBT TESTS FAILED!")
    print(result_test.stderr)
    sys.exit(1)

print("✅ DBT PIPELINE COMPLETED SUCCESSFULLY!")
# RUNBOOK — running the application on the EC2 instance

End-to-end instructions that take a fresh Ubuntu instance to a loaded Doris warehouse with Superset
dashboards. **Every command runs on the instance over SSH**; the laptop is used only to copy the
project and, at the end, to open Superset in a browser.

For the benchmark suite (E0-E5), see [bench/runbook.md](bench/runbook.md) instead.

## 0. Before you start

| Requirement | Value |
|---|---|
| Instance | AWS EC2 `t3.large` (2 vCPU, 8 GB) or any 2+ vCPU / 8 GB machine |
| OS | Ubuntu 24.04 LTS or 26.04 LTS |
| Disk | **32 GiB** or more — the Doris and Superset images need roughly 10 GiB |
| JDK | OpenJDK **17** (Spark 3.5.1 does not support 21+) |
| Python | **3.10–3.12** |
| Docker | Docker Engine + Compose v2 |
| Inbound rules | `22` for SSH; optionally `8088` if you want to open Superset directly |

Ports on the instance: `8030` Doris FE UI, `9030` Doris MySQL protocol, `8040` Doris BE UI,
`8088` Superset.

Log in:

```bash
ssh -i ~/.ssh/<key>.pem ubuntu@<public-ip>
```

## 1. Get the project onto the instance

From your laptop (not on the instance):

```bash
rsync -avz -e "ssh -i ~/.ssh/<key>.pem" \
  --exclude venv --exclude .git --exclude 'data/' \
  --exclude doris-data --exclude superset-home \
  --exclude bench/results --exclude bench/figures \
  ./ ubuntu@<public-ip>:~/proj/
```

Then, on the instance:

```bash
cd ~/proj
ls            # README.md  RUNBOOK.md  spark_clean.py  spark_agg.py  doris/  bench/  online_retail.csv
```

## 2. System packages and Docker

```bash
sudo apt update
sudo apt install -y openjdk-17-jdk python3-venv python3-pip curl rsync
java -version            # must report 17
```

### 2.1 Docker

```bash
sudo apt update
sudo apt install -y docker.io docker-compose-v2
sudo systemctl enable --now docker
sudo usermod -aG docker "$USER"
newgrp docker

docker version --format '{{.Server.Version}}'
docker compose version
```

Doris needs a higher memory-map limit than the default:

```bash
sudo sysctl -w vm.max_map_count=2000000
```

`newgrp docker` only affects the current shell; log out and back in if `docker ps` still reports a
permission error. If `docker-compose-v2` is not available in your release, install the plugin
directly:

```bash
sudo mkdir -p /usr/local/lib/docker/cli-plugins
sudo curl -SL https://github.com/docker/compose/releases/latest/download/docker-compose-linux-x86_64 \
  -o /usr/local/lib/docker/cli-plugins/docker-compose
sudo chmod +x /usr/local/lib/docker/cli-plugins/docker-compose
docker compose version
```

## 3. Python environment

```bash
cd ~/proj
python3 -m venv venv
source venv/bin/activate
pip install -U pip
pip install -r requirements.txt
python -c "import pyspark, pandas, pyarrow, psutil, matplotlib; print('deps ok')"
```

If the machine ships Python 3.13 or newer (Ubuntu 26.04 has 3.14) the pinned wheels are unavailable;
create a 3.12 environment instead:

```bash
curl -LsSf https://astral.sh/uv/install.sh | sh
source "$HOME/.local/bin/env"
rm -rf venv && uv venv --python 3.12 venv
source venv/bin/activate
uv pip install -r requirements.txt
python -V                 # 3.12.x
```

## 4. Input data

`online_retail.csv` (48 MB) is included in the project directory. If it is missing, download it from
<https://www.kaggle.com/datasets/ulrikthygepedersen/online-retail-dataset> and place it next to
`spark_clean.py`.

```bash
ls -lh online_retail.csv     # ~48 MB
wc -l online_retail.csv      # 541910 lines (header + 541,909 rows)
```

## 5. Step 1 — Spark cleaning

```bash
cd ~/proj && source venv/bin/activate
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64

python spark_clean.py
```

Expected audit block:

```
raw rows       541,909
after dedupe   536,641
sales rows     524,873
returns rows    10,587
revenue        10631048.74
return value   893979.73
```

This writes `data/sales/` and `data/returns/` as Parquet.

## 6. Step 2 — Spark aggregation

```bash
python spark_agg.py
```

Expected output:

```
monthly rows: 302
daily rows: 4940
product rows: 65929
agg_month_country: rows=302 revenue=10631048.74 expected=10631048.74
agg_daily_hour_country: rows=4940 revenue=10631048.74 expected=10631048.74
agg_month_country_product: rows=65929 revenue=10246820.87 expected=10246820.87
```

The product table excludes special stock codes (postage, fees, adjustments), which is why its total
is lower than the sales total.

## 7. Start Doris and Superset

```bash
docker compose up -d
docker ps                      # both containers should be Up
```

The first start pulls roughly 10 GiB of images and takes several minutes. Wait until Doris answers:

```bash
for i in $(seq 1 40); do
  docker exec doris mysql -h127.0.0.1 -P9030 -uroot -e "select 1" >/dev/null 2>&1 \
    && echo "doris ready" && break
  sleep 3
done
```

## 8. Create the schema and load the warehouse

```bash
docker exec -i doris mysql -h127.0.0.1 -P9030 -uroot < doris/ddl.sql
bash doris/load_to_doris.sh
```

The loader truncates each table, streams the Parquet files, then verifies the row count and the sum
of a measure column. It must end with `all tables loaded and verified`, with:

```
sales 524873 | returns 10587 | agg_month_country 302
agg_daily_hour_country 4940 | agg_month_country_product 65929
```

## 9. Verify the warehouse

```bash
docker exec doris mysql -h127.0.0.1 -P9030 -uroot -e "
  select count(*) from retail.sales;
  select round(sum(revenue),2) from retail.agg_month_country;
  select count(*) from retail.agg_month_country_product;"
```

## 10. Superset

Superset needs a MySQL driver to reach Doris. Install it once inside the container and restart:

```bash
docker exec -u root superset pip install pymysql
docker restart superset
sleep 15
docker exec superset python -c "import pymysql; print('driver ok')"
```

> The container must be **running** for `docker exec` to work. If it reports `is not running`, start
> it first with `docker compose up -d superset` and wait ~20 s.

Check that the web server answers:

```bash
curl -s -o /dev/null -w '%{http_code}\n' http://localhost:8088/login/     # 200
```

### Opening the UI from your laptop

Two options, pick one:

**A. SSH tunnel (no security-group change)**

```bash
ssh -i ~/.ssh/<key>.pem -L 8088:localhost:8088 ubuntu@<public-ip>
# leave it open, then browse http://localhost:8088
```

**B. Open port 8088**

Add an inbound rule for TCP `8088` to the instance's security group and browse
`http://<public-ip>:8088`.

Sign in with `admin` / `123456` (created by `docker-compose.yaml`).

### Connect Superset to Doris

**Settings → Database Connections → + Database → MySQL**, SQLAlchemy URI:

```
mysql+pymysql://root@doris:9030/retail
```

`doris` is the container hostname on the Compose network; from the host use `127.0.0.1`.

### Suggested charts

| Chart | SQL |
|---|---|
| Monthly revenue | `SELECT year_month, SUM(revenue) AS revenue FROM agg_month_country GROUP BY year_month ORDER BY year_month` |
| Units by hour and weekday | `SELECT day_of_week, hour, SUM(units) AS units FROM agg_daily_hour_country GROUP BY day_of_week, hour` |
| Top 20 products | `SELECT stock_code, MAX(description) AS description, SUM(revenue) AS revenue FROM agg_month_country_product GROUP BY stock_code ORDER BY revenue DESC LIMIT 20` |

## 11. Stop or clean up

```bash
docker compose stop            # keep the data volumes
docker compose down -v         # also remove containers and volumes
```

`doris-data/` and `superset-home/` persist dashboard and warehouse state between runs. Do **not**
copy `doris-data/` between machines: BE metadata refers to tablets of the old node, which produces
`NOT_FOUND` or `no queryable replica` errors.

## Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| `getSubject is not supported` | JVM is 21 or newer | install JDK 17 and export `JAVA_HOME` |
| `ModuleNotFoundError: pyspark` | venv not active / wrong interpreter | `source venv/bin/activate`, run with `python` |
| `pyarrow ... build wheel` failure | Python 3.13+ | create a 3.12 venv (section 3) |
| `AnalysisException: Path does not exist: data/sales` | Spark step skipped | run `spark_clean.py`, then `spark_agg.py` |
| `docker: command not found` | Docker not installed | section 2.1 |
| `permission denied ... docker.sock` | user not in the docker group | `newgrp docker` or re-login |
| `container ... is not running` | container stopped | `docker compose up -d <service>` and wait |
| `(2013, Lost connection)` from Doris | FE not ready, or wrong port | wait for `select 1`; the MySQL port is **9030** |
| `no queryable replica` / `NOT_FOUND` | `doris-data/` copied from another machine | delete `doris-data/`, restart, reload |
| Superset cannot connect to Doris | driver missing in the container | `docker exec -u root superset pip install pymysql && docker restart superset` |
| Superset UI unreachable | port 8088 not open | use the SSH tunnel (section 10) or add the inbound rule |
| `no space left on device` | disk smaller than ~20 GiB | use a **32 GiB** volume, or `docker system prune -a` |

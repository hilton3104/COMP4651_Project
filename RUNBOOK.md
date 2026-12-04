# RUNBOOK — running the application on EC2 (Ubuntu 26.04)

Every command runs on the instance over SSH. The laptop is only used to copy the project and to open
Superset in a browser.

## 0. Instance

| Requirement | Value |
|---|---|
| Instance | AWS EC2 `t3.large` (2 vCPU, 8 GB) |
| OS | **Ubuntu 26.04 LTS** |
| Disk | **30 GiB** or more — the two images take about 6.5 GiB |
| Inbound | `22` (SSH); add `8088` only if you want to open Superset directly |

Ports: `8030` Doris FE UI, `9030` Doris MySQL, `8040` Doris BE UI, `8088` Superset.

```bash
ssh -i ~/.ssh/<key>.pem ubuntu@<public-ip>
```

## 1. Copy the project

From the laptop:

```bash
rsync -avz -e "ssh -i ~/.ssh/<key>.pem" \
  --exclude venv --exclude .git --exclude 'data/' \
  --exclude doris-data --exclude superset-home \
  ./ ubuntu@<public-ip>:~/proj/
```

## 2. System packages

```bash
sudo apt update
sudo apt install -y openjdk-17-jdk python3-venv python3-pip curl rsync \
                    docker.io docker-compose-v2
java -version                      # must be 17

sudo systemctl enable --now docker
sudo usermod -aG docker "$USER"
sudo sysctl -w vm.max_map_count=2000000
```

**Log out and back in** (or run `newgrp docker`) so the docker group applies; then check:

```bash
docker version --format '{{.Server.Version}}'
docker compose version
```

## 3. Python environment

Ubuntu 26.04 ships Python 3.14, which has no wheels for the pinned packages, so create a 3.12 venv:

```bash
curl -LsSf https://astral.sh/uv/install.sh | sh
source "$HOME/.local/bin/env"
cd ~/proj
uv venv --python 3.12 venv
source venv/bin/activate
uv pip install -r requirements.txt
python -V                          # 3.12.x
```

## 4. Data

`online_retail.csv` (48 MB) is already in the project. If missing, download it from
<https://www.kaggle.com/datasets/ulrikthygepedersen/online-retail-dataset> and put it next to
`spark_clean.py`.

## 5. Spark cleaning

```bash
cd ~/proj && source venv/bin/activate
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
python spark_clean.py
```

Expected tail of the output:

```
=== audit ===
raw rows       541,909
after dedupe   536,641
sales rows     524,873
returns rows    10,587
revenue        10631048.74
units          5,572,415
orders         19,959
customers      4,338
return value   893979.73
read back      rows 524,873 revenue 10631048.74
```

## 6. Spark aggregation

```bash
python spark_agg.py
```

Expected last three lines:

```
agg_month_country: rows=302 revenue=10631048.74 expected=10631048.74
agg_daily_hour_country: rows=4,940 revenue=10631048.74 expected=10631048.74
agg_month_country_product: rows=65,929 revenue=10246820.87 expected=10246820.87
```

## 7. Start Doris and Superset

**Create the Superset home directory first** and give it to UID 1000. Without this the Superset
container exits with `unable to open database file`:

```bash
cd ~/proj
mkdir -p superset-home
sudo chown -R 1000:1000 superset-home

docker compose up -d
```

First start pulls about 6.5 GiB and takes a few minutes. Wait for Doris:

```bash
for i in $(seq 1 40); do
  docker exec doris mysql -h127.0.0.1 -P9030 -uroot -e "select 1" >/dev/null 2>&1 \
    && echo "doris ready" && break
  sleep 3
done
```

## 8. Create the schema and load

```bash
docker exec -i doris mysql -h127.0.0.1 -P9030 -uroot < doris/ddl.sql
bash doris/load_to_doris.sh
```

Must end with `all tables loaded and verified`; per table: `sales 524873`, `returns 10587`,
`agg_month_country 302`, `agg_daily_hour_country 4940`, `agg_month_country_product 65929`.

## 9. Check the warehouse

```bash
docker exec doris mysql -h127.0.0.1 -P9030 -uroot -e "
  select count(*) from retail.sales;
  select round(sum(revenue),2) from retail.agg_month_country;"
```

## 10. Superset

```bash
docker exec -u root superset pip install pymysql
docker restart superset

for i in $(seq 1 40); do
  curl -sf http://localhost:8088/login/ >/dev/null && echo "superset ready" && break
  sleep 3
done
```

Check the container can reach Doris:

```bash
docker exec superset python -c "
import pymysql
c = pymysql.connect(host='doris', port=9030, user='root', database='retail')
print(c.cursor().execute('select count(*) from agg_month_country'))"
```

Open the UI from the laptop, either through a tunnel:

```bash
ssh -i ~/.ssh/<key>.pem -L 8088:localhost:8088 ubuntu@<public-ip>
# browse http://localhost:8088
```

or by adding an inbound rule for `8088` and browsing `http://<public-ip>:8088`.
Sign in with `admin` / `123456`.

Connect to the warehouse: **Settings → Database Connections → + Database → Other**:

```
mysql+pymysql://root@doris:9030/retail
```

Charts:

| Chart | SQL |
|---|---|
| Monthly revenue | `SELECT year_month, SUM(revenue) AS revenue FROM agg_month_country GROUP BY year_month ORDER BY year_month` |
| Units by hour and weekday | `SELECT day_of_week, hour, SUM(units) AS units FROM agg_daily_hour_country GROUP BY day_of_week, hour` |
| Top 20 products | `SELECT stock_code, MAX(description) AS description, SUM(revenue) AS revenue FROM agg_month_country_product GROUP BY stock_code ORDER BY revenue DESC LIMIT 20` |

## 11. Stop

```bash
docker compose stop        # keeps the volumes
docker compose down -v     # removes containers and volumes
```

## Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| `permission denied ... docker.sock` | user not in the docker group yet | `sudo usermod -aG docker $USER`, then log out and back in |
| Superset exits, `unable to open database file` | `superset-home` owned by root | `sudo chown -R 1000:1000 superset-home`, then `docker compose up -d` |
| `container name ... already in use` | compose run from a renamed directory | `docker compose down`, then `up -d` |
| `getSubject is not supported` | JVM is 21+ | install JDK 17 and set `JAVA_HOME` |
| `ModuleNotFoundError: pyspark` | venv not active | `source venv/bin/activate` |
| `pyarrow` build failure | Python 3.14 | create the 3.12 venv (section 3) |
| `Path does not exist: data/sales` | Spark steps skipped | run `spark_clean.py`, then `spark_agg.py` |
| `(2013, Lost connection)` | Doris not ready / wrong port | wait for `select 1`; port is **9030** |
| `no queryable replica` | `doris-data/` copied from another machine | delete `doris-data/`, restart, reload |

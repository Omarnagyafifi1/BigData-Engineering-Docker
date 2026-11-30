#!/usr/bin/env bash
set -Eeuo pipefail

ROOT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"
PASS_COUNT=0
FAIL_COUNT=0
TMP_REMOTE=""
TMP_LOCAL=""
TMP_DOWNLOAD=""

pass() { printf 'PASS: %s\n' "$1"; PASS_COUNT=$((PASS_COUNT + 1)); }
fail() { printf 'FAIL: %s\n' "$1" >&2; FAIL_COUNT=$((FAIL_COUNT + 1)); }
cleanup() {
  if [[ -n "$TMP_REMOTE" ]]; then docker compose exec -T namenode hdfs dfs -rm -f "$TMP_REMOTE" >/dev/null 2>&1 || true; fi
  if [[ -n "$TMP_LOCAL" ]]; then rm -f -- "$TMP_LOCAL"; fi
  if [[ -n "$TMP_DOWNLOAD" ]]; then rm -f -- "$TMP_DOWNLOAD"; fi
}
trap cleanup EXIT

echo 'Checking Compose configuration and services...'
if docker compose config --quiet; then pass 'Compose configuration is valid'; else fail 'Compose configuration is invalid'; fi

services=(namenode datanode resourcemanager nodemanager spark-master spark-worker)
all_healthy=false
for attempt in $(seq 1 90); do
  all_healthy=true
  for service in "${services[@]}"; do
    id="$(docker compose ps --all -q "$service" 2>/dev/null | head -n1)"
    health=""
    [[ -n "$id" ]] && health="$(docker inspect -f '{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}' "$id" 2>/dev/null || true)"
    [[ "$health" == healthy ]] || all_healthy=false
  done
  [[ "$all_healthy" == true ]] && break
  sleep 2
done
for service in "${services[@]}"; do
  id="$(docker compose ps --all -q "$service" 2>/dev/null | head -n1)"
  health=""
  [[ -n "$id" ]] && health="$(docker inspect -f '{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}' "$id" 2>/dev/null || true)"
  if [[ "$health" == healthy ]]; then pass "$service is healthy"; else fail "$service is not healthy (state: ${health:-missing})"; fi
done
for service in storage-init hdfs-init; do
  id="$(docker compose ps --all -q "$service" 2>/dev/null | head -n1)"
  code=""
  [[ -n "$id" ]] && code="$(docker inspect -f '{{.State.ExitCode}}' "$id" 2>/dev/null || true)"
  if [[ "$code" == 0 ]]; then pass "$service completed successfully"; else fail "$service has not completed successfully (exit: ${code:-missing})"; fi
done

if docker compose exec -T namenode hdfs dfsadmin -safemode get 2>&1 | grep -Fq 'Safe mode is OFF'; then pass 'HDFS is out of safe mode'; else fail 'HDFS is in safe mode'; fi
if docker compose exec -T namenode hdfs dfsadmin -report 2>&1 | grep -F 'Live datanodes (1)' >/dev/null; then pass 'one DataNode is registered'; else fail 'one DataNode is registered'; fi
if docker compose exec -T namenode hdfs dfs -test -d /user/omar/input; then pass 'HDFS user input directory exists'; else fail 'HDFS user input directory is missing'; fi

if docker compose exec -T resourcemanager sh -lc "curl -fsS http://localhost:8088/ws/v1/cluster/info >/dev/null && curl -fsS http://localhost:8088/ws/v1/cluster/metrics | grep -Eq 'availableMB[^0-9]*[1-9]'"; then pass 'YARN responds and reports available cluster memory'; else fail 'YARN metrics are unavailable'; fi
if docker compose exec -T resourcemanager sh -lc "yarn node -list -all 2>/dev/null | grep -Fq RUNNING"; then pass 'YARN has a RUNNING NodeManager'; else fail 'YARN NodeManager is not registered'; fi
if docker compose exec -T spark-master python3 -c 'import json,urllib.request; d=json.load(urllib.request.urlopen("http://spark-master:8080/json/",timeout=5)); assert d.get("status")=="ALIVE"'; then pass 'Spark Master is ALIVE'; else fail 'Spark Master is unavailable'; fi
if docker compose exec -T spark-master python3 -c 'import json,urllib.request; d=json.load(urllib.request.urlopen("http://spark-master:8080/json/",timeout=5)); assert any(w.get("state")=="ALIVE" for w in d.get("workers",[]))'; then pass 'Spark Worker is registered and ALIVE'; else fail 'Spark Worker is not registered'; fi

check_ui() {
  local service="$1" port="$2" path="$3" mapped host_port
  mapped="$(docker compose port "$service" "$port" 2>/dev/null | head -n1)"
  if [[ -z "$mapped" ]]; then fail "$service port is not published"; return; fi
  host_port="${mapped##*:}"
  if curl -fsS "http://localhost:$host_port$path" >/dev/null; then pass "$service UI responds on localhost:$host_port"; else fail "$service UI did not respond on localhost:$host_port"; fi
}
check_ui namenode 9870 /
check_ui resourcemanager 8088 /ws/v1/cluster/info
check_ui spark-master 8080 /
check_ui spark-worker 8081 /

stamp="$(date -u +%Y%m%dT%H%M%SZ)-$$"
name="verify-$stamp.csv"
TMP_LOCAL="$ROOT_DIR/data/input/$name"
TMP_REMOTE="/user/omar/input/$name"
download="$ROOT_DIR/data/output/$name"
TMP_DOWNLOAD="$download"
cat > "$TMP_LOCAL" <<'CSV'
item,quantity,unit_price_cents
apple,2,150
banana,3,200
CSV
if docker compose exec -T namenode hdfs dfs -put "/workspace/data/input/$name" "$TMP_REMOTE" && docker compose exec -T namenode hdfs dfs -cat "$TMP_REMOTE" > "$download" && cmp -s "$TMP_LOCAL" "$download"; then pass 'HDFS upload, download, and content comparison succeeded'; else fail 'HDFS upload/download integration failed'; fi

mr_out="/user/omar/verification/wordcount-$stamp"
if docker compose exec -T namenode hdfs dfs -mkdir -p /user/omar/verification && docker compose exec -T namenode yarn jar /opt/hadoop/share/hadoop/mapreduce/hadoop-mapreduce-examples-3.5.0.jar wordcount "$TMP_REMOTE" "$mr_out" && docker compose exec -T namenode hdfs dfs -test -s "$mr_out/part-r-00000"; then pass 'MapReduce wordcount completed through YARN'; else fail 'MapReduce-on-YARN integration failed'; fi

if printf 'print("PYSPARK_SHELL_OK")\nexit()\n' | docker compose exec -T spark-master script -q -e -c '/opt/spark/bin/pyspark --master spark://spark-master:7077' /dev/null 2>&1 | grep -F 'PYSPARK_SHELL_OK' >/dev/null; then pass 'PySpark shell started successfully'; else fail 'PySpark shell test failed'; fi

# Let the shell's Spark driver release the default Application UI port before starting the integration job.
shell_ui_closed=false
for attempt in $(seq 1 30); do
  if ! docker compose exec -T spark-master sh -lc 'curl -fsS --max-time 1 http://spark-master:4040/ >/dev/null 2>&1'; then shell_ui_closed=true; break; fi
  sleep 1
done
if [[ "$shell_ui_closed" == true ]]; then pass 'PySpark shell released the Application UI port'; else fail 'PySpark shell UI did not release port 4040'; fi

parquet="/user/omar/verification/spark-$stamp.parquet"
app_mapping="$(docker compose port spark-master 4040 2>/dev/null | head -n1)"
app_port="${app_mapping##*:}"
spark_log="$(mktemp)"
docker compose exec -T spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/project/scripts/test-integration.py "$TMP_REMOTE" "$parquet" >"$spark_log" 2>&1 &
spark_pid=$!
app_ui_ready=false
for attempt in $(seq 1 40); do
  if [[ -n "$app_port" ]] && curl -fsS "http://localhost:$app_port/" >/dev/null 2>&1; then app_ui_ready=true; break; fi
  kill -0 "$spark_pid" 2>/dev/null || break
  sleep 0.5
done
if [[ "$app_ui_ready" == true ]]; then pass "Spark Application UI responds on localhost:$app_port while the job runs"; else fail 'Spark Application UI did not respond on its published port'; fi
if wait "$spark_pid"; then
  cat "$spark_log"
  pass 'Spark read CSV from HDFS, transformed and wrote/read Parquet'
else
  cat "$spark_log" >&2
  fail 'Spark-to-HDFS DataFrame integration failed'
fi
rm -f -- "$spark_log"

printf '\nVerification summary: %d passed, %d failed.\n' "$PASS_COUNT" "$FAIL_COUNT"
if (( FAIL_COUNT > 0 )); then exit 1; fi

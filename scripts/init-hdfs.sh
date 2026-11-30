#!/usr/bin/env bash
set -Eeuo pipefail

echo "Waiting for HDFS to leave safe mode..."
hdfs dfsadmin -safemode wait

echo "Waiting for one DataNode registration..."
registered=false
for ((attempt=1; attempt<=30; attempt++)); do
  if hdfs dfsadmin -report 2>/dev/null | grep -Fq "Live datanodes (1)"; then
    registered=true
    break
  fi
  sleep 2
done
if [[ "$registered" != true ]]; then
  echo "HDFS initialization failed: no live DataNode registered." >&2
  exit 1
fi

# mkdir -p is idempotent and does not replace existing HDFS paths or files.
hdfs dfs -mkdir -p /user/omar/input /user/omar/output
hdfs dfs -test -d /user/omar/input
hdfs dfs -test -d /user/omar/output
echo "HDFS directories are ready; existing files were left untouched."

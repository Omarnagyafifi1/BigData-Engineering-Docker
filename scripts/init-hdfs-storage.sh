#!/usr/bin/env bash
set -Eeuo pipefail

namenode_dir=/hdfs/namenode
datanode_dir=/hdfs/datanode

mkdir -p "$namenode_dir" "$datanode_dir"
chown hadoop:users "$namenode_dir" "$datanode_dir"

# Correct only stale lock-file ownership; do not recurse through HDFS data.
for lock in "$namenode_dir/in_use.lock" "$datanode_dir/in_use.lock"; do
  if [[ -f "$lock" ]]; then
    chown hadoop:users "$lock"
  fi
done

if [[ -f "$namenode_dir/current/VERSION" ]]; then
  echo "NameNode metadata already exists; skipping format."
elif [[ -n "$(find "$namenode_dir" -mindepth 1 -maxdepth 1 -print -quit)" ]]; then
  echo "Refusing to format: NameNode directory is non-empty but VERSION is missing." >&2
  exit 1
else
  echo "Formatting the new NameNode volume once."
  su -s /bin/bash hadoop -c '/opt/hadoop/bin/hdfs namenode -format -nonInteractive'
fi

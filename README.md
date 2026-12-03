# Local Hadoop, YARN, MapReduce, and Spark

Reproducible Docker Compose development cluster for HDFS, YARN/MapReduce, Apache Spark, and PySpark. Compose pulls the pinned Hadoop image, builds the Spark image, configures services, creates a network and persistent named volumes, initializes HDFS safely, and starts the cluster. Host Java, Hadoop, Spark, and Python are not required.

## Architecture

~~~mermaid
flowchart LR
  Dev[Developer / verifier] --> Compose
  subgraph Compose[Docker Compose]
    subgraph Net[Dedicated bridge network]
      NN[NameNode] <--> DN[DataNode]
      RM[ResourceManager] <--> NM[NodeManager + MR shuffle]
      SM[Spark Master] <--> SW[Spark Worker]
      Init[Safe HDFS init] --> NN
      Init --> DN
      NM --> NN
      SW --> NN
    end
    NNV[(namenode_data)] --- NN
    DNV[(datanode_data)] --- DN
  end
  Dev --> NN
  Dev --> RM
  Dev --> SM
  SM -. Spark reads and writes .-> NN
~~~

The existing project layout and HDFS data/volumes are retained. Hadoop 3.5.0 and Java 17 already powered the working HDFS/YARN cluster; this is preserved instead of downgrading to the VM guide's Hadoop 3.4.3, which could make NameNode metadata incompatible. Spark runs Java 21. Spark 4.1.1 is built from the official Hadoop-free archive, verified with SHA-512, and uses Hadoop client jars from the pinned Hadoop image.

| Component | Version |
| --- | --- |
| Hadoop HDFS, YARN, MapReduce | Apache Hadoop 3.5.0, image pinned by digest |
| Hadoop daemon Java | Java 17 |
| Spark Master, Worker, PySpark | Apache Spark 4.1.1, archive SHA-512 pinned |
| Spark Java | OpenJDK 21.0.13.1 package pinned in Dockerfile |
| Python | Python 3.12.3 |
| Compose | Docker Compose v2 |

Hadoop and Spark compatibility references: [Hadoop 3.5.0](https://hadoop.apache.org/docs/r3.5.0/), [Spark 4.1.1](https://spark.apache.org/docs/4.1.1/), [Spark Hadoop-provided classpath](https://spark.apache.org/docs/4.1.1/hadoop-provided.html).

The Spark runtime image is published on [Docker Hub](https://hub.docker.com/r/omarnagyafifi12/bigdata-engineering-docker) as `omarnagyafifi12/bigdata-engineering-docker:spark-4.1.1-hadoop-3.5.0` (Linux AMD64). Compose points both Spark services at this versioned image and retains the Dockerfile build definition. To use the published image without rebuilding:

~~~bash
docker compose pull spark-master spark-worker
docker compose up -d
~~~

To rebuild it from source, use the primary `docker compose up --build -d` command below.

## Prerequisites and files

- Docker Desktop with Linux containers or Docker Engine.
- Docker Compose v2.
- Several GB of Docker memory and disk; first Spark build downloads about 466 MiB.
- Internet access to pull the pinned image and Spark archive.

Existing config/ and scripts/ directories are retained rather than duplicated into a new layout. Hadoop comes from the maintained Apache Hadoop image; a separate Hadoop Dockerfile is not needed.

~~~text
docker-compose.yml             HDFS, network, named volumes, storage initializer
docker-compose.override.yml    YARN, Spark, health checks, HDFS dir initializer
Dockerfile.spark               Java 21 + Spark 4.1.1 verified archive
.env.example, .gitignore       Optional ports and local data exclusions
.dockerignore                  Limits build context
config/                        Existing Hadoop and Spark configuration
scripts/                       Init, integration, and verification scripts
data/input, data/output        Local transfer staging
~~~

## Clone and start

~~~bash
git clone https://github.com/Omarnagyafifi1/BigData-Engineering-Docker.git
cd BigData-Engineering-Docker
docker compose up --build -d
docker compose ps
~~~

The single startup command pulls Hadoop, builds Spark, creates the network/volumes, starts the services in dependency order, safely initializes HDFS, and creates /user/omar/input and /user/omar/output. NameNode storage is formatted only if its metadata directory is empty. Existing VERSION metadata is kept; a partially populated directory without metadata causes a safe failure. No latest tags are used.

Run the end-to-end verifier:

~~~powershell
powershell -ExecutionPolicy Bypass -File .\scripts\verify-environment.ps1
~~~

Or Bash, WSL, or Git Bash:

~~~bash
bash scripts/verify-environment.sh
~~~

The scripts print PASS/FAIL and return non-zero for critical failures. They validate health, HDFS upload/download, YARN registration and a real MapReduce job, PySpark shell/DataFrame execution, Spark CSV read/transform/Parquet write and reread, and the Spark Application UI. Test inputs use unique names; existing files are not overwritten.

## Web UIs

| Service | Default URL |
| --- | --- |
| HDFS NameNode | http://localhost:9870 |
| YARN ResourceManager | http://localhost:8088 |
| Spark Master | http://localhost:8080 |
| Spark Application UI | http://localhost:4040 while an app is running |
| Spark Worker | http://localhost:8081 |
| HDFS RPC | localhost:9000 |
| Spark Master RPC | localhost:7077 |

This workstation has other services bound to the default NameNode, ResourceManager, and Spark UI ports. Its ignored local .env maps those UIs to http://localhost:9871, http://localhost:8089, and http://localhost:18080 respectively. A fresh checkout uses the default ports 9870, 8088, and 8080. If a port conflicts, copy .env.example to .env and set the relevant host port variable. Container-side ports remain unchanged.

The ignored .env on the original workstation also sets COMPOSE_PROJECT_NAME=hadoop-docker so this renamed folder continues to use its existing named HDFS volumes. This local identity is not committed. A fresh clone derives its Compose project name from the folder and creates its own named volumes.

## HDFS file operations

Run HDFS commands in the NameNode container. Use unique filenames because put does not overwrite existing HDFS paths:

~~~powershell
docker compose exec -T namenode hdfs dfs -mkdir -p /user/omar/input
docker compose exec -T namenode hdfs dfs -ls /
$stamp = Get-Date -Format 'yyyyMMddHHmmss'
$file = "hello-$stamp.txt"
Set-Content ".\data\input\$file" 'Hello Hadoop HDFS'
docker compose exec -T namenode hdfs dfs -put "/workspace/data/input/$file" /user/omar/input/
docker compose exec -T namenode hdfs dfs -ls /user/omar/input
docker compose exec -T namenode hdfs dfs -cat "/user/omar/input/$file"
docker compose exec -T namenode hdfs dfs -get "/user/omar/input/$file" "/workspace/data/output/$file"
Get-Content ".\data\output\$file"
~~~

The existing test.txt already has local and HDFS copies; inspect before reusing that name.

## MapReduce on YARN

MapReduce uses mapreduce.framework.name=yarn and the NodeManager shuffle service. Job submission file replication is also set to 1 for this single-DataNode cluster:

~~~powershell
$stamp = Get-Date -Format 'yyyyMMddHHmmss'
$out = "/user/omar/wordcount-$stamp"
docker compose exec -T namenode yarn jar /opt/hadoop/share/hadoop/mapreduce/hadoop-mapreduce-examples-3.5.0.jar wordcount /user/omar/input/test.txt $out
docker compose exec -T namenode hdfs dfs -cat "$out/part-r-00000"
~~~

## Spark and PySpark

~~~powershell
docker compose exec spark-master /opt/spark/bin/pyspark --master spark://spark-master:7077
~~~

At the PySpark prompt:

~~~python
df = spark.read.text("hdfs://namenode:9000/user/omar/input/test.txt")
df.show(truncate=False)
df.count()
~~~

Exit with exit(). For an application script, use spark-submit --master spark://spark-master:7077. Standalone execution is supported and tested; Spark YARN client mode was tested and compatible jobs can use --master yarn --deploy-mode client. Spark receives the Hadoop configuration and classpath to access HDFS.

## Health, logs, storage, and lifecycle

~~~powershell
docker compose config --quiet
docker compose ps
docker compose logs --tail 100 namenode datanode
docker compose logs --tail 100 resourcemanager nodemanager
docker compose logs --tail 100 spark-master spark-worker
docker compose exec namenode bash
docker compose exec datanode bash
docker compose exec -T namenode hdfs dfsadmin -safemode get
docker compose exec -T namenode hdfs dfsadmin -report
docker compose exec -T namenode hdfs dfs -df -h /
docker compose exec -T namenode hdfs fsck / -files -blocks
docker compose exec -T resourcemanager yarn node -list -all
~~~

Expect one live DataNode and a RUNNING NodeManager. Health checks cover NameNode safe mode, DataNode registration, ResourceManager response, NodeManager registration, and Spark Master/Worker readiness.

~~~powershell
# Stop services and remove containers/network, keeping data volumes
docker compose down

# Restart from retained data
docker compose up --build -d
docker compose ps
~~~

docker compose down retains namenode_data and datanode_data. docker compose down -v also deletes these volumes, metadata, and HDFS blocks; it is destructive and is not a routine troubleshooting step. Do not use it when the HDFS data matters. Long-running Hadoop/Spark services have a 60-second shutdown grace period so daemons can close cleanly. docker compose stop retains containers; docker compose restart restarts them.

## Troubleshooting

- Port in use: adjust the corresponding host port in local .env.
- Unhealthy service: inspect docker compose ps and docker compose logs --tail 200 <service>.
- HDFS init failure: inspect docker compose logs hdfs-init. It refuses to format partial/existing metadata; preserve volumes while diagnosing.
- Spark build failure: check internet and Docker disk. The build requires the pinned Java package and verifies the Spark archive checksum.
- Low capacity: increase Docker Desktop resources, then check HDFS report/storage and YARN node status.
- Protect results: use unique output paths; MapReduce and Spark will not replace existing paths by default.

## Audit status

Before edits, HDFS, YARN, MapReduce, Spark 4.1.1 Master/Worker were already running and healthy. Existing HDFS data, named volumes, and network were preserved. The PowerShell verification passed 26/26 checks on both the original volumes and a separately named fresh-volume project; the Bash verification passed 26/26 on the original project. The primary stack was stopped and started again, retaining the same NameNode cluster ID and existing HDFS files. HDFS fsck reports HEALTHY, zero missing blocks, and zero corrupt blocks. Two older temporary YARN staging files retain their original replication factor of 10, so fsck reports two under-replicated blocks on a one-DataNode cluster; new MapReduce submissions now use replication 1. The working directory has no Git metadata or configured remote, so the literal git clone step could not be tested here.

#!/usr/bin/env bash
set -euo pipefail

ROLE="${1:-}"

init_hdfs_dirs() {
  for _ in $(seq 1 60); do
    if curl -sf http://localhost:9870/jmx?qry=Hadoop:service=NameNode,name=NameNodeStatus >/dev/null 2>&1; then
      break
    fi
    sleep 2
  done

  hdfs dfsadmin -safemode wait >/dev/null 2>&1 || true

  for _ in $(seq 1 30); do
    if hdfs dfs -mkdir -p /spark-logs /datalake /datalake/gold/_warehouse /tmp /yarn-logs >/dev/null 2>&1; then
      hdfs dfs -chmod -R 777 /spark-logs /datalake /tmp /yarn-logs >/dev/null 2>&1 || true
      echo "[entrypoint] Diretorios HDFS iniciais prontos (/spark-logs, /datalake, /datalake/gold/_warehouse, /tmp, /yarn-logs)."
      return 0
    fi
    sleep 2
  done
  echo "[entrypoint] AVISO: nao foi possivel criar diretorios iniciais no HDFS." >&2
}

case "$ROLE" in
  namenode)
    mkdir -p /hadoop/dfs/name /hadoop/tmp
    if [ ! -f /hadoop/dfs/name/current/VERSION ]; then
      echo "[entrypoint] Formatando NameNode pela primeira vez..."
      hdfs namenode -format -force -nonInteractive
    else
      echo "[entrypoint] NameNode ja formatado; pulando format."
    fi
    init_hdfs_dirs &
    exec hdfs namenode
    ;;
  datanode)
    mkdir -p /hadoop/dfs/data /hadoop/tmp
    exec hdfs datanode
    ;;
  resourcemanager)
    mkdir -p /hadoop/tmp
    exec yarn resourcemanager
    ;;
  nodemanager)
    mkdir -p /hadoop/tmp
    exec yarn nodemanager
    ;;
  historyserver)
    echo "[entrypoint] Aguardando hdfs://namenode:9000/spark-logs..."
    for _ in $(seq 1 90); do
      if hdfs dfs -test -d hdfs://namenode:9000/spark-logs >/dev/null 2>&1; then
        break
      fi
      sleep 2
    done
    exec /opt/spark/bin/spark-class org.apache.spark.deploy.history.HistoryServer
    ;;
  jupyter)
    mkdir -p /metastore
    exec jupyter lab \
      --ip=0.0.0.0 \
      --port=8888 \
      --no-browser \
      --allow-root \
      --ServerApp.token='' \
      --ServerApp.password='' \
      --notebook-dir=/repo
    ;;
  *)
    exec "$@"
    ;;
esac

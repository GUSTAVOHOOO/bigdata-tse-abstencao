# Cluster Hadoop + YARN + Spark (Docker Compose)

Configuração do cluster local usado na Etapa 2 do projeto. Todos os serviços usam a mesma imagem (`docker/Dockerfile`), o que garante a mesma versão de Python, Java, Hadoop e Spark no driver (`jupyter`) e nos executores do YARN (`nodemanager1` e `nodemanager2`).

## Ambiente do host

- **Sistema:** Windows 11
- **Processador:** AMD Ryzen 5 5600H — 6 núcleos físicos (12 threads)
- **Memória do host:** 16 GB de RAM (~15,4 GiB utilizáveis)
- **Docker Desktop:** 10 GB de RAM (10,4 GB) e 6 CPUs alocados para contêineres

## Versões na imagem

| Componente | Versão |
|---|---|
| Sistema base | Debian 12 (`python:3.11-slim-bookworm`) |
| Python | 3.11.18 |
| Java | OpenJDK 11.0.33.1 (Eclipse Temurin `11-jre`) |
| Apache Hadoop | 3.3.6 |
| Apache Spark | 3.5.5 (`spark-3.5.5-bin-hadoop3`, Scala 2.12.18) |
| PySpark | 3.5.5 |
| Principais pacotes Python | `pandas` 2.3.3, `pyarrow` 19.0.1, `duckdb` 2.0.1, `jupyterlab`, `psycopg[binary]`, `pymongo` |

## Nós, memória e núcleos

| Serviço | Papel | Limite Docker (`mem_limit`) | Recursos YARN / JVM | Porta no host | Volumes principais |
|---|---|---|---|---|---|
| `namenode` | HDFS NameNode | 1g | `HADOOP_HEAPSIZE_MAX=512m` | `127.0.0.1:9870` (Web UI) | `namenode_data:/hadoop/dfs/name` |
| `datanode1` | HDFS DataNode 1 | 768m | `HADOOP_HEAPSIZE_MAX=384m` | — | `datanode1_data:/hadoop/dfs/data` |
| `datanode2` | HDFS DataNode 2 | 768m | `HADOOP_HEAPSIZE_MAX=384m` | — | `datanode2_data:/hadoop/dfs/data` |
| `resourcemanager` | YARN ResourceManager | 1g | `HADOOP_HEAPSIZE_MAX=512m` | `127.0.0.1:8088` (Web UI) | — |
| `nodemanager1` | YARN NodeManager 1 | 3.5g | 3072 MB, 2 vcores (`HEAP=384m`) | — | `.:/repo` |
| `nodemanager2` | YARN NodeManager 2 | 3.5g | 3072 MB, 2 vcores (`HEAP=384m`) | — | `.:/repo` |
| `historyserver` | Spark History Server | 512m | `SPARK_DAEMON_MEMORY=384m` | `127.0.0.1:18080` (Web UI) | — |
| `jupyter` | Driver Spark / JupyterLab / Pandas | 6g | `spark.driver.memory=1500m` | `127.0.0.1:8888` (sem token) | `.:/repo`, `metastore_data:/metastore` |

Os limites do Docker Compose permitem sobrealocação porque o `jupyter` (6g, usado nos benchmarks de pandas) e os executores YARN não atingem o pico ao mesmo tempo.

## Principais configurações

- **HDFS (`hdfs/conf/core-site.xml`, `hdfs/conf/hdfs-site.xml`):**
  - `fs.defaultFS = hdfs://namenode:9000`
  - `dfs.replication = 2`
  - Formatação idempotente do NameNode na primeira subida (`docker/entrypoint.sh`), com criação automática de `/spark-logs`, `/datalake`, `/datalake/gold/_warehouse`, `/tmp` e `/yarn-logs`.
- **YARN (`hdfs/conf/yarn-site.xml`, `hdfs/conf/mapred-site.xml`):**
  - `yarn.nodemanager.resource.memory-mb = 3072` e `yarn.nodemanager.resource.cpu-vcores = 2` por NodeManager (6144 MB e 4 vcores no total).
  - `yarn.scheduler.minimum-allocation-mb = 256` e `yarn.scheduler.maximum-allocation-mb = 3072`.
  - `yarn.nodemanager.vmem-check-enabled = false` (desliga a checagem de memória virtual em contêiner).
  - `PYTHONPATH=/repo` montado e repassado aos executores para importação dos módulos em `src/`.
- **Spark (`spark/conf/spark-defaults.conf`):**
  - `spark.master = yarn` (`deployMode = client`), `spark.driver.memory = 1500m`, `spark.executor.memory = 1g`, `spark.executor.memoryOverhead = 256m`, `spark.executor.cores = 1`, `spark.executor.instances = 4`, `spark.yarn.am.memory = 384m`, `spark.yarn.am.memoryOverhead = 128m` (os 4 executores de 1280 MB + 1 ApplicationMaster de 512 MB cabem nos 6144 MB dos dois NodeManagers).
  - `spark.eventLog.enabled = true`, logs em `hdfs://namenode:9000/spark-logs`.
  - Catálogo Hive (`spark.sql.catalogImplementation = hive`) com warehouse em `hdfs://namenode:9000/datalake/gold/_warehouse` e metastore Derby persistido no volume `/metastore`.

## Notas operacionais

- O metastore Derby embarcado aceita apenas uma JVM por vez: feche a `SparkSession` do notebook antes de rodar scripts que usem Hive.
- Para zerar o HDFS do zero, use `docker compose down -v` (remove todos os volumes juntos; apagar só o volume do NameNode deixa os DataNodes com `clusterID` incompatível).

## Verificação real do cluster

### `docker compose exec namenode hdfs dfsadmin -report`

```text
Configured Capacity: 2162202353664 (1.97 TB)
Present Capacity: 2030543562586 (1.85 TB)
DFS Remaining: 2030533632000 (1.85 TB)
DFS Used: 9930586 (9.47 MB)
DFS Used%: 0.00%
Replicated Blocks:
	Under replicated blocks: 0
	Blocks with corrupt replicas: 0
	Missing blocks: 0
	Missing blocks (with replication factor 1): 0
	Low redundancy blocks with highest priority to recover: 0
	Pending deletion blocks: 0
Erasure Coded Block Groups: 
	Low redundancy block groups: 0
	Block groups with corrupt internal blocks: 0
	Missing block groups: 0
	Low redundancy blocks with highest priority to recover: 0
	Pending deletion blocks: 0

-------------------------------------------------
Live datanodes (2):

Name: 172.20.0.3:9866 (datanode2.projetobigdata_bigdata_net)
Hostname: datanode2
Decommission Status : Normal
Configured Capacity: 1081101176832 (1006.85 GB)
DFS Used: 4965293 (4.74 MB)
Non DFS Used: 10837040211 (10.09 GB)
DFS Remaining: 1015266816000 (945.54 GB)
DFS Used%: 0.00%
DFS Remaining%: 93.91%
Configured Cache Capacity: 0 (0 B)
Cache Used: 0 (0 B)
Cache Remaining: 0 (0 B)
Cache Used%: 100.00%
Cache Remaining%: 0.00%
Xceivers: 0
Last contact: Tue Dec 01 23:14:27 UTC 2026
Last Block Report: Tue Dec 01 23:12:51 UTC 2026
Num of Blocks: 17


Name: 172.20.0.5:9866 (datanode1.projetobigdata_bigdata_net)
Hostname: datanode1
Decommission Status : Normal
Configured Capacity: 1081101176832 (1006.85 GB)
DFS Used: 4965293 (4.74 MB)
Non DFS Used: 10837040211 (10.09 GB)
DFS Remaining: 1015266816000 (945.54 GB)
DFS Used%: 0.00%
DFS Remaining%: 93.91%
Configured Cache Capacity: 0 (0 B)
Cache Used: 0 (0 B)
Cache Remaining: 0 (0 B)
Cache Used%: 100.00%
Cache Remaining%: 0.00%
Xceivers: 0
Last contact: Tue Dec 01 23:14:27 UTC 2026
Last Block Report: Tue Dec 01 23:12:51 UTC 2026
Num of Blocks: 17
```

### `docker compose exec resourcemanager yarn node -list`

```text
Total Nodes:2
         Node-Id	     Node-State	Node-Http-Address	Number-of-Running-Containers
nodemanager1:46661	        RUNNING	nodemanager1:8042	                           0
nodemanager2:38965	        RUNNING	nodemanager2:8042	                           0
```

### Smoke test (`docker compose exec jupyter python /repo/scripts/cluster_smoke.py`)

```text
applicationId: application_1796167254931_0001
contagem: 1000000
executores_ativos: 4
replicacao_hdfs: 2
databases: ['default']
```

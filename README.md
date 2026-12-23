# Hadoop 面试八股笔记（基于 Hadoop 3.3.4 资料 + Hive 3.1.3 资料整理）

> 资料范围说明：本路径实际资料为 Hadoop HDFS、MapReduce、YARN、Hive 的分布式大数据技术内容，与 Linux 面试主题明显不符，下文按大数据面试考点整理。
> 内容边界：仅提炼本路径内可核实信息，不扩展到外部资料。
> 配图说明：配图以相对路径内嵌，需将 images 目录与本文放在同一层级。

## 目录

- 一、大数据概述与 Hadoop 简介
- 二、HDFS 分布式文件系统（高频）
- 三、MapReduce 与 YARN（高频）
- 四、Hive 分布式 SQL 计算平台（高频）
- 五、Hive SQL 语法与核心概念
- 六、面试高频问答速记
- 七、配图清单

## 一、大数据概述与 Hadoop 简介

**核心概念**

- 数据：对客观事件进行记录的符号，即人类行为及产生事件的一种记录。
- 大数据：狭义上是使用分布式技术完成海量数据处理的软件技术体系；广义上是数字化时代的基础支撑。
- 大数据核心工作：存储（妥善保存海量待处理数据）、计算（完成海量数据价值挖掘）、传输（协助各环节数据传输）。

**大数据 5V 特征**

| 特征 | 含义 |
|---|---|
| Volume（体量） | 数据量大，TB、PB 级别起步 |
| Velocity（速度） | 数据增长快、获取快、处理快 |
| Variety（种类） | 种类与来源多样化；结构化、半结构化、非结构化 |
| Value（价值） | 信息海量但价值密度低，需深度挖掘 |
| Veracity（质量） | 数据的准确性与可信赖度 |

**Hadoop 概述**

- Hadoop 是 Apache 软件基金会顶级开源项目，提供分布式存储、分布式计算、分布式资源调度为一体的整体解决方案。
- 三大组件：HDFS（分布式存储）、MapReduce（分布式计算）、YARN（分布式资源调度）。

![hadoop-components](images/01-hadoop-components.png)

- Hadoop 是典型的主从模式（中心化模式）架构。
- 创始人 Doug Cutting，起源于 Apache Lucene 子项目 Nutch；受 Google 三篇论文（GFS、MapReduce、Bigtable）影响；2008 年成为 Apache 顶级项目。
- 发行版：Apache 开源社区版（官方，更新快，兼容性一般）；商业版 CDH（Cloudera，使用最多）、HDP（Hortonworks，已被 Cloudera 收购）、星环（国产）。

**大数据软件生态**

| 类别 | 代表技术 |
|---|---|
| 存储 | Hadoop HDFS、HBase、Kudu、云平台 OSS/S3 |
| 计算 | Hadoop MapReduce、Hive、Spark、Flink |
| 传输 | Kafka、Pulsar、Flume、Sqoop |

## 二、HDFS 分布式文件系统（高频）

**核心概念**

- HDFS 全称 Hadoop Distributed File System，是 Hadoop 三大组件之一，提供分布式数据存储解决方案，可在多台服务器上构建集群存储海量数据。
- HDFS 是典型的主从模式架构。
- 为什么需要分布式存储：单台服务器存储能力有上限，靠数量取胜；多台服务器组合带来网络传输、磁盘读写、CPU、内存等综合提升。

**架构角色**

| 角色 | 职责 |
|---|---|
| NameNode | 主角色，独立进程；负责管理 HDFS 整个文件系统、管理 DataNode；维护元数据 |
| DataNode | 从角色，独立进程；负责数据的存储，即存入和取出数据 |
| SecondaryNameNode | 辅助角色，独立进程；帮助 NameNode 完成元数据整理工作 |

![hdfs-roles](images/02-hdfs-roles.png)

**关键原理：Block 块与副本**

- Block 块是 HDFS 最小存储单位，默认 256MB（可通过 dfs.blocksize 配置，单位为字节）。
- 文件被分成多个 Block 块存储在 HDFS 集群的不同服务器上。
- 每个 Block 块有多个副本（默认 3 个，可通过 dfs.replication 配置），提高数据安全性。
- 副本数量配置：hdfs-site.xml 中 dfs.replication 默认 3；上传时临时指定 `hadoop fs -D dfs.replication=2 -put test.txt /tmp/`；修改已存在文件副本数 `hadoop fs -setrep [-R] 2 path`。

![fsck-check-replicas](images/07-fsck-check-replicas.png)

**关键原理：NameNode 元数据管理**

- NameNode 基于 edits 和 fsimage 两个文件的配合完成文件系统管理和维护。
- edits 文件：流水账文件，记录 HDFS 每一次操作及其影响的文件和 block；edits 达到上限后开启新的 edits 文件，确保不会有超大 edits。
- fsimage 文件：将全部 edits 文件合并后的最终结果，记录某时间节点前文件系统全部文件的状态和信息。

![fsimage-content](images/03-fsimage-content.png)

- 元数据合并流程：每次操作被 edits 记录 → edits 达上限开启新文件 → 定期合并（无 fsimage 则全部 edits 合并为第一个 fsimage；有 fsimage 则全部 edits 与现有 fsimage 合并形成新 fsimage）。
- 合并控制参数：dfs.namenode.checkpoint.period 默认 3600 秒（1 小时）；dfs.namenode.checkpoint.txns 默认 1000000（100 万次事务）；任一条件达到即执行合并；检查周期 dfs.namenode.checkpoint.check.period 默认 60 秒。
- SecondaryNameNode 的作用：通过 HTTP 从 NameNode 拉取 edits 和 fsimage，合并完成后提供给 NameNode 使用。

![namenode-meta-files](images/04-namenode-meta-files.png)

**关键原理：数据读写流程**

| 流程 | 步骤 |
|---|---|
| 写入 | 客户端向 NameNode 发起请求 → NameNode 审核权限与剩余空间后允许写入并告知 DataNode 地址 → 客户端直接向指定 DataNode 发送数据 → DataNode 之间自行完成副本复制（构建 Pipeline 按顺序分发） → 写入完成客户端通知 NameNode 记录元数据 |
| 读取 | 客户端向 NameNode 申请读取某文件 → NameNode 判断权限后返回 block 列表 → 客户端拿到 block 列表自行寻找 DataNode 读取 |

![hdfs-write-flow](images/05-hdfs-write-flow.png)

![hdfs-read-flow](images/06-hdfs-read-flow.png)

- 关键点：不论读还是写，NameNode 都不经手数据，均为客户端与 DataNode 直接通讯，避免 NameNode 压力过大。
- 写入时客户端被分配到离自己网络距离最近的 DataNode；读取时 NameNode 返回的 block 列表会基于网络距离计算尽量提供最近的一份。
- 网络距离从近到远：同一台机器 → 同一局域网（交换机） → 跨越交换机 → 跨越数据中心；HDFS 内置网络距离计算算法，可通过 IP 地址和路由表推断。

**命令用法：集群启停**

| 命令 | 作用 |
|---|---|
| start-dfs.sh | 一键启动 HDFS 集群（当前机器启动 SNN，读 core-site.xml 启动 NameNode，读 workers 启动全部 DataNode） |
| stop-dfs.sh | 一键关闭 HDFS 集群 |
| hadoop-daemon.sh start/status/stop namenode或secondarynamenode或datanode | 单进程启停 |
| hdfs --daemon start/status/stop namenode或secondarynamenode或datanode | 单进程启停（新版本用法） |

**命令用法：HDFS Shell 操作**

- 两套命令体系：hadoop fs（老版本）与 hdfs dfs（新版本），文件系统操作用法完全一致。
- 路径协议：file:// 表示 Linux 本地，hdfs://namenode:port/ 表示 HDFS；一般可省略协议头。

| 操作 | 命令 |
|---|---|
| 创建文件夹 | hadoop fs -mkdir [-p] path |
| 查看目录内容 | hadoop fs -ls [-h] [-R] [path] |
| 上传文件 | hadoop fs -put [-f] [-p] localsrc dst |
| 查看文件内容 | hadoop fs -cat src |
| 下载文件 | hadoop fs -get [-f] [-p] src localdst |
| 拷贝 | hadoop fs -cp [-f] src dst |
| 追加数据 | hadoop fs -appendToFile localsrc dst |
| 移动或重命名 | hadoop fs -mv src dst |
| 删除 | hadoop fs -rm -r [-skipTrash] URI |
| 修改所属 | hadoop fs -chown [-R] user:group path |
| 修改权限 | hadoop fs -chmod [-R] 777 path |
| 检查文件系统 | hdfs fsck path [-files [-blocks [-locations]]] |

**参数说明：核心配置文件**

| 文件 | 作用 |
|---|---|
| workers | 配置从节点（DataNode）有哪些 |
| hadoop-env.sh | 配置 Hadoop 环境变量（JAVA_HOME、HADOOP_HOME、HADOOP_CONF_DIR、HADOOP_LOG_DIR） |
| core-site.xml | Hadoop 核心配置（fs.defaultFS 设置 HDFS 通讯地址，如 hdfs://node1:8020） |
| hdfs-site.xml | HDFS 核心配置（dfs.namenode.name.dir 元数据存储位置、dfs.datanode.data.dir 数据存储目录、dfs.blocksize 块大小、dfs.replication 副本数） |

**易错点**

- HDFS 超级用户是启动 NameNode 的用户（如 hadoop），不是 root；root 在 HDFS 上无特权。
- 格式化 NameNode 命令 `hadoop namenode -format` 只能执行一次；重复格式化会导致集群 ID 不一致。
- Permission denied 通常因安装文件夹或数据目录未授权给 hadoop 用户。
- start-dfs.sh 仅 node1 有进程而 node2/node3 无反应，检查 workers 文件是否正确配置。
- WEB UI（http://node1:9870）默认匿名用户 dr.who 只有只读权限。
- 回收站默认关闭，开启需在 core-site.xml 配置 fs.trash.interval（默认 1440 分钟）；回收站位置 /user/用户名/.Trash。

## 三、MapReduce 与 YARN（高频）

**核心概念**

- 计算是对数据进行处理，使用统计分析等手段得到需要的结果。
- 分布式计算是多台服务器协同工作，共同完成一个计算任务。
- 分布式计算两种工作模式：分散→汇总（MapReduce 采用此模式）；中心调度→步骤执行（Spark、Flink 等采用此模式）。

**MapReduce 概述**

- MapReduce 是 Hadoop 内的分布式计算组件，采用"分散→汇总"模式。
- 提供两个编程接口：Map（分散，由服务器分布式处理数据）和 Reduce（汇总，将处理结果聚合统计）。
- 可供 Java、Python 等语言开发计算程序，但当下基本不再直接编写 MapReduce 代码，主要通过 Hive 底层使用。
- 运行机制：将需求分解为多个 Map Task 和 Reduce Task，分配到对应服务器执行。

**YARN 概述**

- YARN 是 Hadoop 内的分布式资源调度组件。
- 资源：服务器硬件资源如 CPU、内存、硬盘、网络。
- 资源调度：管控服务器硬件资源，提供更好的利用率。
- 分布式资源调度：管控整个分布式集群的全部资源，整合统一调度。
- MapReduce 基于 YARN 运行，没有 YARN 无法运行 MapReduce 程序。

**YARN 架构**

| 角色 | 职责 |
|---|---|
| ResourceManager | 主角色，整个集群的资源调度者，负责协调调度各程序所需资源 |
| NodeManager | 从角色，单个服务器的资源调度者，负责调度单机资源提供给应用程序 |

**关键原理：YARN 容器**

- 容器（Container）是 NodeManager 在所属服务器上分配资源的手段。
- NodeManager 预先占用一部分资源（构建容器），然后将容器资源提供给程序使用。
- 程序运行在容器内，无法突破容器的资源限制。

**YARN 辅助角色**

| 角色 | 作用 |
|---|---|
| ProxyServer（Web Application Proxy） | 保障 YARN WEB UI 访问安全性；默认集成在 ResourceManager 中，可分离独立启动；警告不受信任站点、剥离 Cookie |
| JobHistoryServer | 记录历史运行程序信息及日志，提供 WEB UI 供浏览器查看；需开启日志聚合（从容器抓取日志到 HDFS 集中存储） |

**命令用法：YARN 启停**

| 命令 | 作用 |
|---|---|
| start-yarn.sh | 一键启动（读 yarn-site.xml 启动 ResourceManager，读 workers 启动 NodeManager，当前机器启动 ProxyServer） |
| stop-yarn.sh | 一键关闭 |
| yarn --daemon start或stop resourcemanager或nodemanager或proxyserver | 单进程启停 |
| mapred --daemon start或stop historyserver | 历史服务器启停 |

**命令用法：提交 MapReduce 程序**

- 语法：hadoop jar 程序文件 java类名 [参数] ...
- 内置示例 jar 包：$HADOOP_HOME/share/hadoop/mapreduce/hadoop-mapreduce-examples-3.3.1.jar
- wordcount 示例：hadoop jar ...examples.jar wordcount 输入路径 输出路径（输出目录不能已存在）
- pi 示例：hadoop jar ...examples.jar pi map任务数 样本数（样本越大越精准但越慢）
- 运行状态在 YARN WEB UI（http://node1:8088）查看；_SUCCESS 标记文件表示运行成功，part-r-00000 为结果文件。

**易错点**

- MapReduce 无需启动独立进程，运行在 YARN 容器内。
- 提交程序前需确保 HDFS 和 YARN 均已启动。
- 查看历史日志需同时配置日志聚合、启动 ProxyServer 和 JobHistoryServer，否则无法查看。

## 四、Hive 分布式 SQL 计算平台（高频）

**核心概念**

- Hive 是一款分布式 SQL 计算工具，主要功能是将 SQL 语句翻译成 MapReduce 程序运行。
- 写的是 SQL，执行的是 MapReduce，基于 Hive 为用户提供分布式 SQL 计算能力。
- 为什么要用 Hive：MapReduce 开发学习成本高、复杂查询开发难度大；Hive 提供类 SQL 语法，简单易上手，底层执行 MapReduce 完成分布式海量数据处理。

**Hive 架构**

| 组件 | 功能 |
|---|---|
| 元数据存储（Metastore） | 存储在关系数据库（如 MySQL、Derby）中；包括表名、列和分区及其属性、表属性（是否外部表等）、表数据所在目录等；提供 Metastore 服务进程 |
| Driver 驱动程序 | 包括语法解析器、计划编译器、优化器、执行器；完成 HQL 从词法分析到查询计划生成；封装在 Hive 依赖的 Jar 文件中，非独立服务进程 |
| 用户接口 | 包括 CLI（Shell 命令行）、JDBC/ODBC（ThriftServer）、WebGUI；提供 Hive Shell 和 ThriftServer 服务进程 |

![hive-architecture](images/09-hive-architecture.png)

**关键原理**

- Hive 是单机工具，只需部署在一台服务器，但可提交分布式运行的 MapReduce 程序。
- Hive 数据存储在 HDFS 的 /user/hive/warehouse 目录中。
- Hive 的库在 HDFS 上是一个以 .db 结尾的目录。
- 元数据库初始化：bin/schematool -initSchema -dbType mysql，初始化后在 MySQL 的 hive 库中创建 74 张元数据管理表。

**命令用法：Hive 启停**

| 命令 | 作用 |
|---|---|
| bin/hive --service metastore | 启动元数据管理服务（必须启动）；前台或 nohup 后台 |
| bin/hive | 启动 Hive Shell，可直接写 SQL |
| bin/hive --service hiveserver2 | 启动 HiveServer2（Thrift 服务，默认端口 10000）；供 beeline、DataGrip、DBeaver 等客户端连接 |
| bin/beeline | 内置 JDBC 客户端，连接地址 jdbc:hive2://node1:10000 |

## 五、Hive SQL 语法与核心概念

**数据类型**

| 分类 | 常用类型 | 说明 |
|---|---|---|
| 原始类型 | INT、BIGINT、DOUBLE、STRING、VARCHAR、TIMESTAMP、DATE、BOOLEAN | 与 MySQL 类似；DECIMAL 任意精度小数 |
| 复杂类型 | ARRAY | 有序同类型集合，如 array(1,2)，array[序号]取值（从 0 开始） |
| 复杂类型 | MAP | key-value 集合，key 须原始类型，如 map('a',1)，map[key]取值 |
| 复杂类型 | STRUCT | 字段集合，类型可不同，如 struct<c1 string,c2 int>，struct.子列名取值 |

**内部表与外部表**

| 对比项 | 内部表 | 外部表 |
|---|---|---|
| 创建语法 | CREATE TABLE ... | CREATE EXTERNAL TABLE ... LOCATION ... |
| 存储位置 | Hive 管理，默认 /user/hive/warehouse | 随意，LOCATION 指定 |
| 删除行为 | 删除元数据和存储数据 | 仅删除元数据，保留数据 |
| 理念 | Hive 管理表，持久使用 | 临时链接外部数据，可与其他工具共享 |
| 相互转换 | 内转外：ALTER TABLE stu SET TBLPROPERTIES('EXTERNAL'='TRUE') | 外转内：ALTER TABLE stu SET TBLPROPERTIES('EXTERNAL'='FALSE') |

**易错点：分隔符**

- Hive 默认列分隔符是 \001（ASCII 特殊字符，键盘打不出，某些编辑器显示为 SOH）。
- 自定义分隔符：ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'。
- 复杂类型分隔符：COLLECTION ITEMS TERMINATED BY ','（ARRAY 元素）、MAP KEYS TERMINATED BY ':'（MAP 的 K-V）。

**分区表**

- 概念：按字段将大文件切分成小文件（文件夹），每个分区是 HDFS 上的一个文件夹；支持多级分区（层级关系）。
- 语法：CREATE TABLE tablename(...) PARTITIONED BY (分区列 列类型, ...) ROW FORMAT DELIMITED FIELDS TERMINATED BY ''。
- 分区列在 PARTITIONED BY 中定义，不在普通列中定义。
- 添加分区：ALTER TABLE tablename ADD PARTITION (partition_key='partition_value')。
- 删除分区：ALTER TABLE tablename DROP PARTITION (partition_key='partition_value')；删除分区仅删除元数据，HDFS 文件夹保留。
- 分区表性能提升：指定分区列前提下减少被操作的数据量。

![partition-example](images/10-partition-example.png)

![multi-partition-example](images/11-multi-partition-example.png)

**分桶表**

- 概念：将表拆分到固定数量的不同文件中存储；分区是拆分到不同文件夹，分桶是拆分到不同文件。
- 语法：CREATE TABLE tablename(...) CLUSTERED BY (col) INTO num BUCKETS ROW FORMAT DELIMITED FIELDS TERMINATED BY ''。
- 开启分桶自动优化：set hive.enforce.bucketing=true（自动匹配 reduce task 数量与桶数量一致）。
- 分桶规则：基于分桶列的值进行 Hash 取模（Hash 结果除以桶数量取余数），确定数据归属哪个桶文件；同一 key 的数据在同一桶中。
- 数据加载：分桶表无法使用 LOAD DATA（LOAD 不触发 MapReduce，无法执行 Hash 计算），必须使用 INSERT SELECT（触发 MapReduce 进行 Hash 取模）。
- 性能提升：基于分桶列做单值过滤、JOIN（桶对桶）、GROUP BY 均可带来性能提升。
- 分区和分桶可以同时使用。

**数据加载与导出**

| 操作 | 语法 | 要点 |
|---|---|---|
| LOAD DATA | LOAD DATA [LOCAL] INPATH 'filepath' [OVERWRITE] INTO TABLE tablename | LOCAL 从本地复制（源文件保留）；不带 LOCAL 从 HDFS 移动（源文件消失）；OVERWRITE 覆盖 |
| INSERT SELECT | INSERT OVERWRITE或INTO TABLE tbl SELECT ... FROM ... | 将查询结果插入目标表；可用于分桶表（触发 MapReduce） |
| 导出 INSERT OVERWRITE | INSERT OVERWRITE [LOCAL] DIRECTORY 'path' [ROW FORMAT ...] SELECT ... | LOCAL 导出到 Linux 本地，不带 LOCAL 导出到 HDFS |
| 导出 bin/hive | bin/hive -e 'SQL' > file 或 bin/hive -f sql脚本 > file | 将 SQL 结果重定向到文件 |

**Hive 查询与函数**

- 基本查询语法与 MySQL 类似：SELECT、WHERE、GROUP BY、HAVING、ORDER BY、LIMIT、JOIN（内连接、左连接）。
- RLIKE：正则匹配，如 WHERE useraddress RLIKE '.*广东.*'。
- UNION：联合查询，UNION 自动去重，UNION ALL 不去重。
- Sampling 采样：TABLESAMPLE(BUCKET 3 OUT OF 10 ON username) 按列 Hash 分桶采样；TABLESAMPLE(100 ROWS) 按行数；TABLESAMPLE(1 PERCENT) 按百分比。
- 虚拟列：INPUT__FILE__NAME（数据行所在文件）、BLOCK__OFFSET__INSIDE__FILE（文件内偏移量）、ROW__OFFSET__INSIDE__BLOCK（HDFS 块内偏移，需 SET hive.exec.rowoffset=true）。
- 常用函数：show functions 查看全部；describe function extended 函数名 查看用法；数值函数 round、rand、abs、pi；集合函数 size、map_keys、map_values、array_contains、sort_array；类型转换 cast('1' as bigint)；日期函数 current_timestamp、current_date、year、month、day、datediff、date_add、date_sub。

**元数据库乱码解决**

- Hive 列注释、表注释中文乱码：在 Hive 的 MySQL 元数据库中修改字符集。
- 修改 COLUMNS_V2 表 COMMENT 列为 varchar(256) character set utf8。
- 修改 TABLE_PARAMS 表 PARAM_VALUE 列为 varchar(4000) character set utf8。
- 修改 PARTITION_PARAMS 和 PARTITION_KEYS 相关列字符集为 utf8。

## 六、面试高频问答速记

| 高频问题 | 一句话答题要点 |
|---|---|
| Hadoop 三大组件 | HDFS 分布式存储、MapReduce 分布式计算、YARN 分布式资源调度 |
| HDFS 主从角色 | NameNode 管理元数据和 DataNode、DataNode 存储数据、SecondaryNameNode 辅助合并元数据 |
| HDFS Block 大小与副本 | 默认 256MB，通过 dfs.blocksize 配置；副本默认 3 个，通过 dfs.replication 配置 |
| NameNode 如何管理元数据 | 基于 edits（流水账）和 fsimage（合并快照）配合；SecondaryNameNode 定期拉取并合并 |
| HDFS 读写流程 | NameNode 只做权限审批和元数据记录，客户端直连 DataNode 读写；写入时 DataNode 间构建 Pipeline 复制副本 |
| SecondaryNameNode 作用 | 通过 HTTP 从 NameNode 拉取 edits 和 fsimage，合并后返回给 NameNode |
| MapReduce 两种接口 | Map 分散处理、Reduce 汇总聚合；基于 YARN 运行 |
| YARN 两个角色 | ResourceManager 集群资源总调度、NodeManager 单机资源调度并管理容器 |
| YARN 容器是什么 | NodeManager 在服务器上预先占用的资源空间，程序运行在容器内无法突破资源限制 |
| MapReduce 与 YARN 关系 | MapReduce 基于 YARN 运行，无 YARN 无法运行 MapReduce；MapReduce 运行在 YARN 容器内无需独立进程 |
| Hive 是什么 | 将 SQL 翻译成 MapReduce 程序运行的分布式 SQL 计算工具；单机部署但提交分布式任务 |
| Hive 架构组件 | Metastore 元数据管理（存储在关系数据库）、Driver 驱动（解析编译优化执行）、用户接口（CLI/JDBC/WebGUI） |
| 内部表与外部表区别 | 内部表删除连数据一起删，外部表删除仅删元数据保留数据；外部表用 EXTERNAL 和 LOCATION |
| 分区表与分桶表区别 | 分区按字段拆分到不同文件夹，分桶按 Hash 取模拆分到固定数量文件 |
| 分桶表为何不能用 LOAD DATA | LOAD 不触发 MapReduce 无法执行 Hash 取模计算，必须用 INSERT SELECT |
| Hive 默认分隔符 | \001（ASCII 特殊字符），可通过 ROW FORMAT DELIMITED FIELDS TERMINATED BY 自定义 |
| 大数据 5V 特征 | Volume 体量、Velocity 速度、Variety 种类、Value 价值、Veracity 质量 |
| Hadoop 发行版 | Apache 开源社区版（官方）、CDH（Cloudera 最常用）、HDP（Hortonworks）、星环（国产） |

## 七、配图清单

> 配图统一所在路径：`D:\BaiduNetdiskDownload\a_学习资料\hadoop_面试笔记配图\`

| 图片文件名 | 插入位置 | 说明 |
|---|---|---|
| 01-hadoop-components.png | 一、Hadoop 概述 | HDFS、MapReduce、YARN 三大组件关系 |
| 02-hdfs-roles.png | 二、架构角色 | NameNode、DataNode、SecondaryNameNode 主从架构 |
| 03-fsimage-content.png | 二、NameNode 元数据管理 | fsimage 记录的文件系统元数据（文件/block/副本/权限） |
| 04-namenode-meta-files.png | 二、NameNode 元数据管理 | NameNode 基于 edits 和 fsimage 管理元数据 |
| 05-hdfs-write-flow.png | 二、数据读写流程 | 客户端→NameNode→DataNode Pipeline 写入 |
| 06-hdfs-read-flow.png | 二、数据读写流程 | 客户端→NameNode→DataNode 读取 |
| 07-fsck-check-replicas.png | 二、Block 块与副本 | hdfs fsck 检查文件副本数与块位置 |
| 09-hive-architecture.png | 四、Hive 架构 | Metastore、Driver、用户接口 |
| 10-partition-example.png | 五、分区表 | 按月份分区的文件夹结构 |
| 11-multi-partition-example.png | 五、分区表 | 年→月→日三级分区层级关系 |

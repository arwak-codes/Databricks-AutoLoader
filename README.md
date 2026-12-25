# Azure Databricks Auto Loader | Incremental File Ingestion

## 📌 Project Overview
This project demonstrates incremental file ingestion using Azure Databricks Auto Loader, PySpark, and Azure Data Lake Storage Gen2 (ADLS Gen2).
The pipeline monitors a source directory for new Parquet files and incrementally processes them using Spark Structured Streaming.
It demonstrates schema tracking, checkpointing, and streaming performance monitoring.

## 🛠️ Technologies Used
- Azure Databricks
- PySpark
- Databricks Auto Loader
- Apache Spark Structured Streaming
- Azure Data Lake Storage Gen2
- Parquet
- RocksDB

## 🏗️ Architecture
ADLS Gen2 (autosource) -> Databricks Auto Loader -> Spark Structured Streaming -> ADLS Gen2 (autosink/data)

## 📂 Storage Structure
Storage Account: storageacc \
Container: mycontainer

mycontainer/ \
├── autosource/ \
│   ├── table.parquet \
│   ├── titanic.parquet \
│   └── iris.parquet \
│ \
└── autosink/ \
    ├── check/ \
    │   └── sources/ \
    │       └── 0/ \
    │           └── rocksdb/ \
    │ \
    └── data/ \

## ⚙️ Implementation
### 1. Configure Auto Loader
```python
df = spark.readStream.format("cloudFiles").option("cloudFiles.format", "parquet").option("cloudFiles.schemaLocation","abfss://mycontainer@storageacc.dfs.core.windows.net/autosink/check").load("abfss://mycontainer@storageacc.dfs.core.windows.net/autosource")
```

### 2. Write Streaming Data
```python
df.writeStream.format("parquet").option("checkpointLocation","abfss://mycontainer@storageacc.dfs.core.windows.net/autosink/check").trigger(processingTime="10 seconds").start("abfss://mycontainer@storageacc.dfs.core.windows.net/autosink/data")
```

## 📊 Streaming Monitoring
The Databricks streaming dashboard was used to monitor:
- Input rate
- Processing rate
- Batch execution duration
- Streaming progress

images/streaming-dashboard.png

## 🧠 Key Learnings
- Configuring Auto Loader for incremental ingestion
- Reading Parquet files using Structured Streaming
- Managing schema inference and evolution
- Understanding streaming checkpoints
- Exploring RocksDB-based file discovery metadata
- Monitoring streaming performance

## 📁 Sample Files
The following Parquet files were used:
1. table.parquet
2. titanic.parquet
3. iris.parquet

These files demonstrate file ingestion and schema handling in a streaming environment.

## 🎯 Conclusion
This project provided hands-on experience with incremental file ingestion using Azure Databricks Auto Loader.
It helped me understand how Structured Streaming processes newly discovered files, maintains checkpoint state, and supports scalable data ingestion workflows.

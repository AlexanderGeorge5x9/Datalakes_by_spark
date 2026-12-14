# ☁️ Sparkify Cloud Data Lake with PySpark & AWS S3

> Distributed Apache Spark ETL pipeline transforming raw JSON event streams into partitioned Parquet tables.

![Apache Spark](https://img.shields.io/badge/PySpark-Data_Lake-E25A1C?style=flat-square&logo=apachespark&logoColor=white) ![AWS S3](https://img.shields.io/badge/AWS_S3-Parquet-FF9900?style=flat-square&logo=amazons3&logoColor=white) ![Python](https://img.shields.io/badge/Python-3.x-3776AB?style=flat-square&logo=python&logoColor=white)

![☁️ Sparkify Cloud Data Lake with PySpark & AWS S3](assets/hero_visual.png)

## 📌 Overview
Scales Sparkify's analytics architecture from a single-node database to a distributed Spark Data Lake. Reads raw JSON song and user-activity logs from S3, applies schema-on-read transformations, and writes partitioned Parquet tables back to S3 for downstream BI and ML.

## 📊 Key Metrics & Findings
| Metric | Value |
| :--- | :--- |
| **Log Events in Sample Archive** | 6,820 `NextSong` events |
| **Output Storage Format** | Columnar Apache Parquet with Hive-style partitioning |
| **Target Tables** | `songs`, `artists`, `users`, `time`, `songplays` |
| **Cloud Stack** | PySpark + `hadoop-aws` + AWS S3 / EMR |

## 🏗️ Workflow Architecture
```mermaid
flowchart LR
    A[(AWS S3 Raw JSON<br/>song_data & log_data)] --> B[PySpark Cluster<br/>etl.py]
    B --> C[Transform & Join<br/>Star Schema DataFrames]
    C --> D[(S3 Parquet Output)]
    D --> D1[songs/ partitioned by year, artist_id]
    D --> D2[time/ partitioned by year, month]
    D --> D3[songplays/ partitioned by year, month]
    D --> D4[users/ & artists/]
```

## 🔧 Code Quality & Fixes Applied
- Fixed `configparser.MissingSectionHeaderError` by adding `[AWS]` section to `dl.cfg` and updating `etl.py` to read `config.get('AWS', ...)` with environment-variable fallback.
- Removed `.ipynb_checkpoints/` clutter and added `.gitignore`.

## 📂 Repository Structure
```text
Datalakes_by_spark/
├── assets/hero_visual.png
├── data/ (log-data.zip, song-data.zip)
├── dl.cfg (template — use env vars for real keys)
├── etl.py
└── README.md
```

## 🚀 Quick Start
```bash
pip install pyspark
export AWS_ACCESS_KEY_ID=your_key
export AWS_SECRET_ACCESS_KEY=your_secret
python etl.py
```

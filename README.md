# flink-incremental-tpch-q3

## 1. Project Overview

This project implements an incremental processing approach for **TPC-H Query 3 (Q3)** using Apache Flink.

The system processes incoming data in batches and maintains intermediate join results and revenue aggregations using Flink state, avoiding repeated execution of the entire query.

The implementation is a simplified, Q3-specific approach inspired by research on incremental query processing.

## 2. Project Structure

```text
.
├── README.md
└── project/
    ├── pom.xml
    └── src/
```

The `project` folder contains the Java source code and Maven configuration.

## 3. Dataset

The TPC-H datasets are not included due to their size.

Two scale factors were used in the experiments:

- SF0.1: 15K customers, 150K orders, 600K lineitems.
- SF1.0: 150K customers, 1.5M orders, 6M lineitems.

The datasets can be generated using the official [TPC-H tools](https://www.tpc.org/tpc_documents_current_versions/current_specifications5.asp).


## 4. Validation and Experiments

The separate validation files and experimental outputs are not included in this repository.

The experiments cover:

- Correctness validation against PostgreSQL at ten checkpoints (all passed).
- Incremental processing performance on SF0.1 and SF1.0.
- Performance comparison across dataset scales.
- Join operator parallelism evaluation (1, 2, 4, and 8).

## 5. Technologies

Java · Apache Flink · Maven · PostgreSQL · TPC-H

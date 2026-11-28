# Resilient Vehicle Telemetry Platform with PySpark

Design and PySpark implementation of a telemetry platform for a **500,000-vehicle logistics fleet scenario** that streams engine temperature, speed, GPS and battery efficiency 24/7. The platform has to serve both real-time monitoring and historical predictive maintenance.

The notebook covers the architecture decisions and then proves the key ideas with runnable PySpark on a synthetic, deliberately skewed telemetry batch.

## Highlights

- **Data-skew detection:** with hash partitioning on `vehicle_model`, **61,000 of 65,000 rows landed in a single partition**, creating a classic straggler task.
- **Salting fix:** split the hot key into **16 salt buckets** and used a two-stage `(sum, count)` aggregation, so the averages stay exactly correct while the load spreads across partitions.
- **Narrow vs wide dependencies:** inspected the physical plan (`explain()`) to show where the `Exchange` shuffle creates a stage boundary, including Spark's map-side partial aggregation.
- **Hash vs range partitioning:** compared both and explained when each is the right choice.
- **Fault tolerance:** printed the RDD lineage graph to show recompute-based recovery instead of 3x replication.
- **Checkpointing:** an iterative job's lineage grew to **82 nodes**; checkpointing cut it to **2 nodes**, removing StackOverflow risk and bounding recovery time.

## Architecture topics covered

- Scale-out vs scale-up, and why the Three Vs (volume, velocity, variety) force horizontal scaling
- ACID vs BASE under the CAP theorem, and why coordinate ingestion should be AP / eventually consistent
- MapReduce logical flow (split, map, shuffle, sort, reduce) for total miles per vehicle model
- Why Spark's in-memory model beats disk-bound Hadoop MapReduce for iterative ML
- Lazy evaluation, DAGs and stages; data locality; caching vs checkpointing

## Tech stack

PySpark 3.5 (DataFrames, Spark SQL, RDDs), Parquet, Pandas, NumPy, Jupyter

## Run it

```bash
pip install -r requirements.txt
jupyter notebook
```

Runs on a local Spark session (`local[2]`). Java 8+ is required for Spark.

## Note

Built as a course project for Big Data Platforms & Analytics (M.Sc. Data Science & AI, BITS Pilani). The telemetry data is synthetic and generated inside the notebook.

"""The lakehouse: Delta Lake tables built from raw files with PySpark (module 3a).

PySpark is the Python interface to Apache Spark, an engine that splits work over
CPU cores (and, on a cluster, over machines). Delta Lake stores a table as Parquet
files plus a transaction log, which adds commits, history and safe rewrites to
plain files. Bronze tables copy raw files unchanged; silver tables clean them with
the same rules as dbt's staging models.

Spark and Delta Lake are an optional extra (``uv sync --extra spark``) that needs
Java 17. Modules here import ``pyspark`` and ``delta`` only inside functions, so
the rest of RideQueues, ``ridequeues --help`` included, works without them.
"""

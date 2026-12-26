"""Shared lakehouse logic (event schemas and validation rules), imported by the pipeline source in src/pipelines/.

No Spark session is needed to use it, so it is unit-tested locally (pyspark is only used for its type classes).
"""

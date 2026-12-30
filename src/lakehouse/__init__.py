"""Shared lakehouse logic: the layer transformations, event schemas and validation rules.

DataFrame-in, DataFrame-out functions with no Databricks API (DD-24), packaged as a wheel (src/pyproject.toml)
and installed on the serverless job tasks, whose entry points are in src/jobs/.
"""

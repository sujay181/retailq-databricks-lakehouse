"""RetailQ transformation library.

Everything here is a pure DataFrame -> DataFrame function, so it can be unit-tested
with a local SparkSession. The pipeline source files under src/pipelines only wire
these functions to tables; they hold no business logic of their own.
"""

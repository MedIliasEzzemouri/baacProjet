No Kubernetes manifest is deployed by this project. The existing Onyxia
Jupyter-PySpark service hosts Spark local[2] and DuckDB. This is execution
inside an Onyxia Kubernetes pod, not a distributed Spark cluster. S3 staging
uses boto3 to avoid adding the Hadoop S3A connector and its dependencies.

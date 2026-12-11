## Object storage
- The S3 compatible object storage of this environment is RustFS (`rustfs` service in `docker-compose.yaml`).
```text
endpoint (from the containers): http://rustfs:9000
access key: dataops
secret key: Ankara06
console: http://localhost:9001
```

## Connect spark_client and install pip packages
```commandline
docker exec -it spark_client bash
cd /dataops

source airflowenv/bin/activate
pip install boto3
```
## Copy the notebook to spark_client (another terminal, in the folder of docker-compose.yaml)
```commandline
docker cp notes/07_how_to_write_and_read_s3_pandas.ipynb spark_client:/dataops/
```

## Start jupyterlab
```commandline
jupyter lab --ip 0.0.0.0 --port 8888 --allow-root
```

## Open 07_how_to_write_and_read_s3_pandas.ipynb
- The notebook creates the `airflow-demo` bucket, writes a pandas dataframe to it and reads it back.

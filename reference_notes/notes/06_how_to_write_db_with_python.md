# Create database connection and tables
- The `traindb` database and the `train` user are created in [04_db_connection_and_SQLExecuteQueryOperator.md](04_db_connection_and_SQLExecuteQueryOperator.md).

## Connect spark_client, create virtualenv and install pip packages
```commandline
docker exec -it spark_client bash
cd /dataops
python3 -m pip install virtualenv
python3 -m virtualenv airflowenv
source airflowenv/bin/activate
pip install sqlmodel psycopg2-binary jupyterlab pandas
```
## Copy the notebook to spark_client (another terminal, in the folder of docker-compose.yaml)
```commandline
docker cp notes/06_how_to_write_db_with_python.ipynb spark_client:/dataops/
```
## Start jupyterlab
```commandline
jupyter lab --ip 0.0.0.0 --port 8888 --allow-root
```

## Open 06_how_to_write_db_with_python.ipynb
- http://localhost:8888 (the token is printed in the terminal)
- The database url in the notebook is `postgresql+psycopg2://...`. With a plain `postgresql://...` url, SQLAlchemy 2.1 and later look for the `psycopg` (version 3) driver, which is not installed here.

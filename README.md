# Airflow on local machine

#### create the golder

```
md airflow-docker
cd airflow-docker


wget https://airflow.apache.org/docs/apache-airflow/3.1.6/docker-compose.yaml

```

[input config]

```
vi .env

AIRFLOW_UID=50000
AIRFLOW_PROJ_DIR=.
AIRFLOW_IMAGE_NAME=apache/airflow:3.1.6
```

[initialize the airflow]

```
docker compose up airflow-init
```


#### after setup is completed

[start the airflow]

```
docker compose up

open docker compose up airflow-init

airflow/airflow
```

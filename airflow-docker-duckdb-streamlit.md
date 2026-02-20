
# How to Configure DuckDB and Streamlit with Airflow on a Docker Environment



## INTRO

After configuring our local Airflow environment on Docker, the next step before creating DAG pipelines is defining a **target database** where our pipeline will write its data. Think of this database as the “home” for all the results of our data processing — the place where raw inputs become structured, meaningful information.

In this series of articles, I’ll guide you through a small, practical project that will evolve as we go along. For this project, I’ve chosen a target database that has recently gained a lot of attention as one of the best free local databases, comparable to Postgres or MySQL: **DuckDB**.

DuckDB is designed with analytics in mind. Its columnar storage and query optimizations make it extremely fast for analytical workloads, even when running locally. By the end of this article, you’ll have a local DuckDB instance ready to serve as the foundation of your Airflow pipelines.

Press enter or click to view image in full size

![](https://miro.medium.com/v2/resize:fit:700/0*ceSQbp3gqAvSOmlv.png)

Of course, our architecture wouldn’t be complete without a **presentation layer** to showcase our data to stakeholders. Our tool of choice is **Streamlit**.

Streamlit is a Python-based web app framework that works seamlessly with DuckDB. It allows you to create interactive dashboards and visual reports, and it can be deployed locally. These qualities make it a perfect candidate for our project’s reporting layer.

## Why DuckDB?

So why choose DuckDB over more traditional databases like SQLite, Postgres, or MySQL? Here are a few compelling reasons:

1. **Columnar Data Storage**

Unlike traditional row-based databases, DuckDB stores data in a columnar format. This design makes analytical queries faster and more memory-efficient, especially when you only need to read a few columns from a large table.
2. **Local yet Powerful**

DuckDB runs entirely locally, meaning you don’t need to set up a server or deal with network configurations. Despite being local, it handles complex queries and large datasets with performance comparable to heavier database engines.
3. **SQL Support**

DuckDB offers robust SQL support, including window functions, joins, and aggregations. This makes it easy to write familiar SQL queries for analytics purposes without learning a new query language.
4. **Lightweight & Easy to Integrate**

Installing DuckDB is straightforward, and it integrates seamlessly with Python — perfect for Airflow operators and Python scripts in your pipelines.

In short, DuckDB is an ideal choice when you need a **fast, local, analytics-focused database** without the overhead of a traditional RDBMS setup. In the next section, we’ll dive into **how to install and configure DuckDB in a Dockerized Airflow environment**, so your pipelines will have a ready-to-use target database from day one.

## Setting up DuckDB and Streamlit in Docker Airflow

We will assume that you have already configured Airflow using the official **docker-compose.yaml** file as described in the previous article.

[**Getting Started with Apache Airflow on macOS (Using Docker)** \\
\\
**Hi, I’m Luigi. I share my notes, observations, analyses, and what I learned from the masters.**\\
\\
medium.com](https://medium.com/@gigilinux/getting-started-with-apache-airflow-on-macos-using-docker-061d9359b723?source=post_page-----c7c7670dc1b5---------------------------------------)

In this section, we extend the architecture by adding DuckDB for local analytical storage and Streamlit for lightweight data visualization.

## 1\. Clean up the environment

For a clean environment, open **Docker Desktop** and remove all containers, images, and volumes created in the previous article.

> _This step is not strictly required, but it helps avoid issues caused by stale images, volumes, or mismatched dependencies._

Press enter or click to view image in full size

![](https://miro.medium.com/v2/resize:fit:700/0*OrUtKZr8KrrXMCLO.png)

## 2\. Create a custom image with Airflow, DuckDB and the necessary Python dependencies

To use DuckDB from Airflow tasks, we need a **custom Airflow image** with the required Python libraries installed.

Inside your **airflow-docker** directory (or the directory containing your Airflow setup), create a file named **Dockerfile** (no extension):

```
FROM apache/airflow:3.1.6
```

```
RUN pip install --no-cache-dir duckdb pandas
USER airflow
```

Build the image:

```
user@MacBook % docker build -t airflow-duckdb:v1 .
```

In **docker-compose.yaml**, replace the default Airflow image with the custom one you just built:

```
# image: ${AIRFLOW_IMAGE_NAME:-apache/airflow:3.1.6}
  image: airflow-duckdb:v1
```

## 3\. Add a shared volume for DuckDB

DuckDB stores its data in a local file. To make this file accessible to both **Airflow** and **Streamlit**, we define a shared volume.

## Get Luigi M.’s stories in your inbox

Join Medium for free to get updates from this writer.

Subscribe

Subscribe

In the **volumes:** section of the Airflow services, add:

```
volumes:
  - ${AIRFLOW_PROJ_DIR:-.}/dags:/opt/airflow/dags
  - ${AIRFLOW_PROJ_DIR:-.}/logs:/opt/airflow/logs
  - ${AIRFLOW_PROJ_DIR:-.}/config:/opt/airflow/config
  - ${AIRFLOW_PROJ_DIR:-.}/plugins:/opt/airflow/plugins
  - ${AIRFLOW_PROJ_DIR:-.}/duckdb:/opt/airflow/duckdb   # Added volume for DuckDB
```

## 4\. Add Streamlit service

At the end of the **services:** section (after the **flower** service, for example), add the following Streamlit service. **Make sure the indentation is correct**:

```
streamlit: ## Add Streamlit
    image: python:3.11-slim  # lightweight Python image
    container_name: streamlit_app
    working_dir: /app
    volumes:
     - ./streamlit_app:/app       # folder with your app.py
     - ./duckdb:/app/data      # shared DuckDB file
    ports:
     - "8501:8501"                # Streamlit default port
    command: >
     sh -c "pip install streamlit duckdb pandas &&
             streamlit run test_app.py --server.port 8501 --server.address 0.0.0.0"
    restart: unless-stopped
```

This container:

- installs required dependencies at startup
- runs Streamlit on port **8501**
- reads the DuckDB file produced by Airflow

## 5\. Create the required folders

```
user@MacBook Documents % cd airflow-docker
user@MacBook airflow-docker % mkdir streamlit_app
user@MacBook airflow-docker % mkdir duckdb
```

- `streamlit_app/` → Streamlit application code
- `duckdb/` → DuckDB database files

DuckDB will automatically create **my\_database.duckdb** in this folder when first accessed.

## 6\. Restart Docker Compose

```
user@MacBook airflow-docker % docker compose down
[+] down 9/9
 ✔ Container airflow-docker-airflow-worker-1        Removed                1.3s
 ✔ Container airflow-docker-airflow-triggerer-1     Removed                1.2s
 ✔ Container airflow-docker-airflow-dag-processor-1 Removed                1.1s
 ✔ Container airflow-docker-airflow-scheduler-1     Removed                0.7s
 ✔ Container airflow-docker-airflow-apiserver-1     Removed                1.0s
 ✔ Container airflow-docker-airflow-init-1          Removed                0.0s
 ✔ Container airflow-docker-redis-1                 Removed                0.2s
 ✔ Container airflow-docker-postgres-1              Removed                0.2s
 ✔ Network airflow-docker_default                   Removed                0.2s
user@MacBook airflow-docker % docker compose up -d
[+] up 16/16
 ✔ Image python:3.11-slim                       Pulled                     5.9s
 ✔ Network airflow-docker_default               Created                    0.0s
 ✔ Container airflow-docker-redis-1             Healthy                   30.4s
 ✔ Container airflow-docker-postgres-1          Healthy                   30.4s
 ✔ Container streamlit_app                      Created                    0.1s
 ✔ Container airflow-docker-airflow-init-1      Exited                    30.3s
 ✔ Container airflow-docker-airflow-dag-processor-1 Created                0.1s
 ✔ Container airflow-docker-airflow-scheduler-1 Created                    0.1s
 ✔ Container airflow-docker-airflow-apiserver-1 Healthy                   45.2s
 ✔ Container airflow-docker-airflow-triggerer-1 Created                    0.1s
 ✔ Container airflow-docker-airflow-worker-1    Created                    0.1s
user@MacBook airflow-docker %
```

- Airflow WebUI will be available at: [http://localhost:8080](http://localhost:8080/)
- Streamlit dashboard (once an application will be created) will be available at: [http://localhost:8501](http://localhost:8501/)

## Let’s test our setup

Now that we’ve added DuckDB and Streamlit to our Dockerized Airflow architecture, let’s quickly test that everything works together: Airflow writing to DuckDB and Streamlit reading from it.

Press enter or click to view image in full size

![](https://miro.medium.com/v2/resize:fit:700/0*kt5U0eoloxuKLFoK.png)

## 1\. Create a Test DAG in Airflow

Inside your **dags/** folder, create a file called **test\_duckdb\_dag.py** with the following content.

```
from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import duckdb
```

```
def write_test_data():
    conn = duckdb.connect("/opt/airflow/duckdb/my_database.duckdb")
    conn.execute("""
    CREATE TABLE IF NOT EXISTS test_table (
        id INTEGER,
        name VARCHAR
    )
    """)
    conn.execute("INSERT INTO test_table VALUES (1, 'Alice'), (2, 'Bob')")
    conn.close()with DAG(
    dag_id="duckdb_test",
    start_date=datetime(2026, 2, 1),
    schedule=None,  # <-- use 'schedule' instead of 'schedule_interval'
    catchup=False,
) as dag:    task_write = PythonOperator(
        task_id="write_duckdb_data",
        python_callable=write_test_data
    )
```

> _The path_ **_/opt/airflow/duckdb\_data/my\_database.duckdb_** _matches the volume mount we defined in_ **_docker-compose.yaml_** _._

## 2\. Create a Minimal Streamlit App

Create a file called **streamlit\_app/test\_app.py** with the following test code:

```
import streamlit as st
import duckdb
import pandas as pd
```

```
# Connect to DuckDB
conn = duckdb.connect("/app/data/my_database.duckdb")  # path inside Streamlit container
df = conn.execute("SELECT * FROM test_table").df()# Display the table
st.title("DuckDB Test Table")
st.dataframe(df)
```

## 3\. Test the execution of the DAG

From the Airflow WebUI ( **http://localhost:8080/**) find the test DAG and execute it as shown in the pictures below to confirm that it executes without errors.

Press enter or click to view image in full size

![](https://miro.medium.com/v2/resize:fit:700/0*c_ezYM8yPBmqTzSt.png)

Press enter or click to view image in full size

![](https://miro.medium.com/v2/resize:fit:700/0*eYEgdRHfxYAAcxsy.png)

Press enter or click to view image in full size

![](https://miro.medium.com/v2/resize:fit:700/0*5lzokzrvbRuOb6Es.png)

## 4\. Test the Streamlit connection

At this point, both Airflow and Streamlit should be up and running.

Open your browser and navigate to:

[http://localhost:8501](http://localhost:8501/)

If everything is configured correctly, you should see the Streamlit application displaying the data written by Airflow into DuckDB (as shown in the image below).

Press enter or click to view image in full size

![](https://miro.medium.com/v2/resize:fit:700/0*RNZAMaq9UorbAYMY.png)

This confirms that:

- Airflow can write data to DuckDB
- DuckDB files are correctly shared via Docker volumes
- Streamlit can read from DuckDB and render the results

Our end-to-end pipeline — **orchestration → storage → presentation** — is now working.

## Conclusions

With this setup in place, our basic architecture is now complete. We have a fully local, Dockerized environment where Airflow orchestrates our workflows, DuckDB serves as the analytical datastore, and Streamlit provides a simple but powerful presentation layer. Together, these components form a lightweight yet production-inspired stack that is easy to reason about, quick to iterate on, and entirely free.

This foundation allows us to move beyond infrastructure concerns and focus on what really matters: building data pipelines that ingest, transform, and expose useful information. In the next steps of this project, we will start connecting to real data sources, modeling our data in DuckDB, and gradually enriching the Streamlit dashboards to turn raw data into insights.

From here on, the goal is not just to move data, but to shape it into something meaningful and accessible. This architecture gives us all the pieces we need to do exactly that.

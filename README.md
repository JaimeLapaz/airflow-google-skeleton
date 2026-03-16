# Airflow Google data platform skeleton

Repositorio base para arrancar una plataforma de pipelines en Airflow con:

- ingesta declarativa por nodos y dependencias
- motores de ingesta intercambiables (`bq_load`, `cloud_run`, `dataproc_batch`, `dataflow_stream`)
- transformación con Dataform por tags
- calidad con Dataplex
- ejemplo real de ingesta diaria con **2 orígenes raíz en paralelo** y el resto dependiente de esos 2

## Estructura

```text
.
├── Dockerfile
├── docker-compose.yaml
├── requirements.txt
├── .env.example
├── dags/
│   ├── register_pipelines.py
│   └── platform/
│       ├── __init__.py
│       ├── specs.py
│       ├── dag_factory.py
│       ├── pipelines.py
│       └── task_groups/
│           ├── __init__.py
│           ├── ingest.py
│           ├── transform.py
│           └── quality.py
├── config/
├── logs/
└── plugins/
```

## Qué necesitas para verlo en local

### Requisitos mínimos

- Docker Engine / Docker Desktop
- Docker Compose v2.14 o superior
- al menos 4 GB de memoria para Docker; 8 GB es más cómodo

## Arranque local

1. Copia el repo y entra en él.
2. Copia el fichero de entorno:

```bash
cp .env.example .env
```

En Linux, cambia `AIRFLOW_UID` al resultado de `id -u`.

3. Construye la imagen:

```bash
docker compose build
```

4. Inicializa la base de datos y el usuario admin:

```bash
docker compose up airflow-init
```

5. Arranca Airflow:

```bash
docker compose up -d
```

6. Abre la UI en:

```text
http://localhost:8080
```

Usuario: `airflow`

Password: `airflow`

## Cómo ver el grafo

1. Entra en la UI.
2. Activa el DAG `pl_sales_daily`.
3. Abre el DAG.
4. Ve a la pestaña **Graph**.

También puedes renderizar el DAG por CLI:

```bash
docker compose exec airflow-webserver airflow dags show pl_sales_daily
```

O guardarlo como imagen:

```bash
docker compose exec airflow-webserver airflow dags show pl_sales_daily --save /opt/airflow/dags/pl_sales_daily.png
```

## Qué DAG viene de ejemplo

`pl_sales_daily` modela este patrón:

- `erp_master` y `crm_master` corren en paralelo
- `orders`, `customers` y `products` dependen de que ambos terminen
- después se lanza Dataform
- después Dataplex

## Qué tocar primero

### 1. Proyecto y región

En `dags/platform/pipelines.py` cambia:

- `project_id`
- `region`
- nombres de jobs de Cloud Run
- batch payloads de Dataproc
- repo/tags de Dataform
- scans de Dataplex

### 2. Si solo quieres ver el grafo

No necesitas credenciales de GCP para que el DAG aparezca en la UI. Solo asegúrate de que los providers estén instalados y de que el DAG parsee bien.

### 3. Si quieres ejecutar de verdad

Tendrás que montar credenciales de GCP y crear una conexión `google_cloud_default` en Airflow, o usar ADC si tu imagen/contenedor las tiene disponibles.

## Siguiente crecimiento natural

Cuando esto crezca, añade por este orden:

1. carga de specs desde YAML/JSON
2. validación de specs
3. wrappers finos para defaults corporativos
4. tests de parseo de DAG
5. package/provider interno si ya reutilizas mucho la plataforma

# Weather ETL Pipeline with Apache Airflow
This project implements an ETL (Extract, Transform, Load) pipeline using Apache Airflow to collect real-time weather data from the OpenWeatherMap API, transform it, and load it into a PostgreSQL database.

The pipeline is fully containerized using Docker Compose and demonstrates practical data engineering skills including orchestration, API ingestion, and database integration.

## Architecture

### Extract

Fetches weather data for multiple global cities using the OpenWeatherMap API

### Transform

Cleans and structures key fields such as:

City

Temperature

Humidity

Timestamp

### Load

Stores transformed data into a PostgreSQL table (weather_data)

## Tech Stack

Apache Airflow

PostgreSQL

Docker & Docker Compose

Python

OpenWeatherMap API

## How to Run the Project
1️⃣ Clone the repository
git clone https://github.com/Ivy-Chemtai/ETL_pipeline.git
cd ETL_pipeline

2️⃣ Start Airflow and PostgreSQL
docker compose up -d

3️⃣ Access Airflow UI

URL: http://localhost:8080

Username: admin

Password: admin

## Database Access (pgAdmin)

Host: localhost

Port: 5432

Database: airflow

Username: airflow

Password: airflow

## Author

Ivy Chemtai

Aspiring Data Engineer | ETL | Airflow | SQL | Python
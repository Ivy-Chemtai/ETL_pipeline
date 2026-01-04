from airflow import DAG
from airflow.decorators import task
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.utils.dates import days_ago
from datetime import datetime, timedelta
import requests

# -----------------------
# CONFIG
# -----------------------
POSTGRES_CONN_ID = "postgres_default"
API_URL = "https://api.openweathermap.org/data/2.5/weather"
API_KEY = "ac8670c763a12e2492d8b79ccd4196ee"  # move to env var later

CITIES = [
    "Nairobi", "London", "Kampala", "Thika", "Beijing",
    "New York", "Paris", "Tokyo", "Sydney", "Moscow",
    "Berlin", "Madrid", "Rome", "Los Angeles", "Chicago",
    "Toronto", "Vancouver", "Dubai", "Singapore", "Hong Kong",
    "Bangkok", "Istanbul", "Cairo", "Johannesburg", "Buenos Aires",
    "Lagos", "Lima", "Mumbai", "Delhi", "Shanghai",
    "Seoul", "Mexico City", "Jakarta", "Rio de Janeiro", "Sao Paulo",
    "Karachi", "Manila", "Tehran", "Baghdad", "Dhaka",
    "Kinshasa", "Casablanca", "Algiers", "Accra",
]

default_args = {
    "owner": "airflow",
    "start_date": days_ago(1),
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

# -----------------------
# DAG
# -----------------------
with DAG(
    dag_id="etl_weather_pipeline",
    default_args=default_args,
    schedule_interval="@daily",
    catchup=False,
    tags=["etl", "weather"],
) as dag:

    # -----------------------
    # EXTRACT
    # -----------------------
    @task
    def extract_weather_data():
        results = []

        for city in CITIES:
            response = requests.get(
                API_URL,
                params={"q": city, "appid": API_KEY, "units": "metric"},
            )

            if response.status_code == 200:
                data = response.json()
                data["city"] = city
                results.append(data)
            else:
                print(f"Failed for {city}: {response.text}")

        return results

    # -----------------------
    # TRANSFORM (ONE CITY)
    # -----------------------
    @task
    def transform_weather_data(data):
        return {
            "city": data["city"],
            "description": data["weather"][0]["description"],
            "temperature": data["main"]["temp"],
            "feels_like": data["main"]["feels_like"],
            "min_temp": data["main"]["temp_min"],
            "max_temp": data["main"]["temp_max"],
            "pressure": data["main"]["pressure"],
            "humidity": data["main"]["humidity"],
            "wind_speed": data["wind"]["speed"],
            "recorded_at": datetime.utcfromtimestamp(data["dt"]),
            "sunrise": datetime.utcfromtimestamp(data["sys"]["sunrise"]),
            "sunset": datetime.utcfromtimestamp(data["sys"]["sunset"]),
        }

    # -----------------------
    # LOAD (ONE ROW)
    # -----------------------
    @task
    def load_weather_data(row):
        hook = PostgresHook(postgres_conn_id="postgres_default")
        conn = hook.get_conn()
        cursor = conn.cursor()

        cursor.execute("""
            CREATE TABLE IF NOT EXISTS weather_data (
                city VARCHAR(255),
                description TEXT,
                temperature FLOAT,
                feels_like FLOAT,
                min_temp FLOAT,
                max_temp FLOAT,
                pressure INT,
                humidity INT,
                wind_speed FLOAT,
                recorded_at TIMESTAMP,
                sunrise TIMESTAMP,
                sunset TIMESTAMP
            )
        """)

        cursor.execute("""
            INSERT INTO weather_data (
                city, description, temperature, feels_like,
                min_temp, max_temp, pressure, humidity,
                wind_speed, recorded_at, sunrise, sunset
            )
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
        """, (
            row["city"],
            row["description"],
            row["temperature"],
            row["feels_like"],
            row["min_temp"],
            row["max_temp"],
            row["pressure"],
            row["humidity"],
            row["wind_speed"],
            row["recorded_at"],
            row["sunrise"],
            row["sunset"],
        ))

        conn.commit()
        cursor.close()
        conn.close()

    # -----------------------
    # PIPELINE (TASK MAPPING)
    # -----------------------
    raw = extract_weather_data()
    transformed = transform_weather_data.expand(data=raw)
    load_weather_data.expand(row=transformed)



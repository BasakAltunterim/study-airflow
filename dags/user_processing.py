import pendulum
import requests
import csv
from airflow.sdk import dag, task
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.sdk.bases.sensor import PokeReturnValue
from airflow.providers.postgres.hooks.postgres import PostgresHook


@dag
def user_processing():

    create_table = SQLExecuteQueryOperator(
        task_id="create_table",
        conn_id="postgres",
        sql="""
            CREATE TABLE IF NOT EXISTS users where date='{{ds}}'(
                id SERIAL PRIMARY KEY,
                name VARCHAR(50),
                email VARCHAR(50)
            );
            ALTER TABLE users ADD COLUMN IF NOT EXISTS created_at TIMESTAMP;
        """,
    )

    @task.sensor(poke_interval=30, timeout=300)
    def is_api_available() -> PokeReturnValue:
        response = requests.get("https://jsonplaceholder.typicode.com/users")
        if response.status_code == 200:
            return PokeReturnValue(is_done=True, xcom_value=response.json())
        return PokeReturnValue(is_done=False, xcom_value=None)

    @task()
    def extract_user(fake_users):
        user = fake_users[0]
        return {
            "name": user["name"],
            "email": user["email"],
        }

    @task()
    def process_user(user_data):
        user_data["created_at"] = pendulum.now().strftime("%Y-%m-%d %H:%M:%S")
        with open("/tmp/users.csv", mode="w", newline="") as file:
            writer = csv.DictWriter(file, fieldnames=["name", "email", "created_at"])
            writer.writeheader()
            writer.writerow(user_data)
        return "/tmp/users.csv"

    @task()
    def store_user(csv_path):
        hook = PostgresHook(postgres_conn_id="postgres")
        hook.copy_expert(
            sql="COPY users (name, email, created_at) FROM STDIN WITH CSV HEADER",
            filename=csv_path,
        )

    store_user(process_user(extract_user(create_table >> is_api_available())))


user_processing()
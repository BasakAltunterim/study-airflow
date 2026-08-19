from airflow.sdk import dag, task

@dag
def sql_dag():
    @task.sql(
        conn_id="postgre"
    )
    def get_nb_xcoms():
        return "SELECT COUNT(*) FROM xcom"

    get_nb_xcoms()
sql_dag()


import time
from airflow.sdk import dag, task

@dag
def celery_dag():
   
    @task(queue="high_cpu")
    def task1():
        time.sleep(5)

    @task
    def task2():
        time.sleep(5)

    @task
    def task3():
        time.sleep(5)

    @task
    def task4(queue="high_cpu"):
        time.sleep(5)

    task1() >> task2() >> [task3(), task4()]

celery_dag()
from airflow.sdk import dag, task, Context
from typing import Dict, Any


# XCom ile manuel veri gönderme/alma
from airflow.sdk import dag, task, get_current_context


@dag
def xcom_dag():

    @task
    def a():
        context = get_current_context()

        val = 42

        context["ti"].xcom_push(
            key="my_key",
            value=val
        )

    @task
    def b():
        context = get_current_context()

        val = context["ti"].xcom_pull(
            task_ids="a",
            key="my_key"
        )

        print(val)

    a() >> b()


xcom_dag()

# Return üzerinden otomatik XCom
@dag
def out_xcom():

    @task
    def t1() -> int:
        val = 42
        return val

    @task
    def t2(val: int):
        print(val)

    val = t1()
    t2(val)


# Dictionary üzerinden XCom
@dag
def list_xcom():

    @task
    def a1() -> Dict[str, Any]:
        my_sentence = "hello, world"
        my_val = 42

        return {
            "my_val": my_val,
            "my_sentence": my_sentence
        }

    @task
    def a2(data: Dict[str, Any]):
        print(data["my_val"])
        print(data["my_sentence"])

    val = a1()
    a2(val)


# DAG'ları oluştur
xcom_dag()
out_xcom()
list_xcom()
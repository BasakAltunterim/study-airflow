from airflow.sdk import task,dag

@dag
def branch():
    @task
    def t1():
        return 1

    @task.branch
    def t2(val: int):
        if val==1:
            return "equal_1"
        return different_than_1
        

    @task
    def equal_1(val:int):
            print("equal to 1 {val}")

    @task
    def different_than_1(val:int):
        print("different than 1 {val}")

    val=t1()
    t2(val)>>[equal_1(val),different_than_1(val)]

branch()
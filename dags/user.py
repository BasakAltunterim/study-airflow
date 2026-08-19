from airflow.sdk import Asset, Context, asset
from typing import Any


@asset(
    schedule="@daily",
    uri="https://randomuser.me/api/",
)
def user(self) -> dict[str, Any]:
    import requests

    r = requests.get(self.uri, timeout=10)
    r.raise_for_status()
    return r.json()

@asset.multi(
        schedule=user,
        outlets=[
            Asset(name="user_location"),
            Asset(name="user_login")

        ]
)

def user_info(user: Asset, context: Context) -> list[dict[str, Any]]:
    user_data=context['ti'].xcom_pull(
        dag_id=user.name,
        task_ids=user.name,
        include_prior_dates=True,
    )
    return [
        user_data ["results"][0]["location"],
        user_data ["results"][0]["login"]
    ]


# airflow-study

Apache Airflow 3.0.0 üzerinde çalışan, özel bir Airflow provider paketi (`my-sdk`) ile genişletilmiş bir çalışma/deneme projesi.

## Proje Yapısı

```
airflow-study/
├── dockerfile                  # apache/airflow:3.0.0 tabanlı image, my-sdk'yi kurar
├── docker-compose.yml          # Ana compose dosyası (LocalExecutor: scheduler, dag-processor, apiserver, worker, triggerer + postgres + redis)
├── docker-compose-celery.yml   # Airflow'un resmi CeleryExecutor referans compose dosyası (redis + celery worker/flower ile)
├── .env                        # AIRFLOW_UID tanımı
├── fernet_key.py                # Airflow bağlantı şifreleri için örnek Fernet key üretme scripti
├── config/
│   └── airflow.cfg              # Airflow konfigürasyon dosyası (AIRFLOW_CONFIG olarak mount edilir)
├── plugins/                    # Boş — özel Airflow plugin'leri için ayrılmış klasör
├── logs/                       # Çalışan görevlerin log çıktıları (volume mount)
├── dags/                       # DAG tanımları
│   ├── xcom.py                   # XCom kullanım örnekleri: manuel push/pull, return-value XCom, dict XCom
│   ├── branch.py                  # @task.branch ile koşullu dallanma örneği
│   ├── celery.py                   # queue parametresiyle görev kuyruklama örneği (CeleryExecutor senaryosu)
│   ├── task_groups.py               # İç içe @task_group kullanım örneği
│   ├── user.py                       # @asset / @asset.multi ile veri-tabanlı (data-aware) scheduling örneği
│   ├── user_processing.py             # API'den kullanıcı çekip Postgres'e yazan uçtan uca örnek DAG
│   └── sql.py                          # my-sdk'nin @task.sql decorator'ını kullanan örnek DAG
├── my-sdk/                     # Özel Airflow provider paketi
│   ├── pyproject.toml
│   └── my_sdk/
│       ├── __init__.py           # get_provider_info() — provider'ı Airflow'a tanıtır
│       └── decorators/
│           └── sql.py              # @task.sql decorator implementasyonu
```

## my-sdk: `@task.sql` Decorator

`my-sdk`, Airflow'a `@task.sql` adında yeni bir TaskFlow decorator'ı ekleyen bir provider paketidir ([my-sdk/my_sdk/decorators/sql.py](my-sdk/my_sdk/decorators/sql.py)).

- `_SQLDecoratedOperator`, `DecoratedOperator` ile `SQLExecuteQueryOperator`'ı birleştirir.
- Python callable'ın return ettiği string (veya string listesi) SQL komutu olarak çalıştırılır.
- `sql_task()` fonksiyonu, `task_decorator_factory` ile bu operatörü bir TaskFlow decorator'ına çevirir ve `my_sdk/__init__.py` içindeki `get_provider_info()` ile Airflow'un provider sistemine kaydedilir.

Kullanım örneği ([dags/sql.py](dags/sql.py)):

```python
from airflow.sdk import dag, task

@dag
def sql_dag():
    @task.sql(conn_id="postgre")
    def get_nb_xcoms():
        return "SELECT COUNT(*) FROM xcom"

    get_nb_xcoms()

sql_dag()
```

## Diğer Örnek DAG'lar

`dags/` klasöründeki diğer dosyalar, Airflow TaskFlow API'sinin farklı özelliklerini deneyen bağımsız örneklerdir:

- **[dags/xcom.py](dags/xcom.py)** — Üç ayrı DAG üzerinden XCom kullanımını gösterir: `xcom_dag` manuel `xcom_push`/`xcom_pull` ile, `out_xcom` fonksiyon return değerinin otomatik XCom'a dönüşmesiyle, `list_xcom` ise dictionary döndüren bir görevle.
- **[dags/branch.py](dags/branch.py)** — `@task.branch` ile koşullu dallanma (branching) örneği; `t2` görevi bir değere göre hangi sonraki görevin çalışacağına karar verir.
- **[dags/celery.py](dags/celery.py)** — `@task(queue="high_cpu")` ile görevleri belirli bir kuyruğa yönlendirme örneği (CeleryExecutor senaryosunda anlamlı; şu an ana `docker-compose.yml` `LocalExecutor` kullanıyor).
- **[dags/task_groups.py](dags/task_groups.py)** — `@task_group` ile görevleri gruplama ve iç içe (nested) task group oluşturma örneği.
- **[dags/user.py](dags/user.py)** — `@asset` / `@asset.multi` ile veri-farkında (data-aware) scheduling örneği; `randomuser.me` API'sinden veri çeken bir asset ve ondan türeyen `user_location`/`user_login` asset'leri tanımlar.
- **[dags/user_processing.py](dags/user_processing.py)** — Uçtan uca örnek bir pipeline: `SQLExecuteQueryOperator` ile tablo oluşturma, `@task.sensor` ile bir API'nin hazır olmasını bekleme, kullanıcı verisini çekip CSV'ye yazma ve `PostgresHook.copy_expert` ile Postgres'e yükleme adımlarını içerir.

  > **Not:** Bu dosyadaki `create_table` görevinin SQL'inde (`CREATE TABLE ... users where date='{{ds}}'(...)`) sözdizimi hatası var ve hem burada hem `store_user` görevinde `conn_id="postgres"` kullanılıyor — projede tanımlı connection'ın adı ise `postgre`. Çalıştırılmadan önce düzeltilmesi gerekir (bkz. aşağıdaki "Karşılaşılan Sorunlar" bölümü, madde 3-4).

## Kurulum ve Çalıştırma

```bash
docker compose up -d --build
```

`my-sdk`, [dockerfile](dockerfile) içinde `pip install -e /opt/airflow/my-sdk` ile editable modda kurulur. **Önemli:** `my-sdk` klasörü bir volume olarak mount edilmez, image build sırasında `COPY` ile kopyalanır — bu yüzden `my-sdk` içinde değişiklik yaptıktan sonra `docker compose up -d --build` ile image'ın yeniden build edilmesi gerekir. `dags/`, `logs/`, `config/`, `plugins/` klasörleri ise volume mount olduğundan DAG değişiklikleri anında yansır.

## Karşılaşılan Sorunlar ve Çözümleri

Bu proje üzerinde çalışırken sırasıyla şu hatalarla karşılaşıldı:

### 1. `ModuleNotFoundError: No module named 'airflow.providers.common.compat.sdk'`

**Sebep:** [dockerfile](dockerfile)'daki `apache/airflow:3.0.0` base image'ı, `apache-airflow-providers-common-compat` paketinin eski bir sürümünü (1.6.0) içeriyordu. Bu sürümde `airflow.providers.common.compat.sdk` modülü henüz yoktu (daha sonraki bir sürümde eklendi).

**Çözüm:** [dockerfile](dockerfile)'a provider için bir minimum sürüm şartı eklendi:

```dockerfile
RUN pip install -e /opt/airflow/my-sdk "apache-airflow-providers-common-compat>=1.17.0"
```

### 2. `TypeError: task_decorator_factory() missing 1 required keyword-only argument: 'decorated_operator_class'`

**Sebep:** [my-sdk/my_sdk/decorators/sql.py](my-sdk/my_sdk/decorators/sql.py) içinde `task_decorator_factory()` çağrısında yazım hatası vardı: `decoreted_operator_class` (yanlış) yerine `decorated_operator_class` (doğru) kullanılmalıydı.

**Çözüm:** Yazım hatası düzeltildi ve image yeniden build edildi.

### 3. `AirflowNotFoundException: The conn_id 'postgres' isn't defined`

**Sebep:** [dags/sql.py](dags/sql.py) içinde `conn_id="postgres"` kullanılıyordu, ancak Airflow'da tanımlı connection'ın id'si `postgre` idi (sondaki "s" eksikti).

**Çözüm:** DAG'deki `conn_id` değeri, mevcut connection'a uyacak şekilde `"postgre"` olarak güncellendi.

### 4. `psycopg2.OperationalError: password authentication failed for user "postgres"`

**Sebep:** `postgre` connection'ı `postgres`/`postgres` kullanıcı adı ve şifresiyle tanımlıydı, ancak postgres container'ı (`docker-compose.yml`) `POSTGRES_USER: airflow` / `POSTGRES_PASSWORD: airflow` ile ayağa kalkıyor — yani `postgres` diye bir DB kullanıcısı yok.

**Çözüm:** Connection silinip doğru kimlik bilgileriyle yeniden oluşturuldu:

```bash
airflow connections add postgre \
  --conn-type postgres \
  --conn-host postgres \
  --conn-login airflow \
  --conn-password airflow \
  --conn-port 5432 \
  --conn-schema airflow
```

Bu düzeltmelerin ardından `sql_dag` başarıyla çalıştı ve `get_nb_xcoms` görevi `SELECT COUNT(*) FROM xcom` sorgusunu sorunsuz çalıştırdı.

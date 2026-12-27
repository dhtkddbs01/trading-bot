import pendulum
from airflow.sdk import dag, task
from trading_calendar import is_trading_day   # 공휴일 체크용
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator

# 세 Spark 태스크(bronze · silver · gold)가 같이 쓰는 설정
# 이미지와 앱 이름은 태스크마다 달라서 여기 넣지 않는다 (spark_pod 에서 넣음)
SPARK_CONF = [
    "--conf", "spark.kubernetes.namespace=trading-bot",
    "--conf", "spark.kubernetes.authenticate.driver.serviceAccountName=spark",
    "--conf", "spark.kubernetes.container.image.pullPolicy=Never",
    "--conf", "spark.kubernetes.driver.ownPersistentVolumeClaim=false",
    "--conf", "spark.executor.instances=2",
    "--conf", "spark.kubernetes.driver.secretKeyRef.AWS_ACCESS_KEY_ID=garage-spark:AWS_ACCESS_KEY_ID",
    "--conf", "spark.kubernetes.driver.secretKeyRef.AWS_SECRET_ACCESS_KEY=garage-spark:AWS_SECRET_ACCESS_KEY",
    "--conf", "spark.kubernetes.executor.secretKeyRef.AWS_ACCESS_KEY_ID=garage-spark:AWS_ACCESS_KEY_ID",
    "--conf", "spark.kubernetes.executor.secretKeyRef.AWS_SECRET_ACCESS_KEY=garage-spark:AWS_SECRET_ACCESS_KEY",
    "--conf", "spark.hadoop.fs.s3a.endpoint=http://garage-0.garage.trading-bot.svc.cluster.local:3900",
    "--conf", "spark.hadoop.fs.s3a.endpoint.region=garage",
    "--conf", "spark.hadoop.fs.s3a.path.style.access=true",
    "--conf", "spark.hadoop.fs.s3a.connection.ssl.enabled=false",
    "--conf", "spark.sql.streaming.checkpointFileManagerClass=org.apache.spark.internal.io.cloud.AbortableStreamBasedCheckpointFileManager",
]


def spark_pod(task_id: str, app_name: str, image: str, job_file: str, *job_args: str) -> KubernetesPodOperator:
    """쿠버네티스 모드 spark-submit 을 파드 하나로 실행하는 태스크를 만든다."""
    return KubernetesPodOperator(
        task_id=task_id,
        name=app_name,
        namespace="trading-bot",
        image=image,
        image_pull_policy="Never",
        service_account_name="spark",
        cmds=["/opt/spark/bin/spark-submit"],
        arguments=[
            "--master", "k8s://https://kubernetes.default.svc:443",
            "--deploy-mode", "cluster",
            "--name", app_name,
            "--conf", f"spark.kubernetes.container.image={image}",
            *SPARK_CONF,
            f"local:///opt/spark/jobs/{job_file}",
            *job_args,
        ],
        get_logs=True,
        on_finish_action="delete_pod",
    )


@dag(
    schedule="30 16 * * 1-5",
    start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Seoul"),  # 크론잡을 서울 시간대로 하기 위해
    catchup=False,
    tags=["ticks"],
)
def ticks_daily():
    @task.short_circuit
    def check_trading_day(ds: str) -> bool:
        result = is_trading_day(ds)
        return result

    # bronze 는 날짜를 받지 않는다 (Kafka 오프셋 체크포인트 기준)
    bronze = spark_pod("bronze", "bronze-ticks", "trading-bot-spark:1207", "bronze.py", "s3a://trading-lake")
    # silver · gold 는 실행 날짜({{ ds }})의 폴더를 처리한다 — 이미지 1215 에 silver.py · gold.py 가 있다
    silver = spark_pod("silver", "silver-ticks", "trading-bot-spark:1215", "silver.py", "{{ ds }}", "s3a://trading-lake")
    gold = spark_pod("gold", "gold-bars", "trading-bot-spark:1215", "gold.py", "{{ ds }}", "s3a://trading-lake")

    return check_trading_day() >> bronze >> silver >> gold

ticks_daily()

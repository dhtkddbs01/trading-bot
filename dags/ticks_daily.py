import pendulum
from airflow.sdk import dag, task
from trading_calendar import is_trading_day, open_time   # 공휴일 · 개장 시각 체크용
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from kubernetes.client import models as k8s

# Spark 태스크들이 같이 쓰는 설정
# 이미지와 앱 이름은 태스크마다 달라서 여기 넣지 않는다 (spark_pod 에서 넣음)
SPARK_CONF = [
    "--conf", "spark.kubernetes.namespace=trading-bot",
    "--conf", "spark.kubernetes.authenticate.driver.serviceAccountName=spark",
    "--conf", "spark.kubernetes.container.image.pullPolicy=Never",
    "--conf", "spark.kubernetes.driver.ownPersistentVolumeClaim=false",
    "--conf", "spark.executor.instances=2",
    "--conf", "spark.kubernetes.executor.secretKeyRef.AWS_ACCESS_KEY_ID=garage-spark:AWS_ACCESS_KEY_ID",
    "--conf", "spark.kubernetes.executor.secretKeyRef.AWS_SECRET_ACCESS_KEY=garage-spark:AWS_SECRET_ACCESS_KEY",
    "--conf", "spark.hadoop.fs.s3a.endpoint=http://garage-0.garage.trading-bot.svc.cluster.local:3900",
    "--conf", "spark.hadoop.fs.s3a.endpoint.region=garage",
    "--conf", "spark.hadoop.fs.s3a.path.style.access=true",
    "--conf", "spark.hadoop.fs.s3a.connection.ssl.enabled=false",
    "--conf", "spark.sql.streaming.checkpointFileManagerClass=org.apache.spark.internal.io.cloud.AbortableStreamBasedCheckpointFileManager",
]


def spark_pod(task_id: str, app_name: str, image: str, job_file: str, *job_args: str) -> KubernetesPodOperator:
    """쿠버네티스 모드 spark-submit 을 파드 하나로 실행하는 태스크를 만든다.

    client 모드 = 이 파드가 곧 드라이버. cluster 모드는 드라이버가 실패해도 spark-submit 이 0 으로 끝나
    Airflow 가 success 로 본다(12-30 확인). 드라이버 파드가 따로 남지도 않는다.
    """
    return KubernetesPodOperator(
        task_id=task_id,
        name=app_name,
        namespace="trading-bot",
        image=image,
        image_pull_policy="Never",
        service_account_name="spark",
        # 드라이버가 쓸 Garage 키 (실행기는 SPARK_CONF 의 secretKeyRef)
        env_from=[k8s.V1EnvFromSource(secret_ref=k8s.V1SecretEnvSource(name="garage-spark"))],
        # 이 파드의 이름 · IP — 아래 arguments 의 $(POD_NAME) · $(POD_IP) 를 쿠버네티스가 이 값으로 채운다
        env_vars=[
            k8s.V1EnvVar(name=name, value_from=k8s.V1EnvVarSource(field_ref=k8s.V1ObjectFieldSelector(field_path=path)))
            for name, path in (("POD_NAME", "metadata.name"), ("POD_IP", "status.podIP"))
        ],
        cmds=["/opt/spark/bin/spark-submit"],
        arguments=[
            "--master", "k8s://https://kubernetes.default.svc:443",
            "--deploy-mode", "client",
            "--name", app_name,
            "--conf", f"spark.kubernetes.container.image={image}",
            # 드라이버 파드가 사라지면 실행기 파드도 같이 정리되게
            "--conf", "spark.kubernetes.driver.pod.name=$(POD_NAME)",
            # 실행기가 드라이버를 찾는 주소 — 안 넣으면 파드 이름으로 찾다가 실패
            "--conf", "spark.driver.host=$(POD_IP)",
            *SPARK_CONF,
            f"local:///opt/spark/jobs/{job_file}",
            *job_args,
        ],
        get_logs=True,
        on_finish_action="delete_pod",
    )


@dag(
    schedule="30 16 * * 1-5",
    start_date=pendulum.datetime(2026, 10, 29, tz="Asia/Seoul"),  # 크론잡을 서울 시간대로 하기 위해
    catchup=False,
    tags=["ticks"],
    user_defined_macros={"open_time": open_time},  # 템플릿에서 {{ open_time(ds) }} 로 씀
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

    # 하루치가 다 들어왔는지 검사 — 기준에 못 미치면 이 태스크만 실패 (데이터는 이미 저장됨)
    quality_check = spark_pod(
        "quality_check", "quality-check", "trading-bot-spark:0102", "quality_check.py",
        "{{ ds }}", "s3a://trading-lake", "{{ open_time(ds) }}",  # 늦게 여는 날은 개장 시각이 다름
    )

    return check_trading_day() >> bronze >> silver >> gold >> quality_check

ticks_daily()

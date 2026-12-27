import pendulum
from airflow.sdk import dag, task
from trading_calendar import is_trading_day   # 공휴일 체크용
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator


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
    bronze = KubernetesPodOperator(
        task_id="bronze",
        name="bronze-ticks",
        namespace="trading-bot",
        image="trading-bot-spark:1207",        
        image_pull_policy="Never",
        service_account_name="spark",          
        cmds=["/opt/spark/bin/spark-submit"],
        arguments=[
            "--master", "k8s://https://kubernetes.default.svc:443",
            "--deploy-mode", "cluster",
            "--name", "bronze-ticks",
            "--conf", "spark.kubernetes.namespace=trading-bot",
            "--conf", "spark.kubernetes.authenticate.driver.serviceAccountName=spark",
            "--conf", "spark.kubernetes.container.image=trading-bot-spark:1207",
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
            "local:///opt/spark/jobs/bronze.py",
            "s3a://trading-lake",
        ],
        get_logs=True,
        on_finish_action="delete_pod",
    )

    return check_trading_day() >> bronze

ticks_daily()

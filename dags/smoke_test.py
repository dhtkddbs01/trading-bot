# dags/smoke_test.py — Airflow 동작 확인용 시험 DAG (손으로만 실행)
# 확인할 것 두 가지:
#   1) hello    — KubernetesExecutor 태스크 파드에서 print → 이 로그가 Garage 버킷 airflow-logs 에 남는지
#   2) kpo_echo — KubernetesPodOperator 가 trading-bot 네임스페이스에 파드를 띄울 권한이 있는지
from datetime import datetime

from airflow.sdk import dag, task
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator


@dag(schedule=None, start_date=datetime(2026, 12, 1), catchup=False, tags=["test"])
def smoke_test():
    # schedule=None — 자동 실행 없음(UI 에서 누를 때만) · catchup=False — 12-01 부터 밀린 날짜를 몰아서 돌리지 않음

    @task
    def hello():
        print("hello from KubernetesExecutor")

    kpo = KubernetesPodOperator(
        task_id="kpo_echo",
        name="kpo-echo",
        namespace="trading-bot",          # 차트의 파드 생성 권한(airflow-pod-launcher-role)이 걸린 곳
        image="busybox:1.38.0",           # 작은 리눅스 이미지 · 버전 고정
        cmds=["sh", "-c"],                # busybox 기본 실행은 sh 라 그대로 두면 바로 끝남 → 명령을 줌
        arguments=["echo hello from KubernetesPodOperator && date"],
        get_logs=True,                    # 파드 출력을 Airflow 태스크 로그로
        on_finish_action="delete_pod",    # 끝나면 파드 삭제
    )

    hello() >> kpo                        # hello 가 성공하면 kpo_echo 실행


smoke_test()

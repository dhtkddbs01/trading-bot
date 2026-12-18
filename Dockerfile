# 수신기(토스 WebSocket → Kafka) 이미지 — 서버는 k8s CronJob(k8s/receiver.yaml)이 평일 장 시간에만 실행, 데스크탑은 docker compose
FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY src/ src/
# 키(.env)는 이미지에 넣지 않는다 — compose 는 env_file, k8s 는 Secret toss-env 로 넘긴다
CMD ["python", "-u", "-m", "src.exchange.web_socket"]

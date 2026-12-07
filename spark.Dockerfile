# Spark 실행 이미지 = 공식 이미지 + Kafka · S3 jar + jobs/ — 쿠버네티스 모드(spark-submit --master k8s://)에서 사용
# 빌드(서버, 저장소 루트에서): sudo docker build -f spark.Dockerfile -t trading-bot-spark:<날짜> .
# 버전 근거: Maven Central POM — spark-sql-kafka-0-10_2.13 4.3.0 · spark-parent 4.3.0 · hadoop-aws 3.5.0 · hadoop-project 3.5.0
FROM apache/spark:4.3.0-scala2.13-java17-python3-ubuntu

# URL 로 받은 파일은 권한 600(root 만 읽음) → 이미지 사용자 spark(uid 185)가 읽도록 644
# /opt/spark/jars = Spark 기본 classpath → spark-submit 에 --jars · --packages 불필요

# Kafka 읽기 — format("kafka")
ADD --chmod=644 https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.13/4.3.0/spark-sql-kafka-0-10_2.13-4.3.0.jar /opt/spark/jars/
ADD --chmod=644 https://repo1.maven.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.13/4.3.0/spark-token-provider-kafka-0-10_2.13-4.3.0.jar /opt/spark/jars/
ADD --chmod=644 https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.9.2/kafka-clients-3.9.2.jar /opt/spark/jars/
ADD --chmod=644 https://repo1.maven.org/maven2/org/apache/commons/commons-pool2/2.13.1/commons-pool2-2.13.1.jar /opt/spark/jars/

# S3 연결 — s3a://(Garage). hadoop-aws 는 이미지 안 Hadoop(3.5.0)과 같은 버전, AWS SDK 는 Hadoop 3.5.0 이 빌드된 버전(bundle 약 686MB)
ADD --chmod=644 https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.5.0/hadoop-aws-3.5.0.jar /opt/spark/jars/
ADD --chmod=644 https://repo1.maven.org/maven2/software/amazon/awssdk/bundle/2.35.4/bundle-2.35.4.jar /opt/spark/jars/
ADD --chmod=644 https://repo1.maven.org/maven2/software/amazon/s3/analyticsaccelerator/analyticsaccelerator-s3/1.3.1/analyticsaccelerator-s3-1.3.1.jar /opt/spark/jars/
# 스트리밍 체크포인트를 S3 에 안전하게 — AbortableStreamBasedCheckpointFileManager(Spark 클라우드 문서: S3A 에선 기본 rename 방식 대신 권장)
ADD --chmod=644 https://repo1.maven.org/maven2/org/apache/spark/spark-hadoop-cloud_2.13/4.3.0/spark-hadoop-cloud_2.13-4.3.0.jar /opt/spark/jars/

# 작업 코드 → spark-submit 에서 local:///opt/spark/jobs/<파일>.py 로 가리킴 (코드를 고치면 이미지를 다시 빌드)
COPY jobs/ /opt/spark/jobs/

# Java runtime for Spark, taken from the official Temurin image
FROM eclipse-temurin:17-jre AS jre

FROM python:3.11-slim-bookworm
COPY --from=jre /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk \
    PATH=/opt/java/openjdk/bin:$PATH \
    PYTHONUNBUFFERED=1 \
    LAKEHOUSE_BASE_PATH=/app/lakehouse

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .
RUN pip install --no-cache-dir --no-deps -e . \
    # Download the Delta Lake jars at build time so containers start offline
    && python -m lakehouse warmup

CMD ["sh", "scripts/demo.sh"]

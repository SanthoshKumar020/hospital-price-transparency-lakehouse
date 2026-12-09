# Python 3.12 + Java 17 (Spark 3.5 needs Java 8/11/17; Delta 3.x needs 17+ for Spark 4, 17 is safe)
FROM python:3.12-slim

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 \
    PATH=$JAVA_HOME/bin:$PATH \
    PYTHONUNBUFFERED=1

RUN apt-get update -qq \
    && apt-get install -y -qq --no-install-recommends openjdk-17-jre-headless \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY requirements.txt .
# NOTE: this downloads the ~317 MB PySpark distribution once.
RUN pip install --no-cache-dir -r requirements.txt

COPY . .
CMD ["python", "main.py"]

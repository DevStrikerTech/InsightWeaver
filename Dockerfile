FROM python:3.11-slim
WORKDIR /app
COPY . .
RUN pip install --no-cache-dir .[dev,bq,genai]
ENV DAGSTER_HOME=/app/dagster_home
CMD ["dagster", "api", "grpc", "-h", "0.0.0.0", "-p", "4000"]

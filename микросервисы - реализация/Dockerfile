# Один Dockerfile на все сервисы: какой сервис собрать, задает аргумент SERVICE
FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY common ./common
ARG SERVICE
COPY ${SERVICE} ./service
ENV PYTHONUNBUFFERED=1
EXPOSE 8080
CMD ["uvicorn", "service.main:app", "--host", "0.0.0.0", "--port", "8080", "--no-access-log"]

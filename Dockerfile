FROM python:3.11-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app

# 实例与编排器共用同一镜像，靠启动命令区分角色。
EXPOSE 8000 8101 8102
CMD ["uvicorn", "app.coordinator:app", "--host", "0.0.0.0", "--port", "8000"]

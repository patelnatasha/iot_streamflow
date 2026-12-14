FROM python:3.11-slim
WORKDIR /opt/streamflow
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY app ./app
COPY sql ./sql
CMD ["python", "-m", "app.consumer"]

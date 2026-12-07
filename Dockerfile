FROM python:3.11-slim
WORKDIR /app
ENV PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1 PORT=8080
COPY requirements.txt .
RUN pip install -r requirements.txt
COPY mm ./mm
EXPOSE 8080
CMD ["sh", "-c", "uvicorn mm.app:app --host 0.0.0.0 --port ${PORT} --workers 1 --loop uvloop --http httptools"]

FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 RAYON_NUM_THREADS=2 TOKIO_WORKER_THREADS=2
WORKDIR /opt/lab
COPY requirements.txt .
RUN pip install --no-cache-dir --timeout 180 -r requirements.txt
COPY app app
COPY config config
USER 65534
CMD ["python","-m","app.main"]

FROM python:3.12-slim

WORKDIR /app
COPY app/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY app/main.py .

ENV DATA_FILE=/data/export.bin \
    BLOCK_SIZE=128 \
    MERGE_WINDOW_MS=5
EXPOSE 8000
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000"]

FROM python:3.9-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY src/ /app/

VOLUME /data

CMD ["python", "/app/upload_to_s3.py"]
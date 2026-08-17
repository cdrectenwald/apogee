FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt producer.py ./
RUN pip install --no-cache-dir -r requirements.txt
CMD ["python", "producer.py"]

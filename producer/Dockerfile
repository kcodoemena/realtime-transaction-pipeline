FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY generate_transactions.py .

ENTRYPOINT ["python", "generate_transactions.py"]
CMD ["--rate", "10", "--broker", "redpanda:9092"]

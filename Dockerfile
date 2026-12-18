FROM python:3.12-slim
RUN useradd --uid 10001 --no-create-home app
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY processor ./processor
COPY producer ./producer
USER 10001
CMD ["python", "-m", "processor.main"]

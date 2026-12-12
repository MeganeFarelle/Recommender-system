FROM python:3.12-slim
WORKDIR /app
RUN pip install --no-cache-dir confluent-kafka==2.6.1 "elasticsearch>=8.15,<9"
COPY indexeur.py .
CMD ["python", "-u", "indexeur.py"]

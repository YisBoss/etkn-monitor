FROM python:3.12-slim
WORKDIR /app
RUN pip install --no-cache-dir "psycopg2-binary==2.9.10"
COPY app.py .
ENV PYTHONUNBUFFERED=1
EXPOSE 8630
CMD ["python","-u","app.py"]

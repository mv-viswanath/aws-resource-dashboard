FROM python:3.12-slim

# Non-root user for security
RUN groupadd -r collector && useradd -r -g collector collector

WORKDIR /app

# Install dependencies first (layer cached until requirements.txt changes)
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy application source
COPY src/ ./src/
COPY main.py .

# Config directory is mounted at runtime (never bake credentials into the image)
RUN mkdir -p /app/config && chown collector:collector /app/config

USER collector

# src/ on the Python path
ENV PYTHONPATH=/app/src

CMD ["python", "main.py"]

# Note: you still need tesseract and poppler installed in the container image
FROM python:3.11-slim

RUN apt-get update && apt-get install -y --no-install-recommends \
    tesseract-ocr libtesseract-dev poppler-utils \
  && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY pyproject.toml README.md .
RUN pip install --no-cache-dir -e .

COPY docstream ./docstream
COPY .env.example ./.env

EXPOSE 8000
CMD ["uvicorn", "docstream.app.main:app", "--host", "0.0.0.0", "--port", "8000"]

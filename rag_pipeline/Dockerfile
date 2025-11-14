FROM python:3.12-slim

WORKDIR /app

# Upgrade pip
RUN pip install --upgrade pip

COPY shared/ /tmp/shared
RUN pip install /tmp/shared

# Install system dependencies for SQLite and FAISS
RUN apt-get update && apt-get install -y \
    sqlite3 \
    && rm -rf /var/lib/apt/lists/*

# Copy requirements and install dependencies
COPY rag_pipeline/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt 
RUN pip install --upgrade langchain langchain-milvus pymilvus

# Copy application files
COPY rag_pipeline/src/ ./src/

# Create directory for database
RUN mkdir -p /app/data

# Set Python to unbuffered mode for real-time logs
ENV PYTHONUNBUFFERED=1

# Default command
CMD ["python", "-m", "src.main"]

import os
from dotenv import load_dotenv, find_dotenv

# Load .env from repo root even when running from /src
#load_dotenv(find_dotenv())

#load_dotenv('rag_pipeline/.env')
class Config:
    """
    Configuration Settings for the RAG pipeline
    """

    RMQ_HOST = os.getenv('RMQ_HOST', 'localhost')

    EMBEDDING_HOST = os.getenv('OLLAMA_HOST', 'localhost')

    LLM_MODEL = 'mistral'

    VECTORDB_HOST = os.getenv('MILVUS_HOST', 'standalone')
    VECTORDB_PORT = os.getenv('MILVUS_PORT','19530')
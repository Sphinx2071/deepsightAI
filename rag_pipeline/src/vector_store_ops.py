from langchain_milvus import Milvus as LC_Milvus
from langchain_ollama import OllamaEmbeddings
from pymilvus import connections, utility
from src.config import Config
import threading, logging, time

from pymilvus import connections

class VectorStoreOps:
    def __init__(self):
        self.lock = threading.Lock()
        self.vector_store = None
        self.embedder = OllamaEmbeddings(model=Config.LLM_MODEL, base_url=Config.EMBEDDING_HOST)
        self.logger = logging.getLogger(f"VectorStoreOps.{self.__class__.__name__}")
        self.init_vector_store()

    def init_vector_store(self):
        connection_args = {
            "alias": "default",
            "uri": "http://standalone:19530"
        }

        self.logger.info(f'Connection args: \n{connection_args}')

        collection_name = "maritime_data"
        with self.lock:
            # Initialize vector store
            max_retries = 10
            retry_delay = 10
            for attempt in range(max_retries):
                self.logger.info(f'Attempt {attempt + 1}/{max_retries}: Connecting to Milvus at {connection_args['uri']}...')
                try:               

                    self.vector_store = LC_Milvus(
                        embedding_function=self.embedder,
                        collection_name=collection_name,
                        connection_args=connection_args,
                        auto_id=True
                    )
                    print('Milvus connected!')
                    self.logger.info('got past the pymilvus connection...')
                    collections = utility.list_collections()
                    print("Collections in Milvus:", collections)
                    break
                except Exception as e:
                    if attempt < max_retries - 1:
                        self.logger.warning(f'Connection failed: {e}. Retrying in {retry_delay}s')
                        time.sleep(retry_delay)
                    else:
                        self.logger.error("Max retries reached. Could not connect to Milvus")
                        
        self.logger.info(f'+++++ Vector store initialized')

    def upsert_texts(self, texts, metadatas=None, ids=None):
        """
        Upserts (adds or updates) a batch of documents to Milvus.
        - texts: list of strings
        - metadatas: list of dicts (optional)
        - ids: list of unique IDs (optional, for matching/updating)
        """
        with self.lock:
            return self.vector_store.add_texts(
                texts=texts,
                metadatas=metadatas,
                ids=ids  
            )

    def delete_by_ids(self, ids):
        """
        Delete documents from Milvus by their unique IDs.
        """
        with self.lock:
            return self.vector_store.delete(ids=ids)

    def delete_by_expr(self, expr):
        """
        Delete documents from Milvus using a boolean expression (e.g., "hour == '0300'").
        """
        with self.lock:
            return self.vector_store.delete(expr=expr)
        
    def retrieve(self, query, k=5, filter=None):
        """
        Retrieve the top-k most relevant documents for the query.
        - query: str (user question or search phrase)
        - k: number of results
        - filter: optional, to filter by metadata
        """
        print(filter)
        with self.lock:
            docs = self.vector_store.similarity_search(query, k=k)
            filtered_docs = [d for d in docs if d.metadata.get("grid") == "10TCQ42368489"]
        return filtered_docs



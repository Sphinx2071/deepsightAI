import time, sys, logging, signal
from src.config import Config
from src.vector_store_ops import VectorStoreOps
from src.rag_handlers import RAGHandlers

logging.basicConfig(
    level=logging.INFO,
    format='%(name)s - %(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.StreamHandler(),
    ]
)
from rmq_client import Rmq_Receiver, Rmq_Publisher

def main():
    logger = logging.getLogger(f"RAG.{__name__}")
    print("VECTORDB_HOST =", Config.VECTORDB_HOST)
    print("VECTORDB_PORT =", Config.VECTORDB_PORT)
    
    vector_store = VectorStoreOps()

    exchange_name = "events"
    rmq_host = Config.RMQ_HOST
    rag_publisher = Rmq_Publisher(rmq_host, exchange_name)

    data_handlers = RAGHandlers(vector_store, rag_publisher)

    # Dictionaries of routing keys : handlers
    # Routing keys are messages you would like to receive.
    # handlers are any callable code (can be object, method, lambda etc)
    handlers = {
        "rag.process": data_handlers.process_rag_query,
        "rag.index": data_handlers.handle_indexing_request
    }

    # Dictionary of queue name : routing key
    # These are the queues you consume from, along with routing keys
    queue_bindings ={
        "rag_requests": "rag.process",
        "rag_data": "rag.index"
    }

    # This builds receiver object, and will spawn a thread for each entry in your queue_bindings dictionary
    # Everytime you get a message it will be routed to the appropriate handler in your handlers dictionary
    receiver = Rmq_Receiver(rmq_host, exchange_name, queue_bindings, handlers)
    receiver.consume()

    logging.info("RAG processor is running and waiting for messages...")

    def shut_down(sig, frame):
         logger.info(f"Shutting down...")
         rag_publisher.close()
         sys.exit(0)

    signal.signal(signal.SIGINT, shut_down)   # Ctrl+C
    signal.signal(signal.SIGTERM, shut_down)  # Docker stop

    while True:
        time.sleep(1)

if __name__ == "__main__":
    main()
import logging, time
from src.vector_store_ops import VectorStoreOps
from src.config import Config
from langchain_community.llms import Ollama

class RAGHandlers:
    def __init__(self, vector_store: VectorStoreOps, publisher):
        self.vector_store = vector_store
        self.publisher = publisher
        self.logger = logging.getLogger(f"RAGHandler.{self.__class__.__name__}")
        self.llm = Ollama(model=Config.LLM_MODEL, base_url=Config.EMBEDDING_HOST)

    def process_rag_query(self, message):
        prompt = message.get('prompt')
        grid = message.get('grid')
        print(grid)

        docs = self.vector_store.retrieve(prompt, 8, grid)

        context = [doc.page_content for doc in docs]



        PROMPT = f"""
        You are a an advisor to a ships captain who is in charge of operational safety.
        Your job is to give sound advice and to summarize the data so that the captain can make a decision regarding ships operations.
        Use the data provided to answer all questions, and admit when you do not have data for a specific question.  You are responsible
        for making sure that decision makers are informed as to the conditions and what potential hazards are in the forecast:

        {context}

        Answer the users question provide hard data points in a bulleted list and recommendations in a following paragraph: {prompt}
        """

        answer = self.llm.invoke(PROMPT)

        response_payload = {
            "request_id": message.get('request_id'),
            "original_prompt": prompt,
            "grid": grid,
            "retrieved_count": len(docs),
            "summary": answer.strip(),
            "timestamp": time.time()
        }

        self.publisher.publish("rag.response", response_payload)






    def handle_indexing_request(self, message):
        # Convert your list of dicts
        text_records = [self.format_weather_record(r) for r in message]
        self.logger.info(f'message is type: {type(message)}\n{message}')
        grid =  message[0].get('grid')

        self.logger.info(f'grid is type: {type(grid)}\n{grid}')

        url = message[1].get('url')

        meta_list = [{
            'url': url,
            'grid': grid
        } for _ in text_records]

        self.vector_store.upsert_texts(texts=text_records, metadatas=meta_list,)

        self.logger.info('Insertion Complete')
           
    def format_weather_record(self, record):
        # Build a readable one-line summary with all values
        parts = [
            f"temperature_2m: {record.get('temperature_2m', '')}",
            f"apparent_temperature: {record.get('apparent_temperature', '')}",
            f"precipitation_probability: {record.get('precipitation_probability', '')}",
            f"precipitation: {record.get('precipitation', '')}",
            f"pressure_msl: {record.get('pressure_msl', '')}",
            f"surface_pressure: {record.get('surface_pressure', '')}",
            f"visibility: {record.get('visibility', '')}",
            f"wind_speed_10m: {record.get('wind_speed_10m', '')}",
            f"wind_speed_80m: {record.get('wind_speed_80m', '')}",
            f"wind_speed_120m: {record.get('wind_speed_120m', '')}",
            f"wind_speed_180m: {record.get('wind_speed_180m', '')}",
            f"wind_direction_10m: {record.get('wind_direction_10m', '')}",
            f"wind_direction_80m: {record.get('wind_direction_80m', '')}",
            f"wind_direction_120m: {record.get('wind_direction_120m', '')}",
            f"wind_direction_180m: {record.get('wind_direction_180m', '')}",
            f"wind_gusts_10m: {record.get('wind_gusts_10m', '')}"
            # skip 'fc_times' or handle if you want to embed times
        ]
        return ", ".join(parts)




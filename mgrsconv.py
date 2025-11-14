import os
import time
from langchain_community.document_loaders import PlaywrightURLLoader
from langchain_text_splitters import RecursiveCharacterTextSplitter

# Set your bot's User-Agent for politeness
os.environ["USER_AGENT"] = "Mozilla/5.0 (compatible; MyScraper/1.0; +https://example.com)"

# Use a tuple or list for URLs (with a comma)
urls = (
    "https://maritime-executive.com/article/fugitive-pirates-reach-somalia-and-evade-capture",
)

# Respect crawl-delay: 1s between requests
for url in urls:
    loader = PlaywrightURLLoader(urls=[url], headless=False)
    documents = loader.load()
    time.sleep(1)  # Be kind to the server

    text_splitter = RecursiveCharacterTextSplitter(chunk_size=2000, chunk_overlap=200)
    docs = text_splitter.split_documents(documents)

    # Print the first chunk if present (prevent IndexError)
    if docs:
        print(docs[0].page_content)
    else:
        print(f"No content extracted from {url}")

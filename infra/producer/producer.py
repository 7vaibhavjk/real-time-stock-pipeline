# Import necessary libraries
import time
import json
import requests
from kafka import KafkaProducer

# Constants for API and Kafka configuration
API_KEY = "ENTER_YOUR_FINNHUB_API_KEY"  # Replace with your actual API key (mine's in my .env file)
BASE_URL = "https://finnhub.io/api/v1/quote"
SYMBOLS = ["AAPL", "GOOGL", "MSFT", "AMZN", "TSLA"]

# Initialize Kafka producer
producer = KafkaProducer(
    bootstrap_servers=['localhost:29092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

# Function to fetch stock quote for a given symbol
def fetch_quote(symbol):
    url = f"{BASE_URL}?symbol={symbol}&token={API_KEY}"
    try:
        response = requests.get(url)
        response.raise_for_status()
        data = response.json()
        data['symbol'] = symbol
        data["fetched_at"] = int(time.time())
        return data
    except Exception as e:
        print(f"Error fetching data for {symbol}: {e}")
        return None

# Main loop to fetch quotes and produce to Kafka    
while True: 
    for symbol in SYMBOLS:
        quote = fetch_quote(symbol)
        if quote:
            print(f"Producing: {quote}")
            producer.send('stock-quotes', value=quote)
    time.sleep(6)
#Write your kafka producer code here

# Adapted from previous labs and using the kaggle api to download the dataset
from kafka import KafkaProducer
import time
import kagglehub
import pandas as pd
import os
import json

class Producer:
    def __init__(self, data_path: str, topic: str, servers: str = 'localhost:9092'):
        """
        PARAMETERS:
        - data_path : path to the data file (str)
        - topic    : the Kafka topic to send messages to
        - bootstrap_servers : the Kafka bootstrap servers
        """
        self.data_path = data_path
        self.data = self._load_data() # in this way I only need to modify _load_data if I want to change the data loading logic
        self.topic = topic
        self.producer = KafkaProducer(bootstrap_servers=servers)
        print("I am created ! - The Producer")
        
    def _load_data(self):
        # Implement data loading logic from the specified data file
        if self.data_path.endswith('.csv'):
            df = pd.read_csv(self.data_path)
            return df.to_dict(orient='records')
        
    def start(self):
        for record in self.data:
            print(f"Sending record to topic {self.topic}: {record}")
            time.sleep(0.01)  # Optional: Add a delay to simulate real-time streaming
            self.producer.send(self.topic, json.dumps(record).encode('utf-8'))          
            self.producer.flush()  # Ensure all messages are sent before exiting

if __name__ == "__main__":
    # Download latest version
    path = kagglehub.dataset_download("mlg-ulb/creditcardfraud")

    print("Path to dataset files:", path)

    producer = Producer(data_path=path + "/creditcard.csv", topic='raw_topic', servers='localhost:9092')
    producer.start()
from kafka import KafkaProducer
from threading import Thread
import time
import json

# Configuration Kafka
KAFKA_BROKER = 'localhost:9092'
TOPIC = 'test'  # topic que tu as créé

# Fonction pour envoyer des messages
def producer_thread(user_id):
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BROKER,
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )
    for i in range(5):
        message = {"user_id": user_id, "message": f"Hello from user {user_id}, msg {i}"}
        producer.send(TOPIC, value=message, key=str(user_id).encode('utf-8'))
        print(f"[Producer {user_id}] sent: {message}")
        time.sleep(1)  # pause 1s entre les messages
    producer.flush()

# Lancer plusieurs producteurs en parallèle
if __name__ == "__main__":
    threads = []
    for user_id in range(1, 4):  # 3 utilisateurs
        t = Thread(target=producer_thread, args=(user_id,))
        t.start()
        threads.append(t)

    for t in threads:
        t.join()

    print("Tous les messages ont été envoyés !")

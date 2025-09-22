import json
import time
import random
from threading import Thread
from kafka import KafkaProducer
from datetime import datetime

KAFKA_BROKER = 'localhost:9092'
TOPIC = 'pacemaker_data'

def producer_thread(patient_id):
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BROKER,
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )
    for i in range(20):  # Envoie 20 mesures par patient
        heart_rate = random.randint(60, 100)  # Simule un rythme cardiaque (bpm)
        timestamp = datetime.now().isoformat()
        message = {
            "patient_id": patient_id,
            "heart_rate": heart_rate,
            "timestamp": timestamp,
            "device_id": f"device_{patient_id}",
            "status": "normal" if 60 <= heart_rate <= 100 else "alert"
        }
        producer.send(
            TOPIC,
            value=message,
            key=str(patient_id).encode('utf-8')  # Clé = patient_id pour le partitionnement
        )
        print(f"[Patient {patient_id}] sent: {message}")
        time.sleep(random.uniform(0.5, 2.0))  # Intervalle aléatoire entre 0.5s et 2s
    producer.flush()

if __name__ == "__main__":
    threads = []
    for patient_id in range(1, 5):  # 4 patients
        t = Thread(target=producer_thread, args=(patient_id,))
        t.start()
        threads.append(t)
    for t in threads:
        t.join()
    print("Tous les messages ont été envoyés !")

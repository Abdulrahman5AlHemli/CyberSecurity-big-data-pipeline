import json
import socket
import time
from datetime import datetime

from confluent_kafka import Producer

KAFKA_BOOTSTRAP = "localhost:9092"
TOPIC = "ssh_logs"


def delivery_report(err, msg):
    if err is not None:
        print(f"Delivery failed: {err}")
    else:
        print(f"Sent to {msg.topic()} [{msg.partition()}] offset {msg.offset()}")


def main():
    producer_conf = {
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "client.id": socket.gethostname(),
    }
    producer = Producer(producer_conf)

    log_path = "data/ssh_dataset/Linux_2k.log"   # same file we used for batch

    with open(log_path, "r") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue

            event = {
                "raw_message": line,
                "ingest_source": "Linux_2k_dataset",
                "ingest_time": datetime.utcnow().isoformat(),
            }

            producer.produce(
                TOPIC,
                json.dumps(event).encode("utf-8"),
                callback=delivery_report,
            )
            producer.poll(0)

            # slow it down a bit so you can see the stream
            time.sleep(0.05)

    producer.flush()
    print("Finished sending log lines.")


if __name__ == "__main__":
    main()


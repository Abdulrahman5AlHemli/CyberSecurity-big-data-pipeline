import json
import random
import time
from datetime import datetime, timezone
from kafka import KafkaProducer

# Kafka config
producer = KafkaProducer(
    bootstrap_servers=["localhost:9092"],
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

EVENT_TYPES = ["failed_login", "successful_login", "sudo_command", "file_access"]

USERS = ["root", "admin", "abdul", "service", "dbuser"]
HOSTNAMES = ["server-1", "server-2", "web-1", "db-1"]
IPS = ["192.168.1." + str(i) for i in range(10, 50)]

SUDO_COMMANDS = [
    "rm -rf /var/log/*",
    "useradd hacker",
    "passwd root",
    "iptables -F",
    "chown -R root:root /etc",
]

SENSITIVE_FILES = [
    "/etc/shadow",
    "/etc/passwd",
    "/var/log/auth.log",
    "/var/www/html/config.php",
]


def now_iso():
    return datetime.now(timezone.utc).isoformat()


def random_event():
    base = {
        "event_id": f"e_{random.randint(100000, 999999)}",
        "username": random.choice(USERS),
        "ip_address": random.choice(IPS),
        "hostname": random.choice(HOSTNAMES),
        "source_app": random.choice(["ssh", "web_app", "vpn"]),
        "timestamp": now_iso(),
        "geo_country": "SA",
        "geo_city": "Dhahran",
        "severity": "low",
    }

    etype = random.choice(EVENT_TYPES)
    base["event_type"] = etype

    if etype == "failed_login":
        base["status"] = "failure"
        base["message"] = f"Failed password for {base['username']} from {base['ip_address']} port 54321 ssh2"
        base["severity"] = "medium"

    elif etype == "successful_login":
        base["status"] = "success"
        base["message"] = f"Accepted password for {base['username']} from {base['ip_address']} port 54321 ssh2"

    elif etype == "sudo_command":
        cmd = random.choice(SUDO_COMMANDS)
        base["status"] = "success"
        base["command"] = cmd
        base["message"] = f"{base['username']} ran sudo command: {cmd}"
        base["severity"] = "high" if "rm -rf" in cmd or "shadow" in cmd else "medium"

    elif etype == "file_access":
        path = random.choice(SENSITIVE_FILES)
        base["status"] = "success"
        base["file_path"] = path
        base["access_type"] = "read"
        base["message"] = f"{base['username']} accessed file {path}"
        base["severity"] = "medium"

    return base


def main():
    topic = "security_logs"
    print(f"Sending events to Kafka topic '{topic}' (Ctrl+C to stop)...")

    try:
        while True:
            event = random_event()
            producer.send(topic, event)
            print(event)
            # adjust speed here
            time.sleep(0.5)
    except KeyboardInterrupt:
        print("\nStopping producer...")
    finally:
        producer.flush()
        producer.close()


if __name__ == "__main__":
    main()


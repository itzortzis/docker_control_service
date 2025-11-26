
import os
import sys
import time
import json
import subprocess
from passlib.hash import bcrypt
from cryptography.fernet import Fernet
from confluent_kafka import Consumer, KafkaException, OFFSET_BEGINNING

with open("config.json", "r") as f:
    config = json.load(f)

COMPOSE_DIRECTORY = config["compose_dir"]
HTPASSWD_PATH = config["htpasswd_path"]
FERNET_KEY = config["fernet_key"]
BOOTSTRAP_SERVERS = config["bootstrap_servers"]
TOPIC = config["topic"]
SASL_USERNAME = config["sasl_username"]
SASL_PASSWORD = config["sasl_password"]


conf = {
    'bootstrap.servers': BOOTSTRAP_SERVERS,
    'group.id': 'python-sasl-consumer-group-1',
    'auto.offset.reset': 'latest',
    'security.protocol': 'SASL_PLAINTEXT',
    'sasl.mechanism': 'PLAIN',
    'sasl.username': SASL_USERNAME,
    'sasl.password': SASL_PASSWORD,
    'enable.auto.commit': True 
}


def decrypt_password(encrypted_password_bytes):
    """
    Uses Fernet to decrypt the given hash
    """
    f_decrypt = Fernet(FERNET_KEY)
    decrypted_password_bytes = f_decrypt.decrypt(encrypted_password_bytes)
    original_password = decrypted_password_bytes.decode()

    return original_password


def parse_message(message):
    """
    Extracts the received kafka message
    """
    try:
        message_data = json.loads(message) 

        if 'password' not in message_data:
            return {"is_valid": False, "name": "", "pass": ""}
        
        if 'name' not in message_data:
            return {"is_valid": False, "name": "", "pass": ""}

        return {
            "is_valid": True, 
            "name": message_data['name'], 
            "pass": message_data['password']
        }
        

    except json.JSONDecodeError as e:
        return {"is_valid": False, "name": "", "pass": ""}
        

def run_docker_compose(action):
    """
    Handles 'docker compose up -d' or 'docker compose down' commands
    """
    try:
        os.chdir(COMPOSE_DIRECTORY)
        command = ["docker-compose"] + action.split()

        print(f"Executing command: {' '.join(command)} in directory: {COMPOSE_DIRECTORY}")
        
        result = subprocess.run(
            command, 
            capture_output=True, 
            text=True, 
            check=True
        )
        return {"executed": True, "message": result.stdout}
        
    except FileNotFoundError:
        return {"executed": False, "message": "docker compose file not found"}
    except subprocess.CalledProcessError as e:
        return {"executed": False, "message": e.stderr}
    except Exception as e:
        return {"executed": False, "message": e}
    finally:
        os.chdir(os.path.dirname(os.path.abspath(__file__)))


def generate_hash_from_password(name, password):
    """
    Uses bcrypt to generate a has from the given password
    """
    passwd = decrypt_password(password.encode())
    

    hashed = bcrypt.using(rounds=5).hash(passwd)
    line = f"{name}:{hashed}\n"

    with open(HTPASSWD_PATH, "a") as f:
        f.write(line)


def registry_control(message):
    msg = parse_message(message)
    # print(msg)
    
    if not msg['is_valid']:
        return {"status": 1}

    res = run_docker_compose("down")
    if not res["executed"]:
        return {"status": 2}
    time.sleep(3)


    # if res['name'] and res['pass']:
    generate_hash_from_password(msg['name'], msg['pass'])

    time.sleep(3)
    

    run_docker_compose("up -d")
    if not res["executed"]:
        return {"status": 3}

    return {"status": 0}


def start_consumer():
    """
    Initializes and runs the Kafka consumer loop.
    """
    try:
        c = Consumer(conf)
        c.subscribe([TOPIC])

        while True:
            msg = c.poll(timeout=1.0) 

            if msg is None:
                continue
            if msg.error():
                if msg.error().fatal():
                    sys.stderr.write(f'Fatal Error: {msg.error()}\n')
                    break
                if msg.error().code() != KafkaException.PARTITION_EOF:
                    sys.stderr.write(f'Consumer error: {msg.error()}\n')
                continue

            
            message_value = msg.value().decode('utf-8', 'ignore')
            print("-" * 50)
            print(message_value)

            res = registry_control(message_value)
            print(f"Status: {res['status']}")
            
            print("-" * 50)

    except KeyboardInterrupt:
        sys.stderr.write('%% Aborted by user\n')

    except Exception as e:
        sys.stderr.write(f'An unexpected error occurred: {e}\n')

    finally:
        # Clean shutdown
        # print("Closing consumer...")
        c.close()


if __name__ == "__main__":
    start_consumer()
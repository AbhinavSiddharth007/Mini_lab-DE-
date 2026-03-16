import asyncio
import argparse
import random
import signal
import string
import time
import io

from aiokafka import AIOKafkaProducer
from fastavro import schemaless_writer


avro_schema = {
    "type": "record",
    "name": "Event",
    "fields": [
        {"name": "user", "type": "string"},
        {"name": "event", "type": "string"},
        {"name": "amount", "type": "double"},
        {"name": "ts", "type": "long"}
    ]
}

def serialize_avro(record):
    bytes_writer = io.BytesIO()
    schemaless_writer(bytes_writer, avro_schema, record)
    return bytes_writer.getvalue()

def now_millis():
    return int(time.time() * 1000)

def rand_user(n=6):
    letters = string.ascii_lowercase + string.digits
    return "u_" + "".join(random.choice(letters) for _ in range(n))

def make_event():
    return {
        "user": rand_user(),
        "event": random.choice(["click","view","purchase","add_to_cart","login"]),
        "amount": round(max(0.0, random.gauss(10.0, 5.0)), 2),
        "ts": now_millis()
    }

async def produce_forever(bootstrap, topic, rps):

    producer = AIOKafkaProducer(
        bootstrap_servers=bootstrap,
        value_serializer=serialize_avro,
        linger_ms=5,
        acks="all",
        enable_idempotence=True,
    )

    await producer.start()

    delay = 1.0 / max(1, rps)

    try:
        while True:
            evt = make_event()
            md = await producer.send_and_wait(topic, value=evt)

            print(f"sent partition={md.partition} offset={md.offset} value={evt}")

            await asyncio.sleep(delay)

    finally:
        await producer.stop()

def main():

    ap = argparse.ArgumentParser()
    ap.add_argument("--bootstrap", default="localhost:9092")
    ap.add_argument("--topic", default="hsudemo")
    ap.add_argument("--rps", type=int, default=20)
    args = ap.parse_args()

    loop = asyncio.get_event_loop()

    task = loop.create_task(produce_forever(args.bootstrap, args.topic, args.rps))

    try:
        loop.run_forever()
    finally:
        task.cancel()
        loop.close()

if __name__ == "__main__":
    main()
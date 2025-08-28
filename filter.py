import json
import uuid
from confluent_kafka import Consumer, Producer

random_group_id = f"csv-filter-group-{uuid.uuid4()}"

c = Consumer({
    'bootstrap.servers': 'localhost:9092',
    'group.id': random_group_id,
    'auto.offset.reset': 'earliest',
    'enable.auto.commit': False
})
p = Producer({'bootstrap.servers': 'localhost:9092'})

c.subscribe(['raw-data'])

try:
    while True:
        msg = c.poll(1.0)
        if not msg:
            continue
        if msg.error():
            print("Error:", msg.error())
            continue

        record = json.loads(msg.value().decode('utf-8'))
        email = record.get('email', "")

        if "@" in email:
            print("Filtered record:", record)
            p.produce('filtered-data', value=json.dumps(record).encode('utf-8'))
            p.poll(0)
            

        c.commit(asynchronous=False)

finally:
    c.close()
    p.flush()
 

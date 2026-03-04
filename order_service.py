from fastapi import FastAPI
import uuid
import json
import pika  # RabbitMQ

app = FastAPI()

def publish_event(event_name, payload):
    connection = pika.BlockingConnection(pika.ConnectionParameters("localhost"))
    channel = connection.channel()
    channel.exchange_declare(exchange="events", exchange_type="topic")
    channel.basic_publish(
        exchange="events",
        routing_key=event_name,
        body=json.dumps(payload)
    )
    connection.close()

@app.post("/orders")
def create_order(order: dict):
    order_id = str(uuid.uuid4())
    event = {"order_id": order_id, "items": order["items"]}
    publish_event("order.created", event)
    return {"status": "received", "order_id": order_id}
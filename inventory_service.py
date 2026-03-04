from fastapi import FastAPI
import pika, json, threading

app = FastAPI()

# ---------------------------
# In-memory inventory store
# ---------------------------
inventory = {
    "A1": 10,
    "B2": 5,
    "C3": 10
}

# ---------------------------
# RabbitMQ publisher
# ---------------------------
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

# ---------------------------
# Event consumer callback
# ---------------------------
def handle_order_created(ch, method, properties, body):
    event = json.loads(body)
    order_id = event["order_id"]
    items = event["items"]

    print("Received order.created:", event)

    # Check stock
    can_fulfill = True
    for item in items:
        sku = item["sku"]
        qty = item["qty"]

        if sku not in inventory or inventory[sku] < qty:
            can_fulfill = False
            break

    if can_fulfill:
        # Deduct stock
        for item in items:
            inventory[item["sku"]] -= item["qty"]

        publish_event("inventory.reserved", {"order_id": order_id})
        print("Published inventory.reserved")
    else:
        publish_event("inventory.failed", {"order_id": order_id})
        print("Published inventory.failed")

# ---------------------------
# RabbitMQ consumer thread
# ---------------------------
def start_consumer():
    connection = pika.BlockingConnection(pika.ConnectionParameters("localhost"))
    channel = connection.channel()
    channel.exchange_declare(exchange="events", exchange_type="topic")

    channel.queue_declare(queue="inventory")
    channel.queue_bind(exchange="events", queue="inventory", routing_key="order.created")

    print("Inventory consumer waiting for messages...")
    channel.basic_consume(queue="inventory", on_message_callback=handle_order_created, auto_ack=True)
    channel.start_consuming()

# Run consumer in background thread
threading.Thread(target=start_consumer, daemon=True).start()

# ---------------------------
# API Endpoints
# ---------------------------

@app.get("/inventory")
def get_inventory():
    return inventory

@app.post("/inventory/update")
def update_inventory(update: dict):
    sku = update["sku"]
    qty = update["qty"]
    inventory[sku] = qty
    return {"status": "updated", "sku": sku, "qty": qty}

@app.post("/inventory/add")
def add_inventory(add: dict):
    sku = add["sku"]
    qty = add["qty"]
    inventory[sku] = inventory.get(sku, 0) + qty
    return {"status": "added", "sku": sku, "qty": inventory[sku]}
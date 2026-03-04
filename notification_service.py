import pika, json

def send_email(message):
    print("EMAIL:", message)

def handle_inventory_events(ch, method, properties, body):
    event = json.loads(body)
    if method.routing_key == "inventory.reserved":
        send_email(f"Order {event['order_id']} confirmed!")
    else:
        send_email(f"Order {event['order_id']} failed due to stock issues.")

connection = pika.BlockingConnection(pika.ConnectionParameters("localhost"))
channel = connection.channel()
channel.exchange_declare(exchange="events", exchange_type="topic")

channel.queue_declare(queue="notifications")
channel.queue_bind(exchange="events", queue="notifications", routing_key="inventory.*")

channel.basic_consume(queue="notifications", on_message_callback=handle_inventory_events, auto_ack=True)
channel.start_consuming()
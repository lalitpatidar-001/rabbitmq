/*
🔹 1️⃣ What is an Exchange?
Exchange = the entry point for messages in RabbitMQ
Publisher never sends directly to a queue; it sends to an exchange
Exchange decides which queue(s) receive the message based on its type and routing key
*/

/*
🔹 2️⃣ Exchange Types
Type	How it works	Use case
Direct ->	Routes message to queues with matching routing key	Targeted delivery, e.g., orders.new → order-service queue
Fanout ->	Routes message to all bound queues, ignores routing key	Broadcast, e.g., notifications, live updates
Topic ->	Routes message based on pattern matching routing key, e.g., *.error	Flexible routing, e.g., logging system: app1.error, app2.info
Headers ->	Routes based on message headers instead of routing key	Advanced filtering scenarios
*/


// 🔹 3️⃣ Example in Node.js (TypeScript)
import amqplib from "amqplib";

const exchange = "logs";
const exchangeType = "fanout";

async function publishLog(msg: string) {
  const conn = await amqplib.connect("amqp://admin:admin@localhost:5672");
  const channel = await conn.createChannel();

  await channel.assertExchange(exchange, exchangeType, { durable: false });

  channel.publish(exchange, "", Buffer.from(msg)); // "" routing key ignored for fanout
  console.log(`[x] Sent: ${msg}`);

  await channel.close();
  await conn.close();
}

publishLog("System started ✅");


// 🔹 4️⃣ Consumer with Fanout
import amqplib from "amqplib";

const exchange = "logs";
const exchangeType = "fanout";

async function consumeLogs() {
  const conn = await amqplib.connect("amqp://admin:admin@localhost:5672");
  const channel = await conn.createChannel();

  await channel.assertExchange(exchange, exchangeType, { durable: false });

  // Create a temporary queue
  const q = await channel.assertQueue("", { exclusive: true });
  await channel.bindQueue(q.queue, exchange, "");

  console.log(`[x] Waiting for logs...`);

  channel.consume(q.queue, (msg) => {
    if (msg) console.log(`[✔] Received: ${msg.content.toString()}`);
  }, { noAck: true });
}

consumeLogs();


// Every consumer with a temporary queue bound to the fanout exchange will receive the same message → broadcast







// ----
// 🔹 5️⃣ Direct Exchange Example
const exchange = "orders";
const exchangeType = "direct";

// Publisher
channel.assertExchange(exchange, exchangeType, { durable: true });
channel.publish(exchange, "new_order", Buffer.from("Order #123"));

// Consumer
channel.assertQueue("order_service");
channel.bindQueue("order_service", exchange, "new_order");



// ---
// 🔹 6️⃣ Topic Exchange Example

/*
Publisher sends message with routing key: "app1.error"

Consumer binds queue with pattern: "*.error" → matches all error messages

Flexible for logging, notifications, multi-tenant systems
*/


/*
🔹 7️⃣ Why Exchanges are Powerful

Multiple consumers → same message to many services

Selective routing → targeted delivery

Scalable microservices → services don’t need to know about queues

Integration with DLQ & retries → exchanges + queues + dead-letter = enterprise-grade workflow
*/
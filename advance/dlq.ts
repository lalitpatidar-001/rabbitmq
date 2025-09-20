/*
1. Why DLQ & Retries?

Imagine a payment processing queue:

Consumer crashes while processing a message → message lost? ❌

Consumer fails due to temporary issue → retry needed

Some messages fail permanently → separate queue for inspection

✅ DLQ handles this: failed messages go to a Dead Letter Queue, so you can retry or analyze later.
*/


// 🔹 2. Setup in RabbitMQ (No Node yet)
// Main Queue: tasks
// DLQ: tasks.dead
// Bind DLQ to main queue using x-dead-letter-exchange

/*
# Example in RabbitMQ CLI / Management UI
# Create main queue
rabbitmqctl add_queue tasks \
  --arguments '{"x-dead-letter-exchange":"", "x-dead-letter-routing-key":"tasks.dead"}'

# Create dead letter queue
rabbitmqctl add_queue tasks.dead
*/

// -------------------
// via Node.js, more commonly using queue options:

await channel.assertQueue("tasks.dead", { durable: true });
await channel.assertQueue("tasks", {
  durable: true,
  arguments: {
    "x-dead-letter-exchange": "",
    "x-dead-letter-routing-key": "tasks.dead",
  },
});



// 🔹 3. Implement Retry Logic
// Consumer can retry N times before sending to DLQ:
channel.consume("tasks", (msg) => {
  if (!msg) return;

  const retries = msg.properties.headers["x-retries"] || 0;

  try {
    console.log("Processing:", msg.content.toString());

    // Simulate random failure
    if (Math.random() < 0.5) throw new Error("Random failure");

    channel.ack(msg);
  } catch (err) {
    if (retries < 3) {
      console.log(`Retrying message, attempt ${retries + 1}`);
      channel.sendToQueue("tasks", msg.content, {
        headers: { "x-retries": retries + 1 },
        persistent: true,
      });
      channel.ack(msg);
    } else {
      console.log("Sending message to DLQ");
      channel.sendToQueue("tasks.dead", msg.content, { persistent: true });
      channel.ack(msg);
    }
  }
});


// ✅ Features:
// Retry up to 3 times
// Then send failed messages to DLQ
// DLQ can be monitored or replayed later

/*
🔹 4. Real-World Pattern

Amazon / e-commerce: Payment failures → retry → if still failing → DLQ for manual inspection

WhatsApp / Messaging apps: Failed message delivery → retry → if still failing → DLQ for logs

IoT pipelines: Device data → retry → DLQ if invalid sensor data

🔹 5. Optional Enhancements

Exponential backoff on retries

Wait 1s, then 2s, then 4s before retrying

Avoids hammering the system

Dead Letter Processor

Separate service/process that periodically reads DLQ and takes action

Monitoring

Track DLQ size → alert if too many failed messages
*/
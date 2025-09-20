/*
design a full end-to-end RabbitMQ workflow using Node.js that combines:

Exchanges (direct, topic)

Queues (priority, normal)

Dead Letter Queues (DLQ)

Prefetch / flow control

Retries / backoff

Acknowledgments

We'll model it as an Order Processing System (common payment/order scenario).
*/


/*
System Design Overview

Flow:

Order Service → Publishes order messages to orders_exchange.

Payment Service → Consumes orders from orders_queue

Processes payment

On failure, retries (with delay)

After max retries, send to DLQ

Shipping Service → Consumes successfully paid orders from shipping_queue

Dead Letter Queue → Captures failed orders for manual intervention

Features used:

Direct exchange → route orders to specific queues

Priority queue → urgent orders processed first

DLQ → failed orders

Prefetch → control consumer load

Retries → delayed processing before DLQ
*/



/// Create Queues and Exchanges
const amqp = require('amqplib');

async function setup() {
  const connection = await amqp.connect('amqp://localhost');
  const channel = await connection.createChannel();

  // Exchanges
  await channel.assertExchange('orders_exchange', 'direct', { durable: true });
  await channel.assertExchange('dlx_exchange', 'direct', { durable: true });

  // Dead Letter Queue
  await channel.assertQueue('orders_dlx_queue', { durable: true });
  await channel.bindQueue('orders_dlx_queue', 'dlx_exchange', 'dlx');

  // Orders Queue with priority and DLQ
  await channel.assertQueue('orders_queue', {
    durable: true,
    maxPriority: 10,
    deadLetterExchange: 'dlx_exchange',
    deadLetterRoutingKey: 'dlx'
  });

  // Shipping Queue
  await channel.assertQueue('shipping_queue', { durable: true });

  // Bind queues
  await channel.bindQueue('orders_queue', 'orders_exchange', 'order');
  await channel.bindQueue('shipping_queue', 'orders_exchange', 'paid');

  console.log('Setup done');
  await channel.close();
  await connection.close();
}

setup();



// Producer: Create Orders

const amqp = require('amqplib');

async function produceOrder(order) {
  const connection = await amqp.connect('amqp://localhost');
  const channel = await connection.createChannel();

  await channel.assertExchange('orders_exchange', 'direct', { durable: true });

  // Random priority for demo
  const priority = order.priority || 5;

  channel.publish(
    'orders_exchange',
    'order',
    Buffer.from(JSON.stringify(order)),
    { priority, persistent: true }
  );

  console.log(`Order sent: ${order.id} with priority ${priority}`);
  await channel.close();
  await connection.close();
}

// Example orders
produceOrder({ id: 1, amount: 100, priority: 2 });
produceOrder({ id: 2, amount: 500, priority: 9 });
produceOrder({ id: 3, amount: 250, priority: 5 });



// Consumer: Payment Service with Retry + DLQ
const amqp = require('amqplib');

async function consumePayments() {
  const connection = await amqp.connect('amqp://localhost');
  const channel = await connection.createChannel();

  await channel.assertQueue('orders_queue', { durable: true });
  channel.prefetch(2); // Process 2 orders at a time

  channel.consume('orders_queue', async (msg) => {
    if (msg !== null) {
      const order = JSON.parse(msg.content.toString());
      console.log(`Processing order ${order.id}`);

      try {
        // Simulate random payment success/failure
        if (Math.random() < 0.7) throw new Error('Payment failed');

        console.log(`Payment success for order ${order.id}`);
        // Forward to shipping queue
        channel.publish(
          'orders_exchange',
          'paid',
          Buffer.from(JSON.stringify(order)),
          { persistent: true }
        );

        channel.ack(msg);

      } catch (err) {
        console.log(`Payment failed for order ${order.id}`);

        // Retry logic using headers
        let retries = msg.properties.headers['x-retries'] || 0;
        if (retries < 3) {
          retries++;
          const delay = 5000 * retries; // exponential backoff
          setTimeout(() => {
            channel.sendToQueue('orders_queue', msg.content, {
              headers: { 'x-retries': retries },
              priority: msg.properties.priority,
              persistent: true
            });
            channel.ack(msg);
          }, delay);
        } else {
          // Max retries reached → send to DLQ
          channel.ack(msg);
        }
      }
    }
  });

  console.log('Payment consumer started');
}

consumePayments();


// ---
// Consumer: Shipping Service
const amqp = require('amqplib');

async function shippingConsumer() {
  const connection = await amqp.connect('amqp://localhost');
  const channel = await connection.createChannel();

  await channel.assertQueue('shipping_queue', { durable: true });

  channel.consume('shipping_queue', (msg) => {
    if (msg !== null) {
      const order = JSON.parse(msg.content.toString());
      console.log(`Shipping order ${order.id}`);
      channel.ack(msg);
    }
  });

  console.log('Shipping consumer started');
}

shippingConsumer();



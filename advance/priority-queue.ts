/*
1️⃣ What is a Priority Queue in RabbitMQ?

A priority queue allows messages to have a priority, and RabbitMQ will deliver higher priority messages first.

Messages with higher priority (larger number) get delivered before lower priority messages.

You define max priority when creating the queue.
*/

// Producer with Priority

const amqp = require('amqplib');

async function produce() {
  const connection = await amqp.connect('amqp://localhost');
  const channel = await connection.createChannel();

  const queue = 'priority_queue';

  await channel.assertQueue(queue, {
    durable: true,
    maxPriority: 10, // Set max priority
  });

  const messages = [
    { msg: 'Low priority message', priority: 1 },
    { msg: 'Medium priority message', priority: 5 },
    { msg: 'High priority message', priority: 9 },
  ];

  messages.forEach(({ msg, priority }) => {
    channel.sendToQueue(queue, Buffer.from(msg), { priority });
    console.log(`Sent: ${msg} with priority ${priority}`);
  });

  setTimeout(() => {
    channel.close();
    connection.close();
  }, 500);
}

produce();


/*
✅ Key points:

maxPriority: 10 → highest allowed priority is 10.

priority in sendToQueue → message priority.
*/



/// Consumer
const amqp = require('amqplib');

async function consume() {
  const connection = await amqp.connect('amqp://localhost');
  const channel = await connection.createChannel();

  const queue = 'priority_queue';

  await channel.assertQueue(queue, { durable: true });

  channel.consume(queue, (msg) => {
    if (msg !== null) {
      console.log(`Received: ${msg.content.toString()}`);
      channel.ack(msg);
    }
  });

  console.log('Waiting for messages...');
}

consume();
//✅ The consumer doesn’t care about priority; RabbitMQ already sorted messages based on priority.

/*
Tips & Considerations

Priority queues may impact performance, especially with large queues. Use only if needed.

Priority is optional; messages without priority are treated as priority 0.

Can combine with ack, durable, and persistent messages for reliability.
*/
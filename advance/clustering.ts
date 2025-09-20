// What is RabbitMQ Clustering?
/*
A RabbitMQ cluster = multiple RabbitMQ nodes sharing state (queues, exchanges, bindings, users, policies).

Helps with:

High Availability (HA) → if one node goes down, others continue.

Scalability → distribute load across nodes.

Important: Only metadata is replicated across nodes by default (not queue contents). For queue mirroring (HA), you need quorum queues or classic mirrored queues.
*/

// 2️⃣ Setup RabbitMQ Cluster (Docker Example)
version: '3'
services:
  rabbit1:
    image: rabbitmq:3.12-management
    hostname: rabbit1
    container_name: rabbit1
    ports:
      - "5672:5672"
      - "15672:15672"
    environment:
      - RABBITMQ_ERLANG_COOKIE=MY_SECRET_COOKIE
    networks:
      - rabbitmq_net

  rabbit2:
    image: rabbitmq:3.12-management
    hostname: rabbit2
    container_name: rabbit2
    ports:
      - "5673:5672"
      - "15673:15672"
    environment:
      - RABBITMQ_ERLANG_COOKIE=MY_SECRET_COOKIE
    depends_on:
      - rabbit1
    networks:
      - rabbitmq_net

  rabbit3:
    image: rabbitmq:3.12-management
    hostname: rabbit3
    container_name: rabbit3
    ports:
      - "5674:5672"
      - "15674:15672"
    environment:
      - RABBITMQ_ERLANG_COOKIE=MY_SECRET_COOKIE
    depends_on:
      - rabbit1
    networks:
      - rabbitmq_net

networks:
  rabbitmq_net:
    driver: bridge

Join Cluster

// Enter rabbit2 and rabbit3 containers and run:
docker exec -it rabbit2 bash
rabbitmqctl stop_app
rabbitmqctl join_cluster rabbit@rabbit1
rabbitmqctl start_app
exit

// Check cluster status:
docker exec -it rabbit1 rabbitmqctl cluster_status



//3️⃣ Node.js App Connecting to Cluster
// We use amqplib and specify multiple hosts for failover.

// connection.js
const amqp = require('amqplib');

const RABBITMQ_URLS = [
  'amqp://guest:guest@localhost:5672',
  'amqp://guest:guest@localhost:5673',
  'amqp://guest:guest@localhost:5674'
];

async function connectRabbit() {
  for (let url of RABBITMQ_URLS) {
    try {
      console.log(`Trying to connect: ${url}`);
      const connection = await amqp.connect(url);
      console.log(`✅ Connected to RabbitMQ at ${url}`);
      return connection;
    } catch (err) {
      console.error(`❌ Failed to connect ${url}`, err.message);
    }
  }
  throw new Error('All RabbitMQ nodes are unavailable');
}

module.exports = connectRabbit;


// producer.js
const connectRabbit = require('./connection');

async function produce() {
  const connection = await connectRabbit();
  const channel = await connection.createChannel();

  await channel.assertQueue('orders', { durable: true });

  setInterval(() => {
    const order = { id: Date.now(), item: 'Laptop' };
    channel.sendToQueue('orders', Buffer.from(JSON.stringify(order)), {
      persistent: true
    });
    console.log(`Sent order: ${order.id}`);
  }, 3000);
}

produce();


// consumer.js
const connectRabbit = require('./connection');

async function consume() {
  const connection = await connectRabbit();
  const channel = await connection.createChannel();

  await channel.assertQueue('orders', { durable: true });
  channel.prefetch(1);

  channel.consume('orders', (msg) => {
    if (msg) {
      const order = JSON.parse(msg.content.toString());
      console.log(`Processing order: ${order.id}`);
      setTimeout(() => {
        channel.ack(msg);
        console.log(`✅ Order processed: ${order.id}`);
      }, 2000);
    }
  });

  console.log('Consumer ready...');
}

consume();

// 4️⃣ High Availability & Failover

// If rabbit1 goes down, clients will auto-connect to rabbit2 or rabbit3.

// For true HA queues, use quorum queues:



/*
5️⃣ Best Practices for Node.js + RabbitMQ Cluster

✅ Use connection pools (don’t create a new connection for each publish).
✅ Use quorum queues for durability.
✅ Always enable heartbeat (default in amqplib).
✅ Place a load balancer (HAProxy/NGINX) in front of cluster nodes instead of listing them manually.
✅ Use retry + DLQ for resilience (like we did earlier).
*/
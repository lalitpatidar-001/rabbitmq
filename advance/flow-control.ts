// 🔹 1️⃣ Flow Control (Prefetch / Backpressure)
/*
Problem:

Consumer is slow, publisher keeps sending messages → queue grows indefinitely → memory issues

Solution: Prefetch + Backpressure

*/

// Prefetch

// Limits number of unacknowledged messages a consumer can receive at a time
// Ensures consumer only gets what it can process
const prefetchCount = 5;
channel.prefetch(prefetchCount);

// If prefetch = 5, consumer won’t receive more messages until it acks some
// Prevents memory overload and balances work between multiple consumers

// --
// Backpressure
/*
RabbitMQ automatically applies flow control if queues grow too fast
Publisher can get TCP-level throttling or basic.return for unroutable messages
Avoids overwhelming the broker or consumers
✅ Together, prefetch + backpressure = stable, scalable processing under load
*/




/*
🔹 2️⃣ Mature Ecosystem Features
Management UI

Web interface at http://localhost:15672

Monitor: queues, exchanges, consumers, message rates, DLQ size

Clustering

Run multiple RabbitMQ nodes → high availability

Nodes share metadata → messages can survive node failures

Can also combine with mirrored queues for redundancy

Plugins

Shovel: move messages between brokers

Federation: replicate messages across data centers

Priority queues: handle high-priority messages first

Prometheus / Metrics: monitor broker health
*/


/*
🔹 3️⃣ Real-World Example

Scenario: Order Processing System

Multiple consumers process orders → prefetch = 10

If a consumer crashes → unacked messages go back to queue → retried

DLQ captures permanent failures

Management UI → monitor queue lengths, processing speed

Cluster → failover if a node goes down
*/


"use strict";
const amqplib = require("amqplib");
const RMQ_URL = 'amqp://admin:admin@localhost:5672';
async function publishMessage(msg, queueName) {
    let channel = null;
    let connection = null;
    try {
        connection = await amqplib.connect(RMQ_URL);
        channel = await connection.createChannel();
    }
    catch (error) {
        console.log("Failed connect to RMQ", error);
    }
    try {
        await channel.assertQueue(queueName, { durable: true });
        channel.sendToQueue(queueName, Buffer.from(msg), { persistent: true });
        console.log(`[x] Sent: ${msg}`);
    }
    catch (error) {
        console.log("Error while sending message", error);
    }
    await channel.close();
    await connection.close();
}
publishMessage("queue1", "new message");

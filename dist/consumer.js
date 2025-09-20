"use strict";
const amqplibConns = require('amqplib');
async function consumeMessages(queueName) {
    const RMQ_URL = 'amqp://admin:admin@localhost:5672';
    let connection;
    let channel;
    try {
        connection = await amqplibConns.connect(RMQ_URL);
        channel = await connection.createChannel();
        console.log("Connected with RMQ");
    }
    catch (error) {
        console.log('Rabbig mq connection failed', error);
    }
    try {
        await channel.assertQueue(queueName, { durable: true });
        channel.consume(queueName, (msg) => {
            console.log("Received message: ", msg.content.toString());
            channel.ack(msg);
        });
    }
    catch (error) {
        console.log("Error while consuming message", error);
    }
}
consumeMessages("new message");

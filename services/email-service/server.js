import { Kafka } from 'kafkajs';

const kafka = new Kafka({
  clientId: 'email-service',
  brokers: ['localhost:9094', 'localhost:9095', 'localhost:9096'],
});

const producer = kafka.producer();
const consumer = kafka.consumer({ groupId: 'order-service' });

const run = async () => {
  try {
    await producer.connect();
    await consumer.connect();
    await consumer.subscribe({
      topic: 'order-successful',
      fromBeginning: true, // means if the connection is lost, get back to online again, it still gonna fetch fech all messages from the beginning
    });

    await consumer.run({
      eachMessage: async ({ topic, partition, message }) => {
        const value = message.value.toString();
        const { userId, orderId } = JSON.parse(value);

        // todo: create order on database
        const dummyEmailId = 'dummy@mail.com';

        console.log(`Email consumer: Email sent to user id ${userId}`);

        await producer.send({
          topic: 'email-successful',
          messages: [
            { value: JSON.stringify({ userId, emailId: dummyEmailId }) },
          ],
        });
      },
    });
  } catch (err) {
    console.log(`Error connecting to kafka ${err?.message}`);
  }
};

run();

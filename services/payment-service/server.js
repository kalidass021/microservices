import express from 'express';
import cors from 'cors';
import { Kafka } from 'kafkajs';

const app = express();

app.use(cors());
app.use(express.json());

const kafka = new Kafka({
  clientId: 'payment-service',
  brokers: ['localhost:9094', 'localhost:9095', 'localhost:9096'],
});

const produer = kafka.producer();

const connectToKafka = async () => {
  try {
    await produer.connect();
    console.log('Producer connected');
  } catch (err) {
    console.error(`Error connecting to kafka: ${err?.message}`);
  }
};

app.post('/payment', async (req, res) => {
  const { cart } = req.body;
  // assume that we get the cookie and decrypt the user id
  const userId = '123';

  // todo: payment integration

  // kafka
  await produer.send({
    topic: 'payment-successful',
    messages: [{ value: JSON.stringify({ userId, cart }) }],
  });
  console.log('/payment end point hit');

  return res.status(200).json({ message: 'payment successful' });
});

// error handler
app.use((err, req, res, next) => {
  res.status(err.status || 500).json(err.message);
});

app.listen(8000, () => {
  connectToKafka();
  console.log('Server is up and listening on port 8000');
});

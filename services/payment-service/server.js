import express from 'express';
import cors from 'cors';

const app = express();

app.use(cors());
app.use(express.json());

app.post('/payment', async (req, res) => {
//   const { cart } = req.body;
  // assume that we get the cookie and decrypt the user id
  const userId = '123';

  // todo: payment integration

  // kafka

  console.log('/payment end point hit');

  return res.status(200).json('Payment successful');
});

// error handler
app.use((err, req, res, next) => {
  res.status(err.status || 500).json(err.message);
});

app.listen(8000, () => {
  console.log('Server is up and listening on port 8000');
});

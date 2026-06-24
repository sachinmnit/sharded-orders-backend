import express from 'express';
import dotenv from 'dotenv';
import routes from './routes.js';
import { closeAllPools } from './db.js';

dotenv.config();

const app = express();
const PORT = Number(process.env.PORT ?? 3000);

// json body parser only — upload route uses busboy on the raw stream
app.use(express.json());

app.get('/health', (_req, res) => {
  res.json({ status: 'ok', timestamp: new Date().toISOString() });
});

app.use('/', routes);

// global error handler
app.use((err, _req, res, _next) => {
  console.error('[error]', err);
  const status = err.status ?? 500;
  res.status(status).json({
    error: err.message ?? 'Internal server error',
  });
});

const server = app.listen(PORT, () => {
  console.log(`Orders API listening on http://localhost:${PORT}`);
  console.log('Endpoints:');
  console.log('  POST /upload-orders   (multipart form field: file)');
  console.log('  GET  /orders/:orderId');
  console.log('  GET  /orders?customerId=<id>');
});

async function shutdown(signal) {
  console.log(`\n${signal} received — shutting down gracefully…`);
  server.close(async () => {
    try {
      await closeAllPools();
      console.log('Database pools closed.');
      process.exit(0);
    } catch (err) {
      console.error('Error during shutdown:', err);
      process.exit(1);
    }
  });
}

process.on('SIGINT', () => shutdown('SIGINT'));
process.on('SIGTERM', () => shutdown('SIGTERM'));

export default app;

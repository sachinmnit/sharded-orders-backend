// generate test csv: node scripts/generate-orders-csv.mjs [rowCount] [outputPath]
import { writeFileSync } from 'fs';
import { randomUUID } from 'crypto';
import path from 'path';
import { fileURLToPath } from 'url';

const rowCount = Number(process.argv[2] ?? 10_000);
const outPath =
  process.argv[3] ??
  path.join(path.dirname(fileURLToPath(import.meta.url)), '..', 'sample-data', 'orders-10k.csv');

const statuses = ['completed', 'pending', 'shipped', 'cancelled'];
const lines = ['order_id,customer_id,order_date,order_amount,status'];

for (let i = 0; i < rowCount; i++) {
  const orderId = randomUUID();
  const customerId = `cust-${String(i % 2000).padStart(4, '0')}`;
  const day = String((i % 28) + 1).padStart(2, '0');
  const hour = String(i % 24).padStart(2, '0');
  const orderDate = `2024-06-${day}T${hour}:30:00Z`;
  const amount = (Math.random() * 500 + 10).toFixed(2);
  const status = statuses[i % statuses.length];
  lines.push(`${orderId},${customerId},${orderDate},${amount},${status}`);
}

writeFileSync(outPath, lines.join('\n'), 'utf8');
console.log(`Generated ${rowCount} rows -> ${outPath}`);

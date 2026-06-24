// load test: npm start first, then node scripts/load-test.mjs [rowCount] [csvPath]
import { readFileSync, existsSync } from 'fs';
import path from 'path';
import { fileURLToPath } from 'url';
import { execSync } from 'child_process';

const rowCount = Number(process.argv[2] ?? 10_000);
const root = path.join(path.dirname(fileURLToPath(import.meta.url)), '..');
const csvPath =
  process.argv[3] ?? path.join(root, 'sample-data', `orders-${rowCount}.csv`);

if (!existsSync(csvPath)) {
  execSync(`node scripts/generate-orders-csv.mjs ${rowCount} "${csvPath}"`, {
    cwd: root,
    stdio: 'inherit',
  });
}

const csvBuffer = readFileSync(csvPath);
const boundary = `----LoadTest${Date.now()}`;
const body = Buffer.concat([
  Buffer.from(
    `--${boundary}\r\n` +
      'Content-Disposition: form-data; name="file"; filename="orders.csv"\r\n' +
      'Content-Type: text/csv\r\n\r\n',
  ),
  csvBuffer,
  Buffer.from(`\r\n--${boundary}--\r\n`),
]);

const memBefore = process.memoryUsage().heapUsed;
const start = performance.now();

const res = await fetch('http://localhost:3000/upload-orders', {
  method: 'POST',
  headers: { 'Content-Type': `multipart/form-data; boundary=${boundary}` },
  body,
});

const durationMs = Math.round(performance.now() - start);
const memAfter = process.memoryUsage().heapUsed;
const json = await res.json();

console.log('\n--- Load Test Results ---');
console.log('HTTP status:', res.status);
console.log('Duration (ms):', durationMs);
console.log('CSV rows:', rowCount);
console.log('Heap delta (MB):', ((memAfter - memBefore) / 1024 / 1024).toFixed(2));
console.log('Response stats:', JSON.stringify(json.stats, null, 2));

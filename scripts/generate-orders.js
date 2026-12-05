/**
 * Writes a sample orders CSV to stdout (streamed, so it works for any size).
 *
 *   node scripts/generate-orders.js [rows=10000] [invalidPercent=1] > orders.csv
 */
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';

const rows = Number(process.argv[2] ?? 10_000);
const invalidPercent = Number(process.argv[3] ?? 1);
const statuses = ['pending', 'processing', 'shipped', 'delivered', 'cancelled', 'refunded'];
const customers = Array.from({ length: 1500 }, (_, i) => `CUST-${String(i + 1).padStart(5, '0')}`);
const pick = (arr) => arr[Math.floor(Math.random() * arr.length)];

const corruptions = [
  (r) => ({ ...r, order_id: 'not-a-uuid' }),
  (r) => ({ ...r, customer_id: '' }),
  (r) => ({ ...r, order_date: '31/12/2024' }),
  (r) => ({ ...r, order_amount: '-15.00' }),
  (r) => ({ ...r, order_amount: '12.345' }),
  (r) => ({ ...r, status: 'lost_in_space' }),
];

const out = process.stdout;
const write = async (line) => {
  if (!out.write(`${line}\n`)) await once(out, 'drain');
};

await write('order_id,customer_id,order_date,order_amount,status');
const start = Date.UTC(2024, 0, 1);
const span = Date.UTC(2025, 11, 31) - start;

for (let i = 0; i < rows; i += 1) {
  let row = {
    order_id: randomUUID(),
    customer_id: pick(customers),
    order_date: new Date(start + Math.floor(Math.random() * span)).toISOString(),
    order_amount: (Math.random() * 2000 + 1).toFixed(2),
    status: pick(statuses),
  };
  if (Math.random() * 100 < invalidPercent) row = pick(corruptions)(row);
  await write([row.order_id, row.customer_id, row.order_date, row.order_amount, row.status].join(','));
}

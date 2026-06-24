import pg from 'pg';
import dotenv from 'dotenv';

dotenv.config();

const { Pool } = pg;

// reads SHARD_0_HOST, SHARD_1_HOST, etc. from .env
function createShardPool(shardIndex) {
  return new Pool({
    host: process.env[`SHARD_${shardIndex}_HOST`],
    port: Number(process.env[`SHARD_${shardIndex}_PORT`] ?? 5432),
    user: process.env[`SHARD_${shardIndex}_USER`],
    password: process.env[`SHARD_${shardIndex}_PASSWORD`],
    database: process.env[`SHARD_${shardIndex}_DATABASE`],
    max: 10,
    idleTimeoutMillis: 30_000,
    connectionTimeoutMillis: 5_000,
  });
}

export const shardPools = [createShardPool(0), createShardPool(1)];

// djb2 hash — same customer_id always maps to the same shard
export function getShardIndex(customerId) {
  const key = String(customerId);
  let hash = 5381;
  for (let i = 0; i < key.length; i++) {
    hash = (hash * 33) ^ key.charCodeAt(i);
  }
  return Math.abs(hash) % shardPools.length;
}

export function getShardPool(customerId) {
  return shardPools[getShardIndex(customerId)];
}

export async function closeAllPools() {
  await Promise.all(shardPools.map((pool) => pool.end()));
}

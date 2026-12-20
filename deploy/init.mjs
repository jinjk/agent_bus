import fs from 'node:fs';
import crypto from 'node:crypto';

const testing = process.argv[2] === '--test';
const dest = new URL(testing ? '../build/test-stack/.env' : './.env', import.meta.url);
if (fs.existsSync(dest)) {
  console.log('Local configuration already exists.');
  process.exit(0);
}

const keys = [
  'POSTGRES_PASSWORD', 'NATS_PASSWORD', 'MANAGER_NATS_PASSWORD', 'PLANNER_NATS_PASSWORD',
  'PLANNER2_NATS_PASSWORD', 'REVIEWER_NATS_PASSWORD', 'S3_SECRET_KEY', 'ADMIN_TOKEN',
];
const values = keys.map(key => `${key}=${crypto.randomBytes(32).toString('hex')}`);
values.push('S3_ACCESS_KEY=agentbus-dev', `LEASE_SECONDS=${testing ? 12 : 30}`);
fs.writeFileSync(dest, values.join('\n') + '\n', { mode: 0o600, flag: 'wx' });
console.log(testing ? 'Generated isolated test credentials.' : 'Generated deploy/.env with random development credentials.');

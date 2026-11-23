import fs from 'node:fs';
import crypto from 'node:crypto';
const dest=new URL('./.env',import.meta.url);
if(fs.existsSync(dest)){console.log('Local configuration already exists.');process.exit(0);}
const keys=['POSTGRES_PASSWORD','NATS_PASSWORD','MANAGER_NATS_PASSWORD','PLANNER_NATS_PASSWORD','PLANNER2_NATS_PASSWORD','REVIEWER_NATS_PASSWORD','S3_SECRET_KEY','ADMIN_TOKEN'];
fs.writeFileSync(dest,keys.map(k=>`${k}=${crypto.randomBytes(32).toString('hex')}`).join('\n')+'\nS3_ACCESS_KEY=agentbus-dev\nLEASE_SECONDS=30\n',{mode:0o600});
console.log('Generated deploy/.env with random development credentials.');

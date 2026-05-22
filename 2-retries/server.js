const express = require('express');
const { Queue, Worker } = require('bullmq');
const cors = require('cors');

const app = express();
app.use(cors());
app.use(express.json());

const REDIS_CONNECTION = { host: '127.0.0.1', port: 6380 };
const QUEUE_NAME = 'RetriesQueue';

const retriesQueue = new Queue(QUEUE_NAME, { connection: REDIS_CONNECTION });

// Worker that occasionally fails to trigger retries
const worker = new Worker(QUEUE_NAME, async (job) => {
    console.log(`[Retries] Processing job ${job.id} (Attempt: ${job.attemptsMade + 1}) with data:`, job.data);
    
    // Simulate an error 70% of the time to demonstrate retries
    if (Math.random() < 0.7) {
        throw new Error('Simulated random failure to trigger retry');
    }
    
    return { success: true, processedAt: new Date().toISOString() };
}, { connection: REDIS_CONNECTION });

worker.on('completed', (job) => {
    console.log(`[Retries] Job ${job.id} completed successfully after ${job.attemptsMade} retries!`);
});

worker.on('failed', (job, err) => {
    console.error(`[Retries] Job ${job.id} failed: ${err.message}`);
});

// API endpoint to add a job that might fail and retry
app.post('/api/retry-job', async (req, res) => {
    const { taskName, attempts } = req.body;
    const maxAttempts = parseInt(attempts, 10) || 5;
    
    const job = await retriesQueue.add('flaky-task', { taskName }, { 
        attempts: maxAttempts,
        backoff: {
            type: 'exponential',
            delay: 1000 // 1s, 2s, 4s, 8s...
        }
    });
    
    res.json({ message: 'Job added with retry settings', jobId: job.id, maxAttempts });
});

// API endpoint to check queue status
app.get('/api/status', async (req, res) => {
    const waiting = await retriesQueue.getWaitingCount();
    const active = await retriesQueue.getActiveCount();
    const completed = await retriesQueue.getCompletedCount();
    const failed = await retriesQueue.getFailedCount();
    const delayed = await retriesQueue.getDelayedCount(); // Retrying jobs are placed in delayed
    
    res.json({ waiting, active, completed, failed, delayed });
});

const PORT = 3002;
app.listen(PORT, () => {
    console.log(`[Retries Service] Server is running on http://localhost:${PORT}`);
});

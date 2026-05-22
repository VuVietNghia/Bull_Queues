const express = require('express');
const { Queue, Worker } = require('bullmq');
const cors = require('cors');

const app = express();
app.use(cors());
app.use(express.json());

const REDIS_CONNECTION = { host: '127.0.0.1', port: 6380 };
const QUEUE_NAME = 'JobSchedulingQueue';

const schedulingQueue = new Queue(QUEUE_NAME, { connection: REDIS_CONNECTION });

// Worker that processes jobs
const worker = new Worker(QUEUE_NAME, async (job) => {
    console.log(`[Job Scheduling] Processing delayed job ${job.id} with data:`, job.data);
    return { success: true, processedAt: new Date().toISOString() };
}, { connection: REDIS_CONNECTION });

worker.on('completed', (job) => {
    console.log(`[Job Scheduling] Job ${job.id} completed!`);
});

worker.on('failed', (job, err) => {
    console.error(`[Job Scheduling] Job ${job.id} failed with error ${err.message}`);
});

// API endpoint to schedule a job
app.post('/api/schedule', async (req, res) => {
    const { taskName, delayMs } = req.body;
    const delay = parseInt(delayMs, 10) || 5000; // Default 5 seconds delay
    
    const job = await schedulingQueue.add('delayed-task', { taskName }, { delay });
    
    res.json({ message: 'Job scheduled successfully', jobId: job.id, delay });
});

// API endpoint to check queue status
app.get('/api/status', async (req, res) => {
    const waiting = await schedulingQueue.getWaitingCount();
    const active = await schedulingQueue.getActiveCount();
    const completed = await schedulingQueue.getCompletedCount();
    const delayed = await schedulingQueue.getDelayedCount();
    const failed = await schedulingQueue.getFailedCount();
    
    res.json({ waiting, active, completed, delayed, failed });
});

const PORT = 3001;
app.listen(PORT, () => {
    console.log(`[Job Scheduling Service] Server is running on http://localhost:${PORT}`);
});

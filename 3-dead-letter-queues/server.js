const express = require('express');
const { Queue, Worker, QueueEvents } = require('bullmq');
const cors = require('cors');

const app = express();
app.use(cors());
app.use(express.json());

const REDIS_CONNECTION = { host: '127.0.0.1', port: 6380 };
const MAIN_QUEUE_NAME = 'MainDLQQueue';
const DLQ_NAME = 'DeadLetterQueue';

const mainQueue = new Queue(MAIN_QUEUE_NAME, { connection: REDIS_CONNECTION });
const dlqQueue = new Queue(DLQ_NAME, { connection: REDIS_CONNECTION });

// Worker that always fails to demonstrate DLQ routing
const worker = new Worker(MAIN_QUEUE_NAME, async (job) => {
    console.log(`[DLQ System] Processing job ${job.id} on Main Queue`);
    throw new Error('Fatal error, cannot process job');
}, { connection: REDIS_CONNECTION });

// QueueEvents to listen to the exact failure event across all workers
const queueEvents = new QueueEvents(MAIN_QUEUE_NAME, { connection: REDIS_CONNECTION });

queueEvents.on('failed', async ({ jobId, failedReason }) => {
    console.log(`[DLQ System] Job ${jobId} completely failed: ${failedReason}`);
    
    // In BullMQ, to implement a DLQ, we move the failed job data to a DLQ queue
    try {
        const job = await mainQueue.getJob(jobId);
        if (job) {
            console.log(`[DLQ System] Moving job ${jobId} to Dead Letter Queue...`);
            await dlqQueue.add('dlq-job', {
                originalJobId: jobId,
                originalName: job.name,
                originalData: job.data,
                error: failedReason,
                failedAt: new Date().toISOString()
            });
            
            // Optionally remove from main queue to keep the failed set clean
            await job.remove(); 
            console.log(`[DLQ System] Job ${jobId} removed from main queue`);
        }
    } catch (err) {
        console.error(`[DLQ System] Error moving job to DLQ:`, err);
    }
});

// A worker for the DLQ to process or log dead letters
const dlqWorker = new Worker(DLQ_NAME, async (job) => {
    console.warn(`[DLQ Worker] Analyzing dead letter job ${job.id}:`, job.data);
    // In reality, this might alert a monitoring system or notify developers
    return { status: 'investigated_by_dlq' };
}, { connection: REDIS_CONNECTION });

// API endpoint to add a job that will fail
app.post('/api/failing-job', async (req, res) => {
    const { taskName } = req.body;
    
    // Add job with 1 attempt (or a few retries), it will eventually fail and go to DLQ
    const job = await mainQueue.add('doomed-task', { taskName }, { attempts: 2 });
    
    res.json({ message: 'Doomed job added to main queue', jobId: job.id });
});

// API endpoint to check both queues status
app.get('/api/status', async (req, res) => {
    const mainWaiting = await mainQueue.getWaitingCount();
    const mainActive = await mainQueue.getActiveCount();
    const mainFailed = await mainQueue.getFailedCount();
    
    const dlqWaiting = await dlqQueue.getWaitingCount();
    const dlqCompleted = await dlqQueue.getCompletedCount();
    
    res.json({ 
        mainQueue: { waiting: mainWaiting, active: mainActive, failed: mainFailed },
        dlqQueue: { waiting: dlqWaiting, completed: dlqCompleted }
    });
});

const PORT = 3003;
app.listen(PORT, () => {
    console.log(`[DLQ Service] Server is running on http://localhost:${PORT}`);
});

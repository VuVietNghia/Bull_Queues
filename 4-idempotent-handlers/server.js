const express = require('express');
const { Queue, Worker } = require('bullmq');
const cors = require('cors');

const app = express();
app.use(cors());
app.use(express.json());

const REDIS_CONNECTION = { host: '127.0.0.1', port: 6380 };
const QUEUE_NAME = 'IdempotentQueue';

const idempotentQueue = new Queue(QUEUE_NAME, { connection: REDIS_CONNECTION });

// Simulated database to store processed transaction IDs
// In a real application, this would be a real database or Redis set
const processedTransactions = new Set();

const worker = new Worker(QUEUE_NAME, async (job) => {
    const { transactionId, amount } = job.data;
    
    console.log(`[Idempotency] Processing job ${job.id} for transaction ${transactionId}`);
    
    // Idempotency check inside the handler
    // Double safeguard to ensure we don't process it again if it somehow bypassed the queue jobId check
    if (processedTransactions.has(transactionId)) {
        console.log(`[Idempotency] Transaction ${transactionId} already processed. Skipping to avoid duplicate side-effects.`);
        return { status: 'already_processed', transactionId };
    }
    
    // Simulate processing time (e.g. charging a credit card)
    await new Promise(resolve => setTimeout(resolve, 2000));
    
    // Mark as processed in our "database"
    processedTransactions.add(transactionId);
    console.log(`[Idempotency] Successfully processed transaction ${transactionId} for amount $${amount}`);
    
    return { status: 'processed', transactionId, amount };
}, { connection: REDIS_CONNECTION });

worker.on('completed', (job, returnvalue) => {
    console.log(`[Idempotency] Job ${job.id} completed. Status: ${returnvalue.status}`);
});

// API endpoint to submit a transaction
app.post('/api/transaction', async (req, res) => {
    const { transactionId, amount } = req.body;
    
    if (!transactionId) {
        return res.status(400).json({ error: 'transactionId is required' });
    }
    
    // BullMQ built-in deduplication using jobId
    // If a job with the same jobId is already in the queue (waiting/active), it won't be duplicated.
    const job = await idempotentQueue.add('process-payment', { transactionId, amount }, { 
        jobId: transactionId // <--- Key for queue-level idempotency
    });
    
    res.json({ message: 'Transaction submitted', jobId: job.id, transactionId });
});

// API endpoint to check status
app.get('/api/status', async (req, res) => {
    const waiting = await idempotentQueue.getWaitingCount();
    const active = await idempotentQueue.getActiveCount();
    const completed = await idempotentQueue.getCompletedCount();
    
    res.json({ 
        queue: { waiting, active, completed },
        processedTransactionsCount: processedTransactions.size,
        processedTransactions: Array.from(processedTransactions)
    });
});

const PORT = 3004;
app.listen(PORT, () => {
    console.log(`[Idempotency Service] Server is running on http://localhost:${PORT}`);
});

const express = require("express");
const crypto = require("crypto");

const app = express();
app.use(express.json());

// -----------------------------
// In-memory stores (replace with DB/Redis in prod)
// -----------------------------
const idempotencyStore = new Map();
const paymentsDB = new Map();
const queue = [];

// -----------------------------
// Config
// -----------------------------
const MAX_QUEUE_SIZE = 100;
const MAX_CONCURRENT_WORKERS = 5;
let activeWorkers = 0;

// -----------------------------
// Utility
// -----------------------------
function hashPayload(payload) {
  return crypto.createHash("sha256").update(JSON.stringify(payload)).digest("hex");
}

function generateId() {
  return crypto.randomUUID();
}

// -----------------------------
// Simulated Third-Party Gateway
// -----------------------------
async function fakePaymentGateway(amount) {
  // Simulate random failures / delays
  await new Promise((r) => setTimeout(r, Math.random() * 1000));

  const rand = Math.random();

  if (rand < 0.2) {
    // simulate timeout
    throw new Error("TIMEOUT");
  }

  if (rand < 0.3) {
    return { status: "FAILED" };
  }

  return { status: "SUCCESS", transactionId: generateId() };
}

// -----------------------------
// API: Create Payment
// -----------------------------
app.post("/payments", async (req, res) => {
  const idempotencyKey = req.header("Idempotency-Key");

  if (!idempotencyKey) {
    return res.status(400).json({ error: "Missing Idempotency-Key" });
  }

  const requestHash = hashPayload(req.body);

  // ---- Idempotency check ----
  if (idempotencyStore.has(idempotencyKey)) {
    const existing = idempotencyStore.get(idempotencyKey);

    if (existing.requestHash !== requestHash) {
      return res.status(409).json({
        error: "Idempotency key reused with different payload",
      });
    }

    return res.json(existing.response);
  }

  // ---- Backpressure handling ----
  if (queue.length >= MAX_QUEUE_SIZE) {
    return res.status(429).json({
      error: "System overloaded, try again later",
    });
  }

  // ---- Create payment record ----
  const paymentId = generateId();

  const payment = {
    id: paymentId,
    amount: req.body.amount,
    status: "INITIATED",
  };

  paymentsDB.set(paymentId, payment);

  // ---- Store idempotency entry ----
  const response = { paymentId, status: "INITIATED" };

  idempotencyStore.set(idempotencyKey, {
    requestHash,
    response,
  });

  // ---- Async processing ----
  queue.push({ paymentId });

  processQueue();

  res.json(response);
});

// -----------------------------
// Worker Processor (Async + Idempotent)
// -----------------------------
async function processQueue() {
  if (activeWorkers >= MAX_CONCURRENT_WORKERS) return;
  if (queue.length === 0) return;

  const job = queue.shift();
  activeWorkers++;

  try {
    const payment = paymentsDB.get(job.paymentId);

    if (!payment) return;

    // ---- Idempotent check ----
    if (payment.status === "SUCCESS") {
      return;
    }

    payment.status = "PROCESSING";

    let result;
    try {
      result = await fakePaymentGateway(payment.amount);
    } catch (err) {
      // ---- Treat timeout as UNKNOWN ----
      payment.status = "UNKNOWN";
      return;
    }

    if (result.status === "SUCCESS") {
      payment.status = "SUCCESS";
      payment.transactionId = result.transactionId;
    } else {
      payment.status = "FAILED";
    }
  } finally {
    activeWorkers--;
    setImmediate(processQueue);
  }
}

// -----------------------------
// Reconciliation Job (Fix UNKNOWN states)
// -----------------------------
setInterval(() => {
  console.log("Running reconciliation...");

  for (const payment of paymentsDB.values()) {
    if (payment.status === "UNKNOWN") {
      // Retry safely (idempotent behavior)
      queue.push({ paymentId: payment.id });
    }
  }

  processQueue();
}, 10000);

// -----------------------------
// API: Get Payment Status
// -----------------------------
app.get("/payments/:id", (req, res) => {
  const payment = paymentsDB.get(req.params.id);

  if (!payment) {
    return res.status(404).json({ error: "Not found" });
  }

  res.json(payment);
});

// -----------------------------
app.listen(3000, () => {
  console.log("Server running on port 3000");
});

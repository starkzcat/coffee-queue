# ☕ Coffee Queue

### Production-Grade Real-Time Order & Inventory Engine

An optimized, multi-tenant "skip-the-line" queue management and ordering system tailored for independent coffee shops. This application addresses razor-thin hospitality margins by replacing high-fee marketplace aggregates with a high-concurrency, sub-second latency private booking layer.

---

## 🏗️ System Architecture

The application cleanly segregates public-facing client mutation triggers from internal state synchronization engines. Heavy load events during peak morning intervals are strictly isolated from dashboard read loops using an ACID-compliant transaction pipeline.

```
+---------------------------+        +---------------------------+
|    Client Mobile View     |        | Barista Dashboard Tablet  |
+---------------------------+        +---------------------------+
        |                ^                         ^
  Places Checkout   Subscribes to Event            | Receives Paid Orders
        |            State Stream                  | via Real-time Hook
        v                |                         |
+--------------------------------------------------+-------------+
|               Next.js Application Layer                        |
|   - Server Actions (Isolated Execution Blocks)                 |
|   - Webhook API Gateways (Signature Verified Verification)      |
+----------------------------------------------------------------+
        |
        v (Atomic Pessimistic Lock)
+----------------------------------------------------------------+
|              PostgreSQL Core Storage Engine                    |
|   - Concurrent Row Isolation (SELECT FOR UPDATE)               |
|   - Non-Negative Integer Constraint Asserts                    |
+----------------------------------------------------------------+

```

---

## 🧬 Database Schema Design

Structured natively inside PostgreSQL for optimal data integrity, absolute constraint mapping, and accelerated query execution through index isolation.

### 1. Store Tenants (`stores`)

Identifies unique physical cafe retail locations.

| Column | Type | Attributes |
| --- | --- | --- |
| `id` | `UUID` | `PRIMARY KEY`, `DEFAULT gen_random_uuid()` |
| `name` | `VARCHAR(255)` | `NOT NULL` |
| `slug` | `VARCHAR(255)` | `UNIQUE`, `NOT NULL` |
| `created_at` | `TIMESTAMP` | `DEFAULT NOW()` |

### 2. Live Inventory Control (`products`)

Tracks per-item retail parameters. Enforces absolute non-negative limitations directly at the database engine level.

| Column | Type | Attributes |
| --- | --- | --- |
| `id` | `UUID` | `PRIMARY KEY`, `DEFAULT gen_random_uuid()` |
| `store_id` | `UUID` | `REFERENCES stores(id) ON DELETE CASCADE` |
| `name` | `VARCHAR(255)` | `NOT NULL` |
| `price` | `INT` | `NOT NULL` (Stored in minor units, e.g., cents/rupiah) |
| `stock` | `INT` | `NOT NULL`, `CHECK (stock >= 0)` |

### 3. Orders Pipeline (`orders`)

Monitors the progress lifecycle of individual transactions. Uses an explicit database Enum state definition: `PENDING`, `PAID`, `PREPARING`, `READY`, `COMPLETED`, `FAILED`.

| Column | Type | Attributes |
| --- | --- | --- |
| `id` | `UUID` | `PRIMARY KEY`, `DEFAULT gen_random_uuid()` |
| `store_id` | `UUID` | `REFERENCES stores(id) ON DELETE CASCADE` |
| `status` | `order_status` | `NOT NULL`, `DEFAULT 'PENDING'` |
| `total_amount` | `INT` | `NOT NULL` |
| `idempotency_key` | `VARCHAR(255)` | `UNIQUE`, `NOT NULL` |

### 4. Line Items (`order_items`)

Breaks down the discrete content mappings of each finalized order transaction.

| Column | Type | Attributes |
| --- | --- | --- |
| `id` | `UUID` | `PRIMARY KEY`, `DEFAULT gen_random_uuid()` |
| `order_id` | `UUID` | `REFERENCES orders(id) ON DELETE CASCADE` |
| `product_id` | `UUID` | `REFERENCES products(id)` |
| `quantity` | `INT` | `NOT NULL`, `CHECK (quantity > 0)` |
| `unit_price` | `INT` | `NOT NULL` |

---

## ⚡ How I Solved Concurrency and Race Conditions

### The Challenge: The "Croissant Rush" Edge Case

During high-volume morning rush hours, multiple customers frequently attempt to purchase the exact same remaining inventory (e.g., the last remaining almond croissant) at the same millisecond.

A traditional application architecture handles this via two decoupled steps:

1. **Read:** Query the current database value (`SELECT stock FROM products WHERE id = x`).
2. **Write:** If stock $> 0$, execute a mutation (`UPDATE products SET stock = stock - 1`).

Under heavy concurrent traffic, multiple asynchronous server workers read identical stock values *before* any single worker can commit its update. This creates a classic data race, causing the application layer to accidentally oversell items and drive database integers below zero, crashing inventory state.

### The Engineering Solution: Database-Level Row Locking

**coffee-Queue** solves this vector completely by shifting transactional isolation from the application runtime environment directly down to the PostgreSQL engine through **Pessimistic Locking** (`SELECT ... FOR UPDATE`).

When a client initiates a checkout sequence, the database row representing that specific product is immediately locked. Any concurrent requests targeting that exact row are instantly blocked, forming a clean queue at the database level. They wait until the active parent transaction commits its modification or aborts.

```typescript
// app/actions/checkout.ts
import { db } from "@/db";
import { products, orders, orderItems } from "@/db/schema";
import { eq, sql } from "drizzle-orm";

export async function processCheckout(
  storeId: string, 
  items: Array<{ id: string; qty: number }>, 
  idempotencyKey: string
) {
  return await db.transaction(async (tx) => {
    
    // Step 1: Secure an explicit pessimistic row lock. 
    // This forces concurrent threads attempting to read or modify these exact 
    // rows to block cleanly until this transaction scope finishes executing.
    for (const item of items) {
      const [product] = await tx
        .select()
        .from(products)
        .where(eq(products.id, item.id))
        .for('update'); // CRITICAL: Row-level lock applied immediately

      // Guard Clause: Immediate validation check against authentic, locked data
      if (!product || product.stock < item.qty) {
        throw new Error(`Transaction aborted: Insufficient stock for ${product?.name || "Item"}`);
      }
    }

    // Step 2: Perform the atomic inventory deduction safely
    for (const item of items) {
      await tx
        .update(products)
        .set({ stock: sql`${products.stock} - ${item.qty}` })
        .where(eq(products.id, item.id));
    }

    // Step 3: Insert order entity. The absolute uniqueness constraint on 
    // idempotency_key prevents accidental double-billing at the network edge.
    const [newOrder] = await tx
      .insert(orders)
      .values({
        storeId,
        status: 'PAID',
        idempotencyKey,
        total_amount: calculateTotal(items),
      })
      .returning();

    return newOrder;
  });
}

```

### Safety Nets: Multi-Layered Protection

1. **Engine Level Asserts:** The `products` database table features a hard-coded check constraint (`CHECK (stock >= 0)`). If any untested code path somehow evades the transaction lock, the database engine will reject the mutation out-of-hand rather than corrupting state.
2. **Network Edge Idempotency:** The application passes unique, client-side generated `idempotency_key` strings along with every order. If a client experiences spotty mobile service and clicks payment triggers repeatedly, the API layer catches subsequent duplicate signatures early, ignoring them completely or returning the original successful transaction response.

---

## 🚀 Setup & Installation

### Prerequisites

* Node.js (v20 or higher)
* PostgreSQL (v15 or higher)

### Environment Setup

Create a `.env.local` configuration file in the project root directory:

```env
DATABASE_URL="postgresql://user:password@localhost:5432/coffee_queue"
NEXT_PUBLIC_APP_URL="http://localhost:3000"

```

### Quickstart Execution

1. Clone the repository and navigate to the project directory:
```bash
git clone https://github.com/username/coffee-queue.git
cd coffee-queue

```


2. Install dependencies:
```bash
npm install

```


3. Sync and push structural definitions to your local database engine:
```bash
npx drizzle-kit push

```


4. Spin up the development environment:
```bash
npm run dev

```



---

## 🛡️ License

Distributed under the MIT License. Review `LICENSE` for extended compliance terms.

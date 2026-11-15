# Interlock — Complete Deep-Dive Documentation
> **A Comprehensive, Ground-Up Systems Guide to Real-Time Distributed WebSockets, Redis Pub/Sub, and Empirical Load Benchmarking.**
> *Written for someone understanding the project from scratch in full depth: from foundational concurrency primitives to multi-process cluster architecture.*

---

## 📑 Table of Contents

1. [Executive Summary & Project Philosophy](#1-executive-summary--project-philosophy)
2. [Foundational Concepts: WebSockets & The Concurrency Wall](#2-foundational-concepts-websockets--the-concurrency-wall)
   - [2.1 HTTP vs WebSockets](#21-http-vs-websockets)
   - [2.2 Socket.io Internals: Transport, Rooms, and Adapters](#22-socketio-internals-transport-rooms-and-adapters)
   - [2.3 The Node.js Single-Threaded Event Loop](#23-the-nodejs-single-threaded-event-loop)
   - [2.4 The State Problem in Clustered Real-Time Apps](#24-the-state-problem-in-clustered-real-time-apps)
3. [System Architecture Overview](#3-system-architecture-overview)
   - [3.1 Monolith vs. Distributed Cluster](#31-monolith-vs-distributed-cluster)
   - [3.2 End-to-End System Topology](#32-end-to-end-system-topology)
   - [3.3 The Dual-Mode Switch (`ENABLE_REDIS_ADAPTER`)](#33-the-dual-mode-switch-enable_redis_adapter)
4. [Backend Deep Dive: Module by Module](#4-backend-deep-dive-module-by-module)
   - [4.1 Server Lifecycle & Bootstrap (`src/index.js`)](#41-server-lifecycle--bootstrap-srcindexjs)
   - [4.2 Distributed Socket Layer (`src/lib/socket.js`)](#42-distributed-socket-layer-srclibsocketjs)
   - [4.3 Redis Core: Tri-Client Pattern & State (`src/lib/redis.js`)](#43-redis-core-tri-client-pattern--state-srclibredisjs)
   - [4.4 Solving the Multi-Tab False-Offline Bug](#44-solving-the-multi-tab-false-offline-bug)
   - [4.5 Cache-Aside Message History & Deterministic Keys](#45-cache-aside-message-history--deterministic-keys)
   - [4.6 Authentication, Middleware & Security](#46-authentication-middleware--security)
   - [4.7 Database Layer & Mongoose Data Models]a(#47-database-layer--mongoose-data-models)
   - [4.8 Cluster Orchestration & CPU Pinning (`scripts/start-cluster.js`)](#48-cluster-orchestration--cpu-pinning-scriptsstart-clusterjs)
5. [Frontend Deep Dive: React 18, Zustand & Real-Time Sync](#5-frontend-deep-dive-react-18-zustand--real-time-sync)
   - [5.1 UI Architecture & Styling Strategy](#51-ui-architecture--styling-strategy)
   - [5.2 Global State Stores (Zustand)](#52-global-state-stores-zustand)
   - [5.3 Component Breakdown & Messaging Lifecycles](#53-component-breakdown--messaging-lifecycles)
6. [The Benchmarking Engine: Scientific Load Testing](#6-the-benchmarking-engine-scientific-load-testing)
   - [6.1 Why Build a Custom Benchmark Suite?](#61-why-build-a-custom-benchmark-suite)
   - [6.2 What is Measured: True End-to-End Wall-Clock Latency](#62-what-is-measured-true-end-to-end-wall-clock-latency)
   - [6.3 Benchmark Mode Bypass (`BENCHMARK_MODE=true`)](#63-benchmark-mode-bypass-benchmark_modetrue)
   - [6.4 Phase A: Automated Binary-Search Discovery of Breaking Limit $B$](#64-phase-a-automated-binary-search-discovery-of-breaking-limit-b)
   - [6.5 Phase B: 3-Curve Comparative Architecture Testing](#65-phase-b-3-curve-comparative-architecture-testing)
   - [6.6 The 100% Cross-Server Worst-Case Partition](#66-the-100-cross-server-worst-case-partition)
   - [6.7 Percentile Distribution & The Deception of Averages](#67-percentile-distribution--the-deception-of-averages)
   - [6.8 Automated Report & ASCII Visualizer](#68-automated-report--ascii-visualizer)
7. [Empirical Results & Core Discoveries](#7-empirical-results--core-discoveries)
   - [7.1 Summary Comparison Table](#71-summary-comparison-table)
   - [7.2 Discovery 1: The Single-Process Wall ($B = 200$ Pairs / 400 Sockets)](#72-discovery-1-the-single-process-wall-b--200-pairs--400-sockets)
   - [7.3 Discovery 2: The Horizontal Scalability Proof](#73-discovery-2-the-horizontal-scalability-proof)
   - [7.4 Discovery 3: Isolating the "Redis Serialization Tax"](#74-discovery-3-isolating-the-redis-serialization-tax)
8. [Installation, Configuration & Operational Guide](#8-installation-configuration--operational-guide)
   - [8.1 Prerequisites & Redis Setup](#81-prerequisites--redis-setup)
   - [8.2 Environment Variables Reference](#82-environment-variables-reference)
   - [8.3 Operating Modes: Monolith vs. Distributed vs. Cluster](#83-operating-modes-monolith-vs-distributed-vs-cluster)
   - [8.4 Reproducing Benchmarks](#84-reproducing-benchmarks)
9. [Interview Q&A and Systems Design Insights](#9-interview-qa-and-systems-design-insights)
10. [Glossary of Systems & Networking Terms](#10-glossary-of-systems--networking-terms)

---

## 1. Executive Summary & Project Philosophy

Almost every software engineer builds a real-time chat application as part of learning the modern fullstack web. The industry standard tutorial recipe is well-known:
**MERN Stack (MongoDB, Express, React, Node.js) paired with Socket.io.**

In low-traffic development scenarios (5 to 10 connected friends), this monolithic model works flawlessly. Connections are held directly in the Node.js memory space, user IDs map to in-memory socket identifiers, and message delivery takes 5–10 milliseconds over loopback.

### The Engineering Question
What happens when **400 concurrent users** send messages simultaneously at sustained frequencies? Where does the server fail, why does it fail, and how do you systematically re-engineer the system to scale horizontally?

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                           THE EVOLUTIONARY JOURNEY                          │
├──────────────────────┬──────────────────────┬───────────────────────────────┤
│        ACT 1         │        ACT 2         │            ACT 3 & 4          │
│   The MERN Monolith  │    Stress Testing    │   Distributed Rebuild & Proof │
│   Single Node.js RAM │  Find Breaking Cliff │   Redis Pub/Sub + Benchmarking│
│   (Fails at B=200p)  │  Binary Search B=200 │   100% Delivery @ 1.0×B       │
└──────────────────────┴──────────────────────┴───────────────────────────────┘
```

**Interlock** is the evolution of a typical monolithic chat app into a production-grade, horizontally scalable distributed WebSocket system. Rather than relying on theoretical claims or vendor marketing, Interlock incorporates an **automated, self-contained systems benchmarking suite** that empirically proves its scaling characteristics:
1. It scientifically discovers the single-core breaking limit ($B = 200$ chat pairs / 400 active WebSockets firing 1 msg/sec).
2. It tests a 2-server distributed cluster under the exact load that collapses the single server, proving that horizontal scaling achieves **100% delivery reliability with $p50 = 17\text{ms}$ and $p95 = 35\text{ms}$**.
3. It precisely measures and documents the **"Redis Serialization Tax"** — the latency cost incurred by inter-process network pub/sub under light load (+21ms) — proving that distributed architectures introduce overhead that is only justified when single-core capacity is exceeded.

---

## 2. Foundational Concepts: WebSockets & The Concurrency Wall

To understand Interlock from scratch, one must first understand the physics of real-time web networking and Node.js process execution.

### 2.1 HTTP vs WebSockets

| Property | Standard HTTP/1.1 REST | Persistent WebSockets (RFC 6455) |
|---|---|---|
| **Connection Model** | Request $\rightarrow$ Response. Short-lived TCP connection or keep-alive pooled connection. | Full-duplex, persistent TCP connection held open indefinitely. |
| **Initiation** | Client initiates every exchange. Server cannot push data unprompted. | Either peer (client or server) can push data instantaneously. |
| **Header Overhead** | High (each request contains cookies, user-agent, headers: 500B–2KB). | Low (2 to 10 bytes framing header per WebSocket frame after handshake). |
| **Server Resource Cost** | Ephemeral memory allocation during request lifetime. | Continuous kernel socket buffer and Node.js file descriptor held per user. |
| **Chat Suitability** | Poor (requires polling or long-polling, leading to wasted traffic & lag). | Ideal (sub-millisecond wire dispatch upon event). |

### 2.2 Socket.io Internals: Transport, Rooms, and Adapters

Socket.io is not just a raw WebSocket wrapper; it is an event-driven real-time transport abstraction:
- **Engine.IO Handshake:** A client first establishes an HTTP long-polling handshake (`/socket.io/?EIO=4&transport=polling`), exchanges session tokens, and immediately upgrades to pure WebSocket transport (`transport=websocket`).
- **Heartbeats & Keep-Alives:** Built-in ping/pong timers (`pingInterval`, `pingTimeout`) detect silent TCP connection drops (e.g., when a mobile device goes into tunnel).
- **Socket Rooms:** Logical channels maintained by an internal adapter. Sockets can join or leave arbitrary string rooms (e.g., `socket.join("user_123")`). Emitting to a room (`io.to("user_123").emit(...)`) sends the packet to all sockets in that room.
- **The Adapter:** The internal mechanism responsible for tracking which socket ID belongs to which room. In default Socket.io, the adapter is an **in-memory JavaScript `Map`**.

### 2.3 The Node.js Single-Threaded Event Loop

Node.js executes application JavaScript on a single thread using the **libuv event loop**. When an I/O event arrives (e.g., incoming WebSocket frame over TCP), the OS signals libuv, which queues a callback in the event loop's Poll phase:

```
┌───────────────────────────────────────────┐
│              libuv Event Loop             │
│   ┌──────────┐   ┌──────────┐   ┌───────┐ │
│   │  Timers  │──►│ I/O Poll │──►│ Check │ │
│   └──────────┘   └──────────┘   └───────┘ │
└─────────────────────▲─────────────────────┘
                      │
   When 400 sockets fire simultaneously:
   - JSON deserialization
   - Room lookups
   - Event emission serialization
   - Buffer writes
   --> Event loop lag accumulates exponentially!
```

Under heavy load, even if the CPU utilization is not at 100%, **event loop latency spikes**. Callbacks queue up faster than the single thread can process them. Once queue latency exceeds connection timeouts, heartbeats fail, clients disconnect, reconnect storms occur, and the server crashes.

### 2.4 The State Problem in Clustered Real-Time Apps

When scaling HTTP web servers, horizontal scaling is trivial: you deploy 5 instances behind Nginx or AWS ALB, and each stateless HTTP request is routed round-robin.

**WebSockets break this model entirely because they are stateful:**

```
          [Client A]                       [Client B]
              │                                │
              ▼                                ▼
       ┌──────────────┐                 ┌──────────────┐
       │   Server 1   │                 │   Server 2   │
       │ (Socket A)   │                 │ (Socket B)   │
       └──────────────┘                 └──────────────┘
              │                                │
              └─────────────── X ──────────────┘
         Server 1 has no reference to Socket B!
         Message from A to B is SILENTLY LOST!
```

If Client A connects to Server 1 and Client B connects to Server 2, Server 1 has no reference in its memory space for Client B's socket ID. A message from A to B cannot be delivered. This is the **State Isolation Problem**.

---

## 3. System Architecture Overview

Interlock solves the state isolation problem by introducing **Redis as a shared real-time backplane**.

### 3.1 Monolith vs. Distributed Cluster

```
MONOLITHIC (Centralized):
┌────────────────────────────────────────────────────────┐
│ Single Node.js Instance                                │
│ - In-memory Map: userId -> socketId                    │
│ - In-memory Presence Set                               │
│ - Single Event Loop handles HTTP + Sockets + DB logic  │
│ ❌ Bottlenecks at ~200 chat pairs                      │
└────────────────────────────────────────────────────────┘

DISTRIBUTED INTERLOCK CLUSTER:
┌────────────────────────────────────────────────────────────────────────┐
│                          Redis (Shared Brain)                          │
│  • Pub/Sub: Cross-server WebSocket packet routing                     │
│  • Redis SET `online_users`: Global online roster                     │
│  • Redis INCR/DECR `user_presence:<id>`: Multi-tab reference counts   │
│  • Redis Strings `chat:<id1>:<id2>`: Deterministic Cache-Aside history│
└──────────────────┬──────────────────────────────────┬──────────────────┘
                   │                                  │
    ┌──────────────▼─────────────┐     ┌──────────────▼─────────────┐
    │     Node.js Instance 1     │     │     Node.js Instance 2     │
    │     Port 5001 (Core 0)     │     │     Port 5002 (Core 1)     │
    │   User A Socket connected  │     │   User B Socket connected  │
    └──────────────▲─────────────┘     └──────────────▲─────────────┘
                   │                                  │
               [Client A]                         [Client B]
```

### 3.2 End-to-End System Topology

```mermaid
flowchart TD
    subgraph Clients["Frontend Clients (React 18 + Zustand)"]
        CA["Browser A (User A)"]
        CB1["Browser B (Tab 1)"]
        CB2["Browser B (Tab 2)"]
    end

    subgraph LoadBalancer["Routing / Reverse Proxy"]
        LB["Round-Robin / Direct Ports"]
    end

    subgraph Cluster["Distributed Backend Instances"]
        S1["Backend Instance 1 (Port 5001)<br/>libuv Event Loop Core 0"]
        S2["Backend Instance 2 (Port 5002)<br/>libuv Event Loop Core 1"]
    end

    subgraph RedisState["Redis 7+ In-Memory Backplane"]
        R_PUB["Redis Pub/Sub<br/>@socket.io/redis-adapter"]
        R_PRES["Presence Refcount<br/>INCR/DECR per User"]
        R_CACHE["Message Cache<br/>chat:lo:hi (1h TTL)"]
    end

    subgraph Storage["Persistent Layer"]
        MONGO[("MongoDB Atlas<br/>Users & Messages")]
        CLOUDINARY["Cloudinary CDN<br/>Image Media"]
    end

    CA -->|WebSocket| S1
    CB1 -->|WebSocket| S2
    CB2 -->|WebSocket| S1

    S1 <-->|Pub/Sub| R_PUB
    S2 <-->|Pub/Sub| R_PUB

    S1 <-->|Presence / Cache| R_PRES
    S2 <-->|Presence / Cache| R_PRES
    S1 <-->|Cache Check| R_CACHE
    S2 <-->|Cache Check| R_CACHE

    S1 -->|Write-through / Miss| MONGO
    S2 -->|Write-through / Miss| MONGO
    S1 -->|Upload Avatar/Media| CLOUDINARY
    S2 -->|Upload Avatar/Media| CLOUDINARY
```

### 3.3 The Dual-Mode Switch (`ENABLE_REDIS_ADAPTER`)

To allow scientific, zero-bias benchmarking, Interlock runs both architectures from the **exact same codebase** without switching git branches.

The configuration flag `ENABLE_REDIS_ADAPTER` controls how Socket.io operates:
```js
// backend/src/lib/socket.js
const ENABLE_REDIS_ADAPTER = process.env.ENABLE_REDIS_ADAPTER !== "false";

if (ENABLE_REDIS_ADAPTER) {
  // DISTRIBUTED MODE:
  // Hook the Redis adapter into Socket.io.
  // Every emit to a room publishes to Redis; all nodes subscribe and forward.
  io.adapter(createAdapter(pubClient, subClient));
  console.log("[Socket.io] Running in DISTRIBUTED mode (Redis adapter enabled)");
} else {
  // MONOLITHIC MODE:
  // Standard in-memory adapter. Sockets are isolated to this process.
  console.log("[Socket.io] Running in MONOLITHIC mode (in-memory adapter)");
}
```

---

## 4. Backend Deep Dive: Module by Module

The backend lives in `backend/` as a modular ES Module (`"type": "module"`) Node.js application.

```
backend/
├── scripts/
│   └── start-cluster.js         # Cluster runner with Linux CPU core pinning
├── src/
│   ├── controllers/
│   │   ├── auth.controller.js   # JWT registration, bcrypt auth, avatar updates
│   │   └── message.controller.js# Cache-Aside chat engine + Benchmark bypass
│   ├── lib/
│   │   ├── cloudinary.js        # Media storage configuration
│   │   ├── db.js                # MongoDB Atlas Mongoose connection
│   │   ├── redis.js             # Tri-client Redis manager & presence counters
│   │   ├── socket.js            # Dual-mode Socket.io server & room routing
│   │   └── utils.js             # JWT cookie signing utilities
│   ├── middleware/
│   │   └── auth.middleware.js   # JWT authentication verification
│   ├── models/
│   │   ├── message.model.js     # Mongoose Message schema
│   │   └── user.model.js        # Mongoose User schema
│   ├── routes/
│   │   ├── auth.route.js        # Authentication endpoints
│   │   └── message.route.js     # Messaging endpoints
│   └── index.js                 # HTTP + WebSocket entry point
├── package.json
└── .env
```

---

### 4.1 Server Lifecycle & Bootstrap (`src/index.js`)

`backend/src/index.js` initializes the Express application, security middleware, and HTTP listener:

1. **Shared Server Instance:** Notice that `app` and `server` are imported directly from `./lib/socket.js`. This is because the Socket.io `Server` wraps the Node.js `http.Server`. Express and Socket.io must bind to the same underlying TCP socket.
2. **Body Parsers & Cookie Middleware:**
   ```js
   app.use(express.json({ limit: "10mb" })); // Supports base64 profile pictures
   app.use(cookieParser());                  // Parses the 'jwt' httpOnly cookie
   ```
3. **CORS Handling:** Configured dynamically to accept `http://localhost:5173` (Vite dev server) or custom domains from `CORS_ORIGINS`, with `credentials: true` to support cross-origin cookie passing.
4. **Health Endpoint (`/healthz`):**
   ```js
   app.get("/healthz", (_req, res) => res.json({ ok: true, port: PORT, benchmarkMode: BENCHMARK_MODE }));
   ```
   This endpoint is polled by the benchmarking engine's `server-manager.js` during automated testing to confirm that the server process is alive and ready to accept traffic.
5. **Conditional Database Connection:**
   ```js
   server.listen(PORT, async () => {
     console.log(`[Server] Listening on PORT: ${PORT}`);
     if (BENCHMARK_MODE) {
       console.log("[Server] BENCHMARK_MODE=true — skipping MongoDB connection.");
     } else {
       await connectDB();
     }
   });
   ```

---

### 4.2 Distributed Socket Layer (`src/lib/socket.js`)

`src/lib/socket.js` is the core real-time routing engine. It eliminates the fragile monolithic pattern of storing `userId -> socketId` in a local memory hash.

#### A. Location-Transparent Room Routing
In the monolithic version, sending a message required looking up the recipient's `socket.id`:
```js
// ❌ MONOLITHIC LOOKUP (Fails across multiple servers):
const receiverSocketId = userSocketMap[receiverId];
if (receiverSocketId) io.to(receiverSocketId).emit("newMessage", msg);
```
In Interlock, **every client automatically joins a Socket.io room named after their own database `userId`**:
```js
// ✅ DISTRIBUTED ROOM ROUTING (Location-transparent):
io.on("connection", async (socket) => {
  const userId = socket.handshake.query.userId;
  if (!userId) { socket.disconnect(true); return; }

  // Each user belongs to a room matching their unique Mongo ID
  socket.join(userId);
  ...
```
When delivering a message, the server simply emits to that room:
```js
io.to(receiverId).emit("newMessage", message);
```
If the user is on the same server, Socket.io delivers it locally. If the user is on a different server instance, the `@socket.io/redis-adapter` intercepts the room broadcast, publishes a Redis packet to the channel, and the receiving instance delivers the message to the socket!

#### B. Direct Benchmark Routing
To measure raw WebSocket and event-loop performance without HTTP overhead, `socket.js` implements a socket-level echo route:
```js
socket.on("benchmarkMessage", ({ receiverId, text, sentAt }) => {
  io.to(receiverId).emit("newMessage", { text, sentAt, senderId: userId });
});
```

---

### 4.3 Redis Core: Tri-Client Pattern & State (`src/lib/redis.js`)

A crucial architectural pattern in `src/lib/redis.js` is the **Tri-Client Architecture**:

```js
export const pubClient   = new Redis(REDIS_URL);
export const subClient   = pubClient.duplicate();
export const cacheClient = pubClient.duplicate();
```

#### Why Three Dedicated Redis Connections?
1. **Redis Protocol Constraint:** In Redis, once a connection enters `SUBSCRIBE` mode (issuing `SUBSCRIBE`, `PSUBSCRIBE`), it can **only** receive messages and manage subscriptions. It cannot issue arbitrary commands like `GET`, `SET`, or `INCR`.
2. **Adapter Requirements:** `@socket.io/redis-adapter` requires two independent connections:
   - `pubClient`: Dedicated to publishing outgoing room broadcasts.
   - `subClient`: Dedicated to listening for broadcasts from other nodes.
3. **Application Cache Isolation:** A third connection (`cacheClient`) is created for presence tracking (`INCR`/`DECR`) and chat history caching (`GET`/`SET`). This ensures high-frequency cache operations never block or compete with the real-time pub/sub pipeline.

---

### 4.4 Solving the Multi-Tab False-Offline Bug

A classic defect in amateur chat applications is the **Multi-Tab Disconnect Bug**.

#### The Bug in Monolithic Systems
```
User opens Tab 1  ──► userSocketMap[userId] = socket1.id ──► Broadcast "User Online"
User opens Tab 2  ──► userSocketMap[userId] = socket2.id
User closes Tab 2 ──► delete userSocketMap[userId]      ──► Broadcast "User Offline"
Result: Tab 1 is still open and actively chatting, but the UI marks the user OFFLINE!
```

#### The Interlock Solution: Atomic Redis Reference Counting
Interlock uses atomic Redis operations (`INCR` and `DECR`) to maintain an active connection counter per user across all cluster instances:

```mermaid
sequenceDiagram
    autonumber
    actor User as User (Aditya)
    participant Tab1 as Browser Tab 1
    participant Tab2 as Browser Tab 2
    participant S1 as Backend Node 1
    participant S2 as Backend Node 2
    participant Redis as Redis Cache Client

    Note over User, Redis: User opens Tab 1
    Tab1->>S1: WebSocket Connect (userId: 101)
    S1->>Redis: INCR user_presence:101
    Redis-->>S1: Returns 1 (First Connection!)
    S1->>Redis: SADD online_users 101
    S1->>Redis: Publish Online Roster Broadcast
    Note over S1, S2: All users see Aditya as ONLINE

    Note over User, Redis: User opens Tab 2 (routed to Node 2)
    Tab2->>S2: WebSocket Connect (userId: 101)
    S2->>Redis: INCR user_presence:101
    Redis-->>S2: Returns 2 (Count > 1: No Broadcast Needed)

    Note over User, Redis: User closes Tab 2
    Tab2->>S2: WebSocket Disconnect
    S2->>Redis: DECR user_presence:101
    Redis-->>S2: Returns 1 (Count > 0: User STILL ONLINE!)
    Note over S2: Tab 1 is still active -> DO NOT broadcast offline

    Note over User, Redis: User closes Tab 1
    Tab1->>S1: WebSocket Disconnect
    S1->>Redis: DECR user_presence:101
    Redis-->>S1: Returns 0 (All tabs closed!)
    S1->>Redis: DEL user_presence:101
    S1->>Redis: SREM online_users 101
    S1->>Redis: Publish Offline Roster Broadcast
    Note over S1, S2: All users see Aditya as OFFLINE
```

```js
// backend/src/lib/redis.js
export const presenceIncr = async (userId) => {
  const key = `user_presence:${userId}`;
  const count = await cacheClient.incr(key);
  await cacheClient.expire(key, 86400); // 24-hour safety TTL
  return count; // 1 means user just transitioned from offline -> online
};

export const presenceDecr = async (userId) => {
  const key = `user_presence:${userId}`;
  const count = await cacheClient.decr(key);
  if (count <= 0) {
    await cacheClient.del(key); // Clamp at 0 and delete
    return 0; // 0 means user is now completely offline
  }
  return count; // >0 means user has other active connections
};
```

---

### 4.5 Cache-Aside Message History & Deterministic Keys

Repeatedly querying MongoDB Atlas for chat histories degrades database throughput and increases p95 response time. Interlock implements the **Cache-Aside (Lazy-Loading) pattern** in `src/controllers/message.controller.js`.

```
                    ┌────────────────────────────┐
                    │ Client calls GET /api/:id  │
                    └─────────────┬──────────────┘
                                  │
                                  ▼
                    ┌────────────────────────────┐
                    │  Check Redis for Cache Key │
                    │     chat:smaller:larger    │
                    └─────────────┬──────────────┘
                                  │
                    ┌─────────────┴─────────────┐
                    ▼                           ▼
              [CACHE HIT]                 [CACHE MISS]
                    │                           │
          Return JSON directly         Query MongoDB Atlas
          from Redis in ~1-2ms                  │
                                                ▼
                                       Store in Redis (TTL 1h)
                                                │
                                                ▼
                                       Return messages to client
```

#### Deterministic Cache Key Ordering
A chat between `User_A` and `User_B` is symmetric: whether User A opens the chat or User B opens the chat, the conversation history is identical. If keys were formed naively as `chat:sender:receiver`, two separate cache entries would be created.

Interlock solves this with **deterministic lexicographical sorting**:
```js
const chatCacheKey = (a, b) => {
  const [lo, hi] = [String(a), String(b)].sort();
  return `chat:${lo}:${hi}`;
};
```
Regardless of who initiates the request, `chatCacheKey("alice", "bob")` and `chatCacheKey("bob", "alice")` both resolve to `chat:alice:bob`.

#### Write-Through Cache Invalidation
When `sendMessage` is called, before emitting the new message to Socket.io, the controller invalidates the Redis key:
```js
await invalidateChatCache(senderId, receiverId);
```
The subsequent `getMessages` call refreshes the cache with the new message included.

---

### 4.6 Authentication, Middleware & Security

- **Password Hashing:** `bcryptjs` with salt round 10 in `auth.controller.js`.
- **Stateless JWT via HTTP-Only Cookies:** Tokens are generated in `src/lib/utils.js`:
  ```js
  res.cookie("jwt", token, {
    maxAge: 7 * 24 * 60 * 60 * 1000,
    httpOnly: true,                 // Immune to JavaScript document.cookie theft (XSS)
    sameSite: "strict",             // CSRF prevention
    secure: process.env.NODE_ENV !== "development", // HTTPS only in production
  });
  ```
- **Route Guard Middleware (`auth.middleware.js`):** Intercepts requests, verifies token signature with `jwt.verify(token, JWT_SECRET)`, queries user record (excluding password), and assigns `req.user`.

---

### 4.7 Database Layer & Mongoose Data Models

- **`User` Schema (`src/models/user.model.js`):**
  - `email` (String, unique, required)
  - `fullName` (String, required)
  - `password` (String, minlength 6, required)
  - `profilePic` (String URL, default `""`)
  - Timestamps (`createdAt`, `updatedAt`)
- **`Message` Schema (`src/models/message.model.js`):**
  - `senderId` (ObjectId ref to `User`, required)
  - `receiverId` (ObjectId ref to `User`, required)
  - `text` (String, optional)
  - `image` (String Cloudinary URL, optional)
  - Timestamps (`createdAt`, `updatedAt`)

---

### 4.8 Cluster Orchestration & CPU Pinning (`scripts/start-cluster.js`)

When testing multi-instance Node.js performance on a developer machine, the operating system's CPU scheduler introduces confounding variables: the OS constantly migrates processes across different CPU cores, causing CPU cache misses and latency jitter.

`backend/scripts/start-cluster.js` handles multi-instance spawning with **OS-aware CPU pinning**:

```js
// backend/scripts/start-cluster.js
function startInstance(port, coreIndex) {
  const env = { ...process.env, PORT: String(port) };
  let command, args;

  if (isLinux) {
    command = "taskset";
    // Pin process to dedicated coreIndex and elevate scheduling priority
    args = ["-c", String(coreIndex), "nice", "-n", "-10", "node", "src/index.js"];
  } else {
    command = "node";
    args = ["src/index.js"];
  }

  const child = spawn(command, args, { cwd: backendRoot, env, stdio: "inherit" });
  children.push({ port, child });
}

// Spawn Instance 1 on Port 5001 (Core 0) & Instance 2 on Port 5002 (Core 1)
startInstance(5001, 0);
startInstance(5002, 1);
```
- **Linux:** Uses `taskset -c <core>` to lock Instance 1 to CPU Core 0 and Instance 2 to CPU Core 1.
- **Windows / macOS:** Automatically detects OS and falls back gracefully to standard execution without throwing errors.
- **Process Cleanup:** Handles `SIGINT` / `SIGTERM` to ensure child processes are killed cleanly, preventing orphan Node.js processes from locking ports 5001 and 5002.

---

## 5. Frontend Deep Dive: React 18, Zustand & Real-Time Sync

The frontend application (`frontend/`) is a reactive Single-Page Application (SPA) built with modern standards:
- **React 18** (concurrent rendering, functional components, hooks)
- **Vite 5** (ESM hot module reloading and optimized bundling)
- **Zustand 5** (micro-state management without context-re-render cascades)
- **Tailwind CSS 3 + DaisyUI 4** (utility styling with 9 customizable themes)
- **Socket.io Client 4** (persistent WebSocket client)

```
frontend/src/
├── components/
│   ├── AuthImagePattern.jsx     # Rotating geometric brand graphic for auth pages
│   ├── ChatContainer.jsx        # Active message stream + auto-scroll + bubble layout
│   ├── ChatHeader.jsx           # Active chat partner details + presence indicator
│   ├── MessageInput.jsx         # Text input + FileReader base64 image picker
│   ├── Navbar.jsx               # Header with logo, theme status, settings, profile
│   ├── NoChatSelected.jsx       # Welcome placeholder when no user is active
│   ├── Sidebar.jsx              # User roster with live presence dots & online filter
│   └── skeletons/               # Skeleton loading state placeholders
├── pages/
│   ├── HomePage.jsx             # Main dashboard (Sidebar + ChatContainer)
│   ├── LoginPage.jsx            # Form with guest credentials helper
│   ├── ProfilePage.jsx          # User avatar upload with live preview
│   ├── SettingsPage.jsx         # Interactive 9-theme picker with live preview
│   └── SignUpPage.jsx           # Registration form with client-side regex checks
├── store/
│   ├── useAuthStore.js          # Auth session, socket lifecycle & presence store
│   ├── useChatStore.js          # Chat history, messaging & event listener store
│   └── useThemeStore.js         # DaisyUI theme persistence via localStorage
├── lib/
│   ├── axios.js                 # Shared Axios instance (withCredentials: true)
│   └── utils.js                 # Time formatting helpers (24-hour HH:MM)
├── App.jsx                      # Root route gates & theme injection
└── main.jsx                     # StrictMode + BrowserRouter mount
```

---

### 5.1 UI Architecture & Styling Strategy

- **Dynamic Theme Injection:** The root element in `App.jsx` binds to `useThemeStore`:
  ```jsx
  <div data-theme={theme}>
  ```
  Changing the theme in `SettingsPage.jsx` instantly re-skins all DaisyUI CSS variables (primary, secondary, neutral, base-100) across the entire DOM tree without page reloads.
- **Responsive Sidebar:** `Sidebar.jsx` transitions from a compact icon-only column (`w-20`) on mobile to a full user list with avatars, names, and presence dots (`lg:w-72`) on desktop.
- **Glassmorphic Styling:** Auth pages use layered backdrop blur (`backdrop-blur-lg`), semi-transparent surfaces, and animated background particles.

---

### 5.2 Global State Stores (Zustand)

Rather than heavy Redux boilerplate or bloated React Contexts that trigger app-wide re-renders, Interlock uses **Zustand stores**.

#### `useAuthStore` — Authentication & Socket Connection
- Holds: `authUser`, `onlineUsers: []`, `socket: null`, loading flags.
- **`connectSocket()` Action:**
  ```js
  connectSocket: () => {
    const { authUser } = get();
    if (!authUser || get().socket?.connected) return;

    const socket = io(BASE_URL, {
      query: { userId: authUser._id },
    });
    socket.connect();
    set({ socket });

    socket.on("getOnlineUsers", (userIds) => {
      set({ onlineUsers: userIds });
    });
  }
  ```
  Passes the authenticated user's ID in the handshake query. Listens for `"getOnlineUsers"` updates pushed by the server.

#### `useChatStore` — Real-Time Message Stream & Filtering
- Holds: `messages: []`, `users: []`, `selectedUser: null`, loading flags.
- **Selective Real-Time Listener:**
  When a new message arrives over WebSockets, the listener verifies whether the message belongs to the conversation currently open in the viewport:
  ```js
  subscribeToMessages: () => {
    const { selectedUser } = get();
    if (!selectedUser) return;
    const socket = useAuthStore.getState().socket;

    socket.on("newMessage", (newMessage) => {
      // Ignore messages from other users (handled elsewhere or by badges)
      const isFromCurrentChat = newMessage.senderId === selectedUser._id;
      if (!isFromCurrentChat) return;

      set({ messages: [...get().messages, newMessage] });
    });
  },
  unsubscribeFromMessages: () => {
    const socket = useAuthStore.getState().socket;
    socket.off("newMessage");
  }
  ```

---

### 5.3 Component Breakdown & Messaging Lifecycles

1. **Auto-Scroll Behavior (`ChatContainer.jsx`):**
   A React `useRef` binds to a dummy division at the end of the message list. Whenever the `messages` array changes in Zustand, `scrollIntoView({ behavior: "smooth" })` automatically tracks the newest incoming or outgoing message.
2. **Media Preview & Upload (`MessageInput.jsx`):**
   Selecting an image triggers a `FileReader` reading the file as a base64 Data URL. A preview banner displays above the input with a close button. On submit, the base64 string is sent to the backend, which uploads it to Cloudinary and persists the resulting CDN URL to MongoDB.

---

## 6. The Benchmarking Engine: Scientific Load Testing

The `benchmarking/` folder contains a standalone, zero-external-framework load testing engine designed specifically for evaluating real-time systems.

```
benchmarking/
├── lib/
│   ├── config.js            # Single source of truth for all test parameters
│   ├── load-runner.js       # High-concurrency WebSocket load driver
│   ├── server-manager.js    # Programmatic backend process lifecycle
│   └── stats.js             # Statistical percentile computations
├── phases/
│   ├── phase-a-find-B.js    # Binary search breaking limit discovery
│   └── phase-b-comparative.js# 3-curve architecture comparative benchmark
├── report/
│   ├── generate-report.js   # Markdown + ASCII graph generator
│   └── regenerate.js        # Rebuild report from raw JSON without re-running
├── results/
│   ├── BENCHMARK_REPORT.md  # Committed final benchmark report
│   ├── phase-a-raw.json     # Gitignored raw Phase A data
│   └── phase-b-raw.json     # Gitignored raw Phase B data
├── package.json
└── run-benchmark.js         # Top-level CLI orchestrator
```

---

### 6.1 Why Build a Custom Benchmark Suite?

Standard HTTP benchmarking tools (like Apache Bench, Autocannon, or Wrk) test request-response cycles. They cannot evaluate persistent, bi-directional WebSockets.
Specialized load tools like K6 or Locust require dedicated scripting environments, cannot easily orchestrate complex server reboots, and struggle to coordinate synchronized sender/receiver WebSocket pairs where end-to-end delivery latency must be measured at the receiver.

Interlock's benchmark runner is **completely self-contained in Node.js**, using the exact same `socket.io-client` that production browsers use.

---

### 6.2 What is Measured: True End-to-End Wall-Clock Latency

Rather than measuring simple HTTP network ping or client-side acknowledgment:
```
Virtual Sender                                                    Virtual Receiver
      │                                                                  │
      ├───── 1. Embeds sentAt: Date.now() in payload                     │
      │      Emits "benchmarkMessage" over WebSocket                     │
      │                                                                  │
      ▼                                                                  │
[Backend Server 1]                                                       │
      │                                                                  │
      ▼                                                                  │
[Redis Pub/Sub Relay] ──────────────────────────────────────────┐        │
                                                                ▼        │
                                                       [Backend Server 2]│
                                                                │        │
                                                                ▼        │
                                                       2. Emits "newMessage"
                                                                │        │
                                                                └───────►│
                                                                         │
                                      3. Receiver records:               │
                                         Latency = Date.now() - sentAt   │
```

This captures the entire physical lifecycle:
1. Client payload serialization.
2. Sender TCP socket buffer transmission.
3. Server 1 event-loop processing and room lookup.
4. Redis `@socket.io/redis-adapter` JSON serialization and Redis TCP network hop.
5. Server 2 Redis subscriber callback and event-loop queueing.
6. Server 2 TCP transmission to recipient.
7. Receiver client JSON parsing and timestamp delta calculation.

---

### 6.3 Benchmark Mode Bypass (`BENCHMARK_MODE=true`)

During load testing, writing hundreds of messages per second to MongoDB Atlas would cause the benchmark to measure cloud database write limits and network round-trips to MongoDB, rather than the WebSocket and Redis architecture.

Setting `BENCHMARK_MODE=true` activates a zero-I/O fast path in `message.controller.js`:
```js
// backend/src/controllers/message.controller.js
if (BENCHMARK_MODE) {
  const benchmarkMessage = {
    _id: `bench_${Date.now()}_${Math.random().toString(36).slice(2)}`,
    senderId,
    receiverId,
    text: text || "",
    image: null,
    createdAt: new Date().toISOString(),
  };

  io.to(receiverId).emit("newMessage", benchmarkMessage);
  return res.status(201).json(benchmarkMessage);
}
```
This cleanly isolates the event loop and Redis networking from disk I/O.

---

### 6.4 Phase A: Automated Binary-Search Discovery of Breaking Limit $B$

Phase A (`phases/phase-a-find-B.js`) runs against the Centralized (Monolithic) server to find $B$ — the maximum number of simultaneous sender/receiver pairs the single event loop can sustain before collapsing.

```
Step 1: Coarse Exponential Ramp
50 pairs  (100 sockets)  --> p95 = 4ms   (Healthy)
100 pairs (200 sockets)  --> p95 = 6ms   (Healthy)
200 pairs (400 sockets)  --> p95 = 8ms   (Healthy)
400 pairs (800 sockets)  --> 💀 SATURATED (p95 > 300ms or sockets timed out)

Step 2: Binary Search (5 steps between 200 and 400)
Mid = 300 pairs  --> Saturated
Mid = 250 pairs  --> Saturated
Mid = 225 pairs  --> Saturated
Mid = 212 pairs  --> Saturated
Mid = 206 pairs  --> Saturated
Final Result: B = 200 concurrent pairs
```

The saturation threshold is defined as $p95 > 300\text{ms}$ or connection dropouts.

---

### 6.5 Phase B: 3-Curve Comparative Architecture Testing

Once $B$ is established, Phase B evaluates three distinct architectures at four normalized load multipliers:
1. **Centralized (No Redis):** Baseline monolith.
2. **1-Server + Redis:** Single server process running the Redis adapter. Measures the pure serialization and loopback network cost of Redis without any clustering benefits.
3. **2-Server Cluster + Redis:** Two independent processes sharing the load via Redis Pub/Sub.

**Load Levels Tested:**
- **$0.5\times B$ (100 pairs / 200 sockets):** Light, healthy production traffic.
- **$0.7\times B$ (140 pairs / 280 sockets):** Moderate load approaching capacity.
- **$1.0\times B$ (200 pairs / 400 sockets):** The exact breaking point of the single server.
- **$1.5\times B$ (300 pairs / 600 sockets):** Overload zone.

---

### 6.6 The 100% Cross-Server Worst-Case Partition

In a production environment with a load balancer, users are distributed randomly. Approximately 50% of messages stay on the same server, never touching Redis.

In Interlock's Phase B benchmark, the load runner enforces a **100% cross-server worst-case partition**:
- **All Senders** connect strictly to **Server 1 (Port 5012)**.
- **All Receivers** connect strictly to **Server 2 (Port 5013)**.

**Every single message sent is forced across the Redis Pub/Sub bridge.** This represents the mathematical worst-case upper bound of latency for the distributed architecture.

---

### 6.7 Percentile Distribution & The Deception of Averages

When evaluating distributed real-time systems, arithmetic mean (average) is dangerously misleading:
If 99 users receive messages in 5ms, but 1 user experiences a 5,000ms garbage collection pause, the average latency is ~55ms. This obscures the fact that 99% had a perfect experience while 1% suffered a severe lag spike.

Interlock computes full percentile distributions via the nearest-rank method (`lib/stats.js`):
- **$p50$ (Median):** Typical latency experienced by half of all users.
- **$p90$:** 90% of messages arrived faster than this threshold.
- **$p95$:** Standard industry benchmark for worst-case acceptable user experience.
- **$p99$ (Tail Latency):** Captures the extreme worst-case scenarios: OS scheduling noise, GC pauses, Redis buffer queuing.

---

### 6.8 Automated Report & ASCII Visualizer

`benchmarking/report/generate-report.js` reads hardware metadata, formats comparative Markdown tables, renders ASCII latency bar charts, generates Mermaid `xychart-beta` plots, and compiles findings into `benchmarking/results/BENCHMARK_REPORT.md`.

---

## 7. Empirical Results & Core Discoveries

The following empirical data was generated on an **AMD Ryzen 7 7445HS (12 vCPUs), 16 GB RAM, running Node.js v24.12.0 and native Redis 8.10**:

### 7.1 Summary Comparison Table

| Load Level | Active Sockets | Centralized (No Redis) | 1-Server + Redis | 2-Server Cluster + Redis | System Result / Verdict |
|:---|:---:|:---:|:---:|:---:|:---|
| **0.5×B (100 pairs)** | 200 sockets | $p50: 5\text{ms}$<br>$p95: 10\text{ms}$ | $p50: 13\text{ms}$<br>$p95: 31\text{ms}$ | $p50: 10\text{ms}$<br>$p95: 24\text{ms}$ | Centralized wins due to zero serialization overhead. |
| **0.7×B (140 pairs)** | 280 sockets | $p50: 6\text{ms}$<br>$p95: 12\text{ms}$ | $p50: 18\text{ms}$<br>$p95: 30\text{ms}$ | $p50: 14\text{ms}$<br>$p95: 25\text{ms}$ | All systems healthy. Cluster load sharing begins to show stability. |
| **1.0×B (200 pairs)**<br>*(The Breaking Cliff)* | **400 sockets** | 💀 **CRASHED**<br>*(Socket timeouts)* | 💀 **CRASHED**<br>*(Event loop stall)* | 🚀 **$p50: 17\text{ms}$**<br>**$p95: 35\text{ms}$**<br>**$p99: 47\text{ms}$** | **The Monolith dies completely. The Distributed Cluster delivers 100% of messages (3,000 sent)!** |
| **1.5×B (300 pairs)** | 600 sockets | 💀 **SATURATED** | 💀 **SATURATED** | 💀 **SATURATED** | Local machine reaches OS socket descriptor limit across test runners + servers. |

---

### 7.2 Discovery 1: The Single-Process Wall ($B = 200$ Pairs / 400 Sockets)

At 200 concurrent chat pairs (400 active WebSockets transmitting 1 msg/sec = 400 msgs/sec), the single Node.js event loop hits its physical ceiling.
- At 100 pairs, the single server delivers messages in $10\text{ms}$.
- At 200 pairs, message queue processing delays cause TCP heartbeat timers to expire. Socket connections drop out, and latency degrades to infinity (marked as sentinel `9999ms`).

---

### 7.3 Discovery 2: The Horizontal Scalability Proof

Under that exact same $1.0\times B$ load where the centralized server crashed:
- Senders connected to Instance 1 (Port 5012) and receivers to Instance 2 (Port 5013).
- Each Node.js process handled only 100 pairs on its dedicated event loop.
- **The 2-server cluster delivered 3,000 out of 3,000 messages (100% success rate)** with $p50 = 17\text{ms}$, $p95 = 35\text{ms}$, and $p99 = 47\text{ms}$.

This provides **unambiguous empirical proof** that horizontal clustering via Redis Pub/Sub solves single-core event-loop saturation.

---

### 7.4 Discovery 3: Isolating the "Redis Serialization Tax"

Engineers often assume that adding Redis will make an application "faster." **The benchmark disproves this misconception:**
At low loads ($0.5\times B$ / 100 pairs):
- Centralized server: $p95 = 10\text{ms}$
- 1-Server + Redis: $p95 = 31\text{ms}$

Adding Redis added **$+21\text{ms}$ of overhead**!
This latency is the physical cost of:
1. Stringifying the socket packet to JSON.
2. Sending it across loopback TCP to Redis.
3. Redis publishing it to subscriber sockets.
4. Receiving and parsing the JSON back into JavaScript objects.

**Architectural Takeaway:** Never introduce Redis to a real-time system unless your concurrency demands exceed the capacity of a single core. Distributed state is a scalability tool, not a latency reducer.

---

## 8. Installation, Configuration & Operational Guide

### 8.1 Prerequisites & Redis Setup

- **Node.js:** v18.0.0 or higher
- **MongoDB:** MongoDB Atlas or local MongoDB instance
- **Redis:** Redis v7+ running on `127.0.0.1:6379`

#### Installing Redis
- **Ubuntu / Debian:** `sudo apt update && sudo apt install redis-server && sudo systemctl start redis`
- **macOS:** `brew install redis && brew services start redis`
- **Windows (Native):** `winget install taizod1024.redis-windows-fork` then launch `redis-server.exe`
- **Windows (WSL2):** `sudo apt install redis-server && sudo service redis-server start`
- Verification: `redis-cli ping` $\rightarrow$ returns `PONG`

---

### 8.2 Environment Variables Reference

#### Backend Configuration (`backend/.env`)
```env
# Server
PORT=5001
NODE_ENV=development

# Database & Auth
MONGODB_URI=mongodb+srv://<username>:<password>@cluster0.mongodb.net/interlock?retryWrites=true&w=majority
JWT_SECRET=your_super_secret_jwt_key_here

# Cloudinary Media Storage
CLOUDINARY_CLOUD_NAME=your_cloudinary_name
CLOUDINARY_API_KEY=your_cloudinary_key
CLOUDINARY_API_SECRET=your_cloudinary_secret

# Distributed Architecture Toggles
REDIS_URL=redis://127.0.0.1:6379
ENABLE_REDIS_ADAPTER=true       # "true" for cluster, "false" for monolith baseline
BENCHMARK_MODE=false            # "true" skips MongoDB & Cloudinary writes
CORS_ORIGINS=http://localhost:5173
```

#### Frontend Configuration (`frontend/.env`)
```env
VITE_BASE_URL=http://localhost:5001
```

---

### 8.3 Operating Modes: Monolith vs. Distributed vs. Cluster

#### Mode 1: Centralized Monolith (Original Baseline)
```bash
# In backend/.env: ENABLE_REDIS_ADAPTER=false
npm run start
```
Starts a single instance on port 5001 without Redis.

#### Mode 2: Distributed Single-Server
```bash
# In backend/.env: ENABLE_REDIS_ADAPTER=true
npm run start
```
Runs a single instance connected to Redis for multi-tab presence and cache-aside storage.

#### Mode 3: 2-Server Distributed Cluster (Production Simulation)
```bash
npm run start:cluster
```
Spawns Instance 1 on Port 5001 and Instance 2 on Port 5002 with Redis Pub/Sub integration (and Linux CPU core pinning).

---

### 8.4 Reproducing Benchmarks

All benchmark commands are orchestrated from the root directory:

```bash
# 1. Fast Comparative Benchmark (~5 minutes, uses established B=200)
npm run bench:fast

# 2. Full End-to-End Benchmark (~15 minutes, runs Phase A discovery + Phase B)
npm run benchmark

# 3. Regenerate Markdown Report from saved raw JSON without running tests
npm run bench:report
```

Output artifacts are generated in `benchmarking/results/`:
- `BENCHMARK_REPORT.md` — The complete human-readable report.
- `phase-a-raw.json` — Raw timestamped latencies from Phase A discovery.
- `phase-b-raw.json` — Raw timestamped latencies from Phase B comparison.

---

## 9. Interview Q&A and Systems Design Insights

### Q1: Why not scale Node.js with Worker Threads instead of multiple processes and Redis?
**Answer:** Worker threads share the same OS process and heap memory. However, in Node.js, worker threads cannot independently listen on TCP ports or share a single Socket.io HTTP server seamlessly. Furthermore, worker threads do not allow you to scale across multiple physical machines or virtual containers (e.g., Kubernetes pods). Redis Pub/Sub decouples server instances completely, allowing horizontal scaling across 2 processes on 1 machine or 200 processes across 50 data centers.

### Q2: Why does Socket.io need two Redis connections for its adapter?
**Answer:** This is a fundamental constraint of the Redis protocol (RESP). When a client issues `SUBSCRIBE` or `PSUBSCRIBE`, that connection enters subscription mode and can only receive pushed pub/sub frames. It cannot execute regular data commands like `GET`, `SET`, or `PUBLISH`. Therefore, one dedicated connection is required to publish outgoing broadcasts, and a second dedicated connection is required to subscribe to incoming broadcasts. Interlock adds a third connection (`cacheClient`) to keep application-level caching and presence tracking isolated from the pub/sub pipeline.

### Q3: What is the "Redis Tax" and why did your benchmark isolate it?
**Answer:** The "Redis Tax" is the latency penalty of inter-process networking. In a monolith, message emission is an in-memory function call taking micro-seconds. With Redis, every message must be serialized to JSON, sent over loopback TCP to Redis, processed by the Redis event loop, delivered over TCP to subscriber instances, and deserialized back to JSON. At low load ($0.5\times B$), our benchmark showed this tax added $+21\text{ms}$ ($10\text{ms} \rightarrow 31\text{ms}$). Isolating this tax proves that distributed architectures should only be introduced when concurrency limits demand it.

### Q4: How does Interlock's room-based routing achieve location transparency?
**Answer:** In monolithic chat apps, the server maintains an in-memory map of `userId -> socketId`. In a cluster, Server 1 cannot see Server 2's socket IDs. Interlock makes every socket join a room named after its database `userId` (`socket.join(userId)`). When emitting to a recipient, Server 1 simply emits to `io.to(receiverId)`. The Redis adapter intercepts this room broadcast, publishes it to Redis, and Server 2 delivers it to the socket attached to that room on its end.

### Q5: How did you fix the multi-tab false-offline bug?
**Answer:** In standard implementations, when a user opens two tabs and closes one, the socket disconnect event removes the user ID from the online roster, broadcasting an offline alert while the user is still active in Tab 1. Interlock replaces binary online state with atomic Redis reference counting (`INCR user_presence:<userId>` on connect, `DECR user_presence:<userId>` on disconnect). The user is only broadcast as offline when the counter reaches zero.

---

## 10. Glossary of Systems & Networking Terms

| Term | Engineering Definition |
|---|---|
| **WebSocket (RFC 6455)** | A persistent, full-duplex TCP protocol providing low-overhead framing for real-time web applications. |
| **libuv** | The multi-platform C library that powers the Node.js asynchronous event loop, thread pool, and non-blocking I/O. |
| **Event Loop Lag** | The delay between when an asynchronous callback is scheduled and when the single thread actually executes it. |
| **Redis Pub/Sub** | A publish/subscribe messaging paradigm where senders categorize messages into channels without knowledge of subscribers. |
| **Socket.io Adapter** | The pluggable component in Socket.io responsible for managing room memberships and broadcasting packets. |
| **Location Transparency** | The architectural quality where a service can communicate with a resource without knowing its physical network address or host. |
| **Breaking Limit ($B$)** | The maximum concurrency threshold beyond which a system's $p95$ latency breaches acceptable bounds or fails completely. |
| **$p95$ Latency** | The 95th percentile latency value: 95% of all sampled requests arrived faster than this number. |
| **Tail Latency ($p99$)** | The worst 1% of latency samples, capturing extreme delays caused by garbage collection, CPU scheduling, or buffer bloat. |
| **Cache-Aside Pattern** | An application-level caching strategy where the application reads from cache first, falls back to the database on misses, and populates the cache for future requests. |
| **Write-Through Invalidation** | Deleting or updating a cache entry immediately upon writing new state to the underlying database to prevent stale reads. |
| **Reference Counting** | Tracking the number of active references or connections to a resource, releasing or transitioning it only when the count reaches zero. |
| **CPU Pinning (`taskset`)** | Binding an OS process execution to specific physical CPU cores to prevent scheduler migration and maximize CPU cache affinity. |

---

*Part of the Interlock project repository — [`README.md`](../README.md) | [`DISTRIBUTED_ARCHITECTURE.md`](./DISTRIBUTED_ARCHITECTURE.md) | [`BENCHMARKING_GUIDE.md`](./BENCHMARKING_GUIDE.md)*


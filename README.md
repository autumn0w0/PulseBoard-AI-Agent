# Project Setup Guide

This guide will help you set up the development environment for this project.

---

## Prerequisites

Before you begin, ensure you have the following installed:

- **Python 3.12.x** - [Download Python](https://www.python.org/downloads/)
- **Docker & Docker Compose** - [Download Docker](https://www.docker.com/products/docker-desktop)
- **MongoDB Compass** (optional, for database GUI) - [Download Compass](https://www.mongodb.com/products/compass)

---

## Getting Started

Follow these steps to set up your development environment:

### 1. Create a Virtual Environment

```bash
python -m venv venv
```

Activate the virtual environment:

**Windows:**
```bash
venv\Scripts\activate
```

**macOS/Linux:**
```bash
source venv/bin/activate
```

### 2. Install Python Dependencies

Navigate to the backend directory and install requirements:

```bash
cd backend
pip install -r requirements.txt
```

### 3. Create your `.env`

```bash
cp env.example .env
```

### 4. Start the infrastructure (MongoDB, Weaviate, Redis)

All services live in one Docker Compose project called **pulseboard**, so they show up grouped together in Docker Desktop.

From the repo root:

```bash
docker compose up -d
docker compose ps
```

You should see:

| Container | Host port |
|---|---|
| `pulseboard-mongo` | 27020 |
| `pulseboard-weaviate` | 8090 (HTTP), 50060 (gRPC) |
| `pulseboard-redis` | 6390 |

Ports and Mongo credentials are read from `.env` (`MONGODB_PORT`, `WEAVIATE_PORT`, `WEAVIATE_GRPC_PORT`, `REDIS_PORT`, `MONGODB_USERNAME`, `MONGODB_PASSWORD`), so the backend and the containers always agree.

Stop everything with `docker compose down` (data is kept in volumes; add `-v` to wipe it).

### 5. Connect to MongoDB

Open MongoDB Compass and connect using this connection string:

```
mongodb://admin:pulsebord@localhost:27020/datatodashboard?authSource=admin&authMechanism=SCRAM-SHA-256
```

---

## Troubleshooting

### MongoDB Authentication Failed

If you see an "Authentication Failed" error in MongoDB Compass, follow these steps:

#### Step 1: Connect via mongosh

Open a new terminal and connect using the MongoDB shell:

```bash
mongosh "mongodb://admin:pulsebord@localhost:27020/admin"
```

#### Step 2: Create Admin User (if needed)

If the `admin` user doesn't exist, create it:

```javascript
use admin
db.createUser({
  user: "admin",
  pwd: "pulsebord",
  roles: [ { role: "root", db: "admin" } ]
})
```

#### Step 3: Reconnect via Compass

Now try connecting again with MongoDB Compass using the connection string:

```
mongodb://admin:pulsebord@localhost:27020/datatodashboard?authSource=admin&authMechanism=SCRAM-SHA-256
```

---

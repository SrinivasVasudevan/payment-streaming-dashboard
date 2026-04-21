# Real-Time Payment Streaming Dashboard

Slop project to test the tech. 

## Tech Stack

- Streaming: Apache Kafka
- Processing: Apache Spark (Structured Streaming)
- Storage: Redis
- API: Node.js, Express, Apollo GraphQL
- Frontend: React + Apollo Client
- Infra: Terraform
- Orchestration: Docker / Docker Compose

---

## Project Structure

payment-streaming-dashboard/
│
├── graphql/
├── infra/
├── producer/
├── spark/
├── scripts/
└── README.md

---

## Setup & Run (Local)

1. Clone the repo
git clone https://github.com/your-username/payment-streaming-dashboard.git
cd payment-streaming-dashboard

2. Start infrastructure
docker-compose up -d

3. Create Kafka topic
docker exec -it kafka kafka-topics.sh --create --topic payments --bootstrap-server localhost:9092

4. Run producer
cd producer
npm install
node producer.js

5. Run Spark job
cd spark
spark-submit streaming_job.py

6. Start GraphQL API
cd api
npm install
npm run dev

7. Start dashboard
cd dashboard
npm install
npm start

---

## GraphQL Schema

type DashboardStats {
  totalVolume: Float!
  totalCount: Int!
  approvedCount: Int!
  declinedCount: Int!
  suspiciousCount: Int!
}

type UserTotal {
  userId: String!
  total: Float!
}

type Query {
  stats: DashboardStats!
  topUsers(limit: Int!): [UserTotal!]!
}

type Subscription {
  statsUpdated: DashboardStats!
}

---

## Data Flow

1. Producer generates events  
2. Kafka ingests events  
3. Spark processes + aggregates  
4. Redis stores results  
5. GraphQL serves data  
6. Dashboard visualizes updates  

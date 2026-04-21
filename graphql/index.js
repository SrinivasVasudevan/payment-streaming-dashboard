import express from "express";
import cors from "cors";
import http from "http";
import Redis from "ioredis";
import { ApolloServer } from "@apollo/server";
import { expressMiddleware } from "@as-integrations/express5";
import { makeExecutableSchema } from "@graphql-tools/schema";
import { PubSub } from "graphql-subscriptions";
import { WebSocketServer } from "ws";
import { useServer } from "graphql-ws/lib/use/ws";

const PORT = process.env.PORT || 4000;
const REDIS_HOST = process.env.REDIS_HOST || "localhost";
const REDIS_PORT = Number(process.env.REDIS_PORT || 6379);

const redis = new Redis({ host: REDIS_HOST, port: REDIS_PORT });
const redisSub = new Redis({ host: REDIS_HOST, port: REDIS_PORT });
const pubsub = new PubSub();

const typeDefs = `#graphql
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

  type MerchantTotal {
    merchant: String!
    total: Float!
  }

  type Transaction {
    paymentId: String!
    userId: String!
    merchant: String!
    amount: Float!
    currency: String!
    status: String!
    country: String!
    paymentMethod: String!
    eventTime: String!
    isSuspicious: Boolean!
  }

  type Query {
    stats: DashboardStats!
    topUsers(limit: Int = 10): [UserTotal!]!
    topMerchants(limit: Int = 10): [MerchantTotal!]!
    recentTransactions(limit: Int = 20): [Transaction!]!
  }

  type Subscription {
    statsUpdated: DashboardStats!
  }
`;

async function getStats() {
  const stats = await redis.hgetall("payment_stats");
  return {
    totalVolume: Number(stats.total_volume || 0),
    totalCount: Number(stats.total_count || 0),
    approvedCount: Number(stats.approved_count || 0),
    declinedCount: Number(stats.declined_count || 0),
    suspiciousCount: Number(stats.suspicious_count || 0)
  };
}

const resolvers = {
    Query: {
      stats: async () => getStats(),
  
      topUsers: async (_, { limit }) => {
        const rows = await redis.zrevrange("user_totals", 0, limit - 1, "WITHSCORES");
        const results = [];
        for (let i = 0; i < rows.length; i += 2) {
          results.push({ userId: rows[i], total: Number(rows[i + 1]) });
        }
        return results;
      },
  
      topMerchants: async (_, { limit }) => {
        const rows = await redis.zrevrange("merchant_totals", 0, limit - 1, "WITHSCORES");
        const results = [];
        for (let i = 0; i < rows.length; i += 2) {
          results.push({ merchant: rows[i], total: Number(rows[i + 1]) });
        }
        return results;
      },
  
      recentTransactions: async (_, { limit }) => {
        const rows = await redis.lrange("recent_transactions", 0, limit - 1);
        return rows.map((row) => {
          const tx = JSON.parse(row);
          return {
            paymentId: tx.payment_id,
            userId: tx.user_id,
            merchant: tx.merchant,
            amount: Number(tx.amount),
            currency: tx.currency,
            status: tx.status,
            country: tx.country,
            paymentMethod: tx.payment_method,
            eventTime: tx.event_time,
            isSuspicious: Boolean(tx.is_suspicious)
          };
        });
      }
    },
  
    Subscription: {
      statsUpdated: {
        subscribe: () => pubsub.asyncIterableIterator(["PAYMENT_STATS_UPDATED"])
      }
    }
  };
  
  await redisSub.subscribe("dashboard_updates");
  redisSub.on("message", async (channel) => {
    if (channel === "dashboard_updates") {
      const stats = await getStats();
      await pubsub.publish("PAYMENT_STATS_UPDATED", {
        statsUpdated: stats
      });
    }
  });

const schema = makeExecutableSchema({ typeDefs, resolvers });

// await redisSub.subscribe("dashboard_updates");
// redisSub.on("message", async (channel) => {
//   if (channel === "dashboard_updates") {
//     const stats = await getStats();
//     await pubsub.publish("PAYMENT_STATS_UPDATED", {
//       statsUpdated: stats
//     });
//   }
// });

const app = express();
app.use(cors());
app.use(express.json());
app.use(express.static("public"));

const httpServer = http.createServer(app);

const wsServer = new WebSocketServer({
  server: httpServer,
  path: "/graphql"
});

useServer({ schema }, wsServer);

const apolloServer = new ApolloServer({ schema });
await apolloServer.start();

app.use("/graphql", expressMiddleware(apolloServer));

httpServer.listen(PORT, () => {
  console.log(`GraphQL API: http://localhost:${PORT}/graphql`);
  console.log(`Dashboard:   http://localhost:${PORT}`);
});
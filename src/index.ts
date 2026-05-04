import cors from "@elysiajs/cors";
import { Elysia } from "elysia";
import { Kafka, Partitioners } from "kafkajs";

/* -----------------------------
   Kafka setup
------------------------------*/
export const kafka = new Kafka({
  clientId: Bun.env.KAFKA_CLIENT_ID!,
  brokers: [Bun.env.KAFKA_BROKER!],
  ssl: Bun.env.KAFKA_SSL === "true",
  sasl: {
    mechanism: Bun.env.KAFKA_MECHANISM as any,
    username: Bun.env.KAFKA_USERNAME!,
    password: Bun.env.KAFKA_PASSWORD!,
  },
});

const producer = kafka.producer({
  createPartitioner: Partitioners.LegacyPartitioner,
});

const consumer = kafka.consumer({
  groupId: "ui-group",
  sessionTimeout: 60000,
  heartbeatInterval: 20000,
});

/* -----------------------------
   Web server
------------------------------*/
const app = new Elysia()
  .use(
    cors({
      origin: "http://localhost:5173", // 👈 tu frontend
      methods: ["GET", "POST", "OPTIONS"],
      allowedHeaders: ["Content-Type"],
    })
  )
  .ws("/ws", {
    message(ws, msg) {
      // opcional bidireccional
    },
  })
  .post("/send", async ({ body }) => {
    await producer.send({
      topic: "demo-topic",
      messages: [
        {
          value: JSON.stringify(body),
        },
      ],
    });

    return { ok: true };
  })
  .listen(3000);

console.log("Server running on http://localhost:3000");

/* -----------------------------
   WebSocket broadcast (safe)
------------------------------*/
function broadcast(msg: unknown) {
  const clients = app.server?.publishers?.["/ws"] ?? [];

  for (const client of clients) {
    try {
      client.send(JSON.stringify(msg));
    } catch {
      // evita crash por clientes muertos
    }
  }
}

/* -----------------------------
   Kafka worker (isolated loop)
------------------------------*/
const startKafka = async () => {
  await producer.connect();
  await consumer.connect();

  await consumer.subscribe({
    topic: "demo-topic",
    fromBeginning: false, // ❗ importante para evitar replay
  });

  await consumer.run({
    eachMessage: async (response) => {
      const { message } = response;
      console.log('consumer',response);
      const raw = message.value?.toString();

      // desacopla del event loop principal
      queueMicrotask(() => {
        try {
          broadcast({
            time: Date.now(),
            data: JSON.parse(raw || "{}"),
          });
        } catch {
          // evita romper consumer por JSON inválido
        }
      });
    },
  });
};

/* -----------------------------
   Boot non-blocking
------------------------------*/
void startKafka();
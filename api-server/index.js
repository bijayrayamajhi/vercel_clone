require("dotenv").config();
const express = require("express");
const { generateSlug } = require("random-word-slugs");
const { ECSClient, RunTaskCommand } = require("@aws-sdk/client-ecs");
const { Server } = require("socket.io");
const Redis = require("ioredis");
const { z } = require("zod");
const { PrismaClient } = require("@prisma/client");
const { createClient } = require("@clickhouse/client");
const { Kafka } = require("kafkajs");
const { v4: uuidv4 } = require("uuid");
const fs = require("fs");
const path = require("path");

const app = express();
app.use(express.json());
const PORT = process.env.PORT || 9000;

const prisma = new PrismaClient({});

const io = new Server({
  cors: {
    origin: "*",
  },
});

// ClickHouse config (ALL secrets moved to env)
const client = createClient({
  host: process.env.CLICKHOUSE_HOST,
  username: process.env.CLICKHOUSE_USERNAME,
  password: process.env.CLICKHOUSE_PASSWORD,
  database: process.env.CLICKHOUSE_DATABASE,
});

// Kafka config — secrets removed
const kafka = new Kafka({
  clientId: "api-server",
  brokers: [process.env.KAFKA_BROKER],
  ssl: {
    // optional: only load CA if enabled
    ca: process.env.KAFKA_SSL_CA
      ? [fs.readFileSync(path.join(__dirname, process.env.KAFKA_SSL_CA), "utf-8")]
      : undefined,
  },
  sasl: process.env.KAFKA_USERNAME
    ? {
        username: process.env.KAFKA_USERNAME,
        password: process.env.KAFKA_PASSWORD,
        mechanism: "plain",
      }
    : undefined,
});

io.on("connection", (socket) => {
  socket.on("subscribe", (channel) => {
    socket.join(channel);
    socket.emit("message", `socket subscribed to channel ${channel}`);
  });
});

const consumer = kafka.consumer({ groupId: "api-server-logs-consumer" });

io.listen(9001, () => console.log("Socket server started at 9001"));

// AWS ECS (credentials from env)
const ecsClient = new ECSClient({
  region: process.env.AWS_REGION,
  credentials: {
    accessKeyId: process.env.AWS_KEY,
    secretAccessKey: process.env.AWS_SECRET,
  },
});

// ECS config
const config = {
  CLUSTER: process.env.AWS_ECS_CLUSTER,
  TASKDEFINATION: process.env.AWS_ECS_TASKDEF,
};

app.post("/project", async (req, res) => {
  const schema = z.object({
    name: z.string(),
    gitURL: z.string(),
  });

  const safe = schema.safeParse(req.body);
  if (!safe.success) return res.status(400).json({ error: safe.error });

  const { name, gitURL } = safe.data;

  const project = await prisma.project.create({
    data: {
      name,
      gitURL,
      subDomain: generateSlug(),
    },
  });
  return res.status(200).json({ status: "success", data: { project } });
});

app.post("/deploy", async (req, res) => {
  const { projectId } = req.body;
  const project = await prisma.project.findUnique({ where: { id: projectId } });

  if (!project) return res.status(404).json({ error: "project not found" });

  const deployment = await prisma.deployement.create({
    data: {
      project: { connect: { id: projectId } },
      status: "QUEUED",
    },
  });

  const command = new RunTaskCommand({
    cluster: config.CLUSTER,
    taskDefinition: config.TASKDEFINATION,
    launchType: "FARGATE",
    count: 1,
    networkConfiguration: {
      awsvpcConfiguration: {
        assignPublicIp: "ENABLED",
        subnets: process.env.ECS_SUBNETS?.split(",") || [],
        securityGroups: process.env.ECS_SECURITY_GROUPS?.split(",") || [],
      },
    },
    overrides: {
      containerOverrides: [
        {
          name: "builder-image3",
          environment: [
            { name: "GIT_REPOSITORY_URL", value: project.gitURL },
            { name: "PROJECT_ID", value: projectId },
            { name: "DEPLOYMENT_ID", value: deployment.id },
          ],
        },
      ],
    },
  });

  await ecsClient.send(command);
  return res.json({
    status: "queued",
    data: { deploymentId: deployment.id },
  });
});

// Fetch logs
app.get("/logs/:id", async (req, res) => {
  const id = req.params.id;
  const logs = await client.query({
    query: `SELECT event_id, deployment_id, log, timestamp 
            FROM log_events 
            WHERE deployment_id = {deployment_id:String}`,
    query_params: { deployment_id: id },
    format: "JSONEachRow",
  });

  const rawLogs = await logs.json();
  return res.json({ logs: rawLogs });
});

const initKafkaConsumer = async () => {
  await consumer.connect();
  await consumer.subscribe({ topics: ["container-logs"] });

  await consumer.run({
    autoCommit: false,
    eachBatch: async ({ batch, heartbeat, resolveOffset, commitOffsetsIfNecessary }) => {
      for (const message of batch.messages) {
        const data = JSON.parse(message.value.toString());
        const { DEPLOYMENT_ID, log } = data;

        try {
          const { query_id } = await client.insert({
            table: "log_events",
            values: [{ event_id: uuidv4(), deployment_id: DEPLOYMENT_ID, log }],
            format: "JSONEachRow",
          });

          console.log(query_id);
          resolveOffset(message.offset);
          await commitOffsetsIfNecessary(message.offset);
          await heartbeat();
        } catch (e) {
          console.log(e);
        }
      }
    },
  });
};

initKafkaConsumer();

app.listen(PORT, () => {
  console.log(`API server running on port ${PORT}`);
});

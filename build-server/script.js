require("dotenv").config();
const { exec } = require("child_process");
const path = require("path");
const fs = require("fs");
const { S3Client, PutObjectCommand } = require("@aws-sdk/client-s3");
const mime = require("mime-types");
const { Kafka } = require("kafkajs");

// AWS S3 Client (secrets from env)
const s3Client = new S3Client({
  region: process.env.AWS_REGION,
  credentials: {
    accessKeyId: process.env.AWS_KEY,
    secretAccessKey: process.env.AWS_SECRET,
  },
});

// Project variables from ECS container env
const PROJECT_ID = process.env.PROJECT_ID;
const DEPLOYMENT_ID = process.env.DEPLOYMENT_ID;

// Kafka client (fully env driven)
const kafka = new Kafka({
  clientId: `docker-build-server-${DEPLOYMENT_ID}`,
  brokers: process.env.KAFKA_BROKERS?.split(",") || [],
  ssl: process.env.KAFKA_SSL_CA
    ? {
        ca: [fs.readFileSync(path.join(__dirname, process.env.KAFKA_SSL_CA), "utf-8")],
      }
    : undefined,
  sasl:
    process.env.KAFKA_USERNAME && process.env.KAFKA_PASSWORD
      ? {
          username: process.env.KAFKA_USERNAME,
          password: process.env.KAFKA_PASSWORD,
          mechanism: "plain",
        }
      : undefined,
});

const producer = kafka.producer();

// Log publisher to Kafka
const publishLog = async (log) => {
  await producer.send({
    topic: process.env.KAFKA_TOPIC || "container-logs",
    messages: [
      {
        key: "log",
        value: JSON.stringify({
          PROJECT_ID,
          DEPLOYMENT_ID,
          log,
        }),
      },
    ],
  });
};

async function init() {
  await producer.connect();
  console.log("executing script.js");
  await publishLog("Build Started...");

  const outDirPath = path.join(__dirname, "output");
  const p = exec(`cd ${outDirPath} && npm install && npm run build`);

  p.stdout.on("data", async (data) => {
    const msg = data.toString();
    console.log(msg);
    await publishLog(msg);
  });

  p.on("error", async (err) => {
    console.error("Error during build:", err);
    await publishLog(`Error: ${err.message}`);
  });

  p.on("close", async () => {
    console.log("Build complete!");
    await publishLog("Build completed");

    const distFolderPath = path.join(__dirname, "output", "dist");
    const distFolderContents = fs.readdirSync(distFolderPath, { recursive: true });

    await publishLog("Uploading to s3 started");

    for (const file of distFolderContents) {
      const filePath = path.join(distFolderPath, file);

      if (fs.lstatSync(filePath).isDirectory()) continue;

      console.log("uploading...", filePath);
      await publishLog(`uploading ${file}`);

      const command = new PutObjectCommand({
        Bucket: process.env.S3_BUCKET,
        Key: `__outputs/${PROJECT_ID}/${file}`,
        Body: fs.createReadStream(filePath),
        ContentType: mime.lookup(filePath) || "application/octet-stream",
      });

      await s3Client.send(command);

      console.log("uploaded:", filePath);
      await publishLog(`uploaded ${file}`);
    }

    console.log("Done...");
    await publishLog("Done...");
    process.exit(0);
  });
}

init();

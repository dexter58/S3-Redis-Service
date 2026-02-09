const AWS = require("aws-sdk");
const S3 = new AWS.S3();
const Redis = require("ioredis");
const csv = require("csv-parser");

/**
 * ======================================
 * Redis client (TLS REQUIRED)
 * ======================================
 */
const redis = new Redis({
  host: process.env.REDIS_HOST, // PRIMARY endpoint
  port: 6379,
  tls: {},                      // REQUIRED (encryption in transit enabled)
  connectTimeout: 10000,
  commandTimeout: 10000,
  maxRetriesPerRequest: 1,
});

redis.on("connect", () => console.log("[REDIS] Connected"));
redis.on("ready", () => console.log("[REDIS] Ready"));
redis.on("error", (err) => console.error("[REDIS] Error:", err));

/**
 * ======================================
 * Lambda 1: S3 → CSV → Redis
 * ======================================
 */
module.exports.processCsv = async (event) => {
  console.log("[processCsv] Event received");

  for (const record of event.Records) {
    const bucket = record.s3.bucket.name;
    const key = decodeURIComponent(record.s3.object.key.replace(/\+/g, " "));

    console.log(`[processCsv] Processing s3://${bucket}/${key}`);

    const stream = S3.getObject({ Bucket: bucket, Key: key }).createReadStream();

    await new Promise((resolve, reject) => {
      const pipeline = redis.pipeline();
      let rowCount = 0;

      stream
        .pipe(csv())
        .on("data", (row) => {
          const origin = row["Origin"]?.trim().toUpperCase();
          const destination = row["Destination"]?.trim().toUpperCase();

          if (!origin || !destination) return;

          /**
           * Build emissions object
           */
          const emissions = {
            rail: {
              firstClass: row["First Class Rail emissions per passenger"] || "0",
              standardClass: row["Standard Class Rail emissions per passenger"] || "0",
            },
            car: {
              petrolDiesel: row["Petrol/diesel Car emissions per passenger"] || "0",
              plugInHybrid: row["Plug-in hybrid Car emissions per passenger"] || "0",
              batteryElectric: row["Battery electric Car emissions per passenger"] || "0",
            },
            air: row["Air Emissions per passenger"] || "0",
          };

          const redisKey = `route:${origin}:${destination}`;

          pipeline.set(redisKey, JSON.stringify(emissions));
          rowCount++;
        })
        .on("end", async () => {
          await pipeline.exec();
          console.log(`[processCsv] Routes written: ${rowCount}`);
          resolve();
        })
        .on("error", reject);
    });
  }

  return {
    statusCode: 200,
    body: "CSV processed successfully",
  };
};

/**
 * ======================================
 * Lambda 2: API → Redis → Response
 * ======================================
 */
module.exports.getData = async (event) => {
  console.log("[getData] Event:", JSON.stringify(event));

  // Redis health check
  await redis.ping();

  const params = event.queryStringParameters || {};
  const origin = params.origin?.trim().toUpperCase();
  const destination = params.destination?.trim().toUpperCase();

  if (!origin || !destination) {
    return {
      statusCode: 400,
      body: JSON.stringify({
        message: "origin and destination required",
      }),
    };
  }

  const redisKey = `route:${origin}:${destination}`;
  console.log("[getData] Redis key:", redisKey);

  const raw = await redis.get(redisKey);

  if (!raw) {
    return {
      statusCode: 404,
      body: JSON.stringify({ message: "Route not found" }),
    };
  }

  const emissions = JSON.parse(raw);

  return {
    statusCode: 200,
    body: JSON.stringify({
      origin,
      destination,
      emissions,
    }),
  };
};

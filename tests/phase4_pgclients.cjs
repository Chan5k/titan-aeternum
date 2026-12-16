"use strict";

const fs = require("node:fs");
const config = {
  host: "127.0.0.1",
  port: Number(process.env.LAB_PORT),
  user: "titan",
  database: "titan",
  password: process.env.LAB_PW,
  connectionTimeoutMillis: 10000,
  ssl: { ca: fs.readFileSync(process.env.LAB_CERT), rejectUnauthorized: true },
};
async function run() {
  if (process.argv[2].startsWith("prisma")) {
    const { PrismaPg } = require("@prisma/adapter-pg");
    const { PrismaClient } = require("@prisma/client");
    const db = new PrismaClient({ adapter: new PrismaPg(config) });
    try {
      const row = process.argv[2] === "prisma-raw"
        ? (await db.$queryRaw`SELECT label FROM inventory WHERE id = ${1n}`)[0]
        : await db.inventory.findUniqueOrThrow({ where: { id: 1n } });
      console.log(row.label);
    } finally { await db.$disconnect(); }
    return;
  }
  const { Client } = require("pg");
  const db = new Client(config);
  await db.connect();
  try {
    await db.query("BEGIN");
    await db.query("UPDATE inventory SET label=$1 WHERE id=$2", ["discard", 1]);
    const read = () => db.query({ name: "stock", text: "SELECT label FROM inventory WHERE id=$1", values: [1] });
    if ((await read()).rows[0].label !== "discard") throw Error("missing read-your-write");
    await db.query("ROLLBACK");
    console.log((await read()).rows[0].label);
  } finally { await db.end(); }
}
run().catch(e => { console.error(e.message); process.exitCode = 1; });

# 🧩 Apache Kafka — Local Setup with Node.js & Docker

This guide helps you set up **Apache Kafka** locally using **Docker** and interact with it using **Node.js (KafkaJS)**.

---

## ⚙️ Prerequisites

Make sure the following tools are installed:

- **Node.js:** [Download Node.js](https://nodejs.org/en)
- **Docker:** [Download Docker](https://www.docker.com)
- **VS Code:** [Download VSCode](https://code.visualstudio.com)

---

## 🐳 Docker Setup

### 1. Start Zookeeper
Zookeeper must be running before Kafka.  
Expose port **2181**:

```bash
docker run -p 2181:2181 zookeeper
```

### 2. Find Your Private IP
Kafka needs to know where Zookeeper is running.  
Run the following command to get your private IP:

```bash
ipconfig | findstr /i "IPv4"
```

### 3. Start Kafka Broker
Run the Kafka container and expose port **9092**.  
Replace `<PRIVATE_IP>` with your actual private IP.

```bash
docker run -p 9092:9092 ^
-e KAFKA_BROKER_ID=1 ^
-e KAFKA_ZOOKEEPER_CONNECT=<PRIVATE_IP>:2181 ^
-e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://<PRIVATE_IP>:9092 ^
-e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 ^
confluentinc/cp-kafka:7.4.0
```

#### Example
```bash
docker run -p 9092:9092 ^
-e KAFKA_BROKER_ID=1 ^
-e KAFKA_ZOOKEEPER_CONNECT=172.20.10.3:2181 ^
-e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://172.20.10.3:9092 ^
-e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 ^
confluentinc/cp-kafka:7.4.0
```

---

## 💻 Node.js Setup

### 1. Initialize the Project
```bash
npm init -y
```

### 2. Install Dependencies
```bash
npm install kafkajs
npm install readline
```

---

## 📁 Project Structure

```
kafka-demo/
├── admin.js
├── client.js
├── consumer.js
├── producer.js
└── package.json
```

---

## 🧠 Code Explanation

### **client.js**
Create a Kafka client.

```js
const { Kafka } = require("kafkajs");

exports.kafka = new Kafka({
  clientId: "my-app",
  brokers: ["<PRIVATE_IP>:9092"],
});
```

---

### **admin.js**
Create a Kafka topic named `rider-updates`.

```js
const { kafka } = require("./client");

async function init() {
  const admin = kafka.admin();
  console.log("Admin connecting...");
  await admin.connect();
  console.log("Admin connection success.");

  console.log("Creating topic [rider-updates]...");
  await admin.createTopics({
    topics: [{ topic: "rider-updates", numPartitions: 2 }],
  });
  console.log("Topic created successfully [rider-updates].");

  console.log("Disconnecting admin...");
  await admin.disconnect();
}

init();
```

---

### **producer.js**
Send messages to Kafka based on CLI input.

```js
const { kafka } = require("./client");
const readline = require("readline");

const rl = readline.createInterface({
  input: process.stdin,
  output: process.stdout,
});

async function init() {
  const producer = kafka.producer();

  console.log("Connecting producer...");
  await producer.connect();
  console.log("Producer connected successfully.");

  rl.setPrompt("> ");
  rl.prompt();

  rl.on("line", async (line) => {
    const [riderName, location] = line.split(" ");
    await producer.send({
      topic: "rider-updates",
      messages: [
        {
          partition: location.toLowerCase() === "north" ? 0 : 1,
          key: "location-update",
          value: JSON.stringify({ name: riderName, location }),
        },
      ],
    });
  }).on("close", async () => {
    await producer.disconnect();
  });
}

init();
```

---

### **consumer.js**
Consume messages from the topic using a group name.

```js
const { kafka } = require("./client");
const group = process.argv[2];

async function init() {
  const consumer = kafka.consumer({ groupId: group });
  await consumer.connect();

  await consumer.subscribe({ topics: ["rider-updates"], fromBeginning: true });

  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      console.log(`${group}: [${topic}] PART:${partition}:`, message.value.toString());
    },
  });
}

init();
```

---

## 🚀 Running the Project

### 1. Run Multiple Consumers
Each consumer must have a unique **group name**.

```bash
node consumer.js a
node consumer.js b
```

### 2. Run the Producer
```bash
node producer.js
```

### 3. Send Sample Messages
```bash
> tony south
> tony north
```

---

## 🧾 Output Example

**Consumer A**
```
a: [rider-updates]: PART:1: {"name":"tony","location":"south"}
```

**Consumer B**
```
b: [rider-updates]: PART:0: {"name":"tony","location":"north"}
```

---

## ✅ Summary

You’ve successfully:
- Set up Kafka and Zookeeper using Docker
- Created a Node.js app using **KafkaJS**
- Produced and consumed Kafka messages across groups and partitions

---

**Author:** *Govind Garge*  
**Tech Stack:** Node.js • KafkaJS • Docker

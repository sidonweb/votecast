import 'dotenv/config'
import { PrismaPg } from '@prisma/adapter-pg'
import { PrismaClient } from '@prisma/client'

const adapter = new PrismaPg({ connectionString: process.env.DATABASE_URL! })
const prisma = new PrismaClient({ adapter })

async function main() {
  console.log("🌱 Seeding database...");

  // Clean slate
  await prisma.vote.deleteMany();
  await prisma.option.deleteMany();
  await prisma.poll.deleteMany();

  // Poll 1
  await prisma.poll.create({
    data: {
      question: "What is your favourite programming language?",
      options: {
        create: [
          { text: "TypeScript" },
          { text: "Python" },
          { text: "Rust" },
          { text: "Go" },
        ],
      },
    },
  });

  // Poll 2
  await prisma.poll.create({
    data: {
      question: "Which database do you reach for first?",
      options: {
        create: [
          { text: "PostgreSQL" },
          { text: "MongoDB" },
          { text: "MySQL" },
          { text: "SQLite" },
        ],
      },
    },
  });

  // Poll 3
  await prisma.poll.create({
    data: {
      question: "Best message queue for production?",
      options: {
        create: [
          { text: "Kafka" },
          { text: "RabbitMQ" },
          { text: "Redis Streams" },
          { text: "SQS" },
        ],
      },
    },
  });

  console.log("✅ Seed complete");
}

main()
  .catch((e) => {
    console.error(e);
    process.exit(1);
  })
  .finally(async () => {
    await prisma.$disconnect();
  });

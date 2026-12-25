# NestJS-এ CQRS + Kafka: ধাপে ধাপে Event-Driven Product Service

> একটি ছোট Product Service বানিয়ে শেখা: **write** আর **read** আলাদা করা হয় কীভাবে, আর Kafka দিয়ে দুই পাশ sync থাকে কীভাবে।

## সূচিপত্র

1. [মূল ধারণা](#১-মূল-ধারণা)
2. [Data Flow](#২-data-flow)
3. [Project Setup](#৩-project-setup)
4. [Kafka চালু করা](#৪-kafka-চালু-করা)
5. [Folder Structure](#৫-folder-structure)
6. [Code](#৬-code)
7. [Run ও Test](#৭-run-ও-test)
8. [অতিরিক্ত: PATCH দিয়ে Update](#৮-অতিরিক্ত-patch-দিয়ে-update)
9. [সাধারণ সমস্যা](#৯-সাধারণ-সমস্যা)

---

## ১. মূল ধারণা

**CQRS** (Command Query Responsibility Segregation) মানে data পরিবর্তন করা আর data পড়ার দায়িত্ব আলাদা রাখা।

| অংশ | কাজ | এই project-এ |
|---|---|---|
| **Command** | data পরিবর্তনের নির্দেশ | `CreateProductCommand` |
| **Command Handler** | নির্দেশটি কার্যকর করে | `CreateProductHandler` |
| **Query** | data চাওয়ার অনুরোধ | `GetProductsQuery` |
| **Query Handler** | data ফেরত দেয় | `GetProductsHandler` |
| **Event** | "কিছু একটা ঘটেছে" সেই খবর | `product_created` |
| **Consumer** | খবর শুনে Read DB update করে | `ProductConsumer` |

**Kafka** এখানে বার্তাবাহক: write অংশ event পাঠায়, read অংশ সেটা গ্রহণ করে।

---

## ২. Data Flow

```text
POST /products
   │
   ▼
Controller ──► CommandBus ──► CreateProductHandler ──► writeDb
   │
   │  emit('product_created')
   ▼
 Kafka
   │
   ▼
ProductConsumer ──► readDb
                      ▲
GET /products ──► Controller ──► QueryBus ──► GetProductsHandler
```

> **Eventual consistency:** `readDb` update হয় Kafka হয়ে, তাই `POST`-এর ঠিক পরের `GET`-এ নতুন data আসতে সামান্য দেরি হতে পারে।

---

## ৩. Project Setup

```bash
npx create-nx-workspace@latest cqrs-kafka-nestjs
cd cqrs-kafka-nestjs
npm i -D @nx/nest
npx nx g @nx/nest:app product-service
npm i @nestjs/cqrs @nestjs/microservices kafkajs
```

---

## ৪. Kafka চালু করা

Project folder থেকে Ubuntu (WSL)-তে ঢুকে compose file খুলুন:

```bash
wsl -d Ubuntu
nano docker-compose.yml
```

নিচের অংশটি paste করুন। তারপর `Ctrl+S` (save) এবং `Ctrl+X` (বের হওয়া) চাপুন।

```yaml
services:
  kafka:
    image: apache/kafka:3.9.0
    container_name: kafka
    ports:
      - "9092:9092"
    environment:
      KAFKA_NODE_ID: 1
      KAFKA_PROCESS_ROLES: broker,controller
      KAFKA_LISTENERS: PLAINTEXT://:9092,CONTROLLER://:9093
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@localhost:9093
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      CLUSTER_ID: MkU3OEVBNTcwNTJENDM2Qk
```

| Setting | অর্থ |
|---|---|
| `KAFKA_PROCESS_ROLES` | একই node broker ও controller দুটোই (KRaft mode, তাই ZooKeeper লাগে না) |
| `KAFKA_LISTENERS` | Kafka কোন port-এ শোনে |
| `KAFKA_ADVERTISED_LISTENERS` | client কোন address দিয়ে যুক্ত হবে |
| `KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR` | broker একটাই, তাই `1` |

```bash
docker compose up -d
docker compose ps      # container চলছে কিনা দেখুন
code .
```

---

## ৫. Folder Structure

```text
product-service/src/
├── main.ts
└── app/
    ├── app.module.ts
    ├── product.controller.ts
    ├── product.consumer.ts
    ├── product.store.ts
    ├── commands/
    │   ├── create-product.command.ts
    │   └── create-product.handler.ts
    └── queries/
        ├── get-products.queries.ts
        └── get-products.handler.ts
```

---

## ৬. Code

### ৬.১ Store: `product.store.ts`

দুটি আলাদা array দিয়ে দুটি আলাদা database বোঝানো হয়েছে।

```ts
export interface Product {
  id: number;
  name: string;
}

export const writeDb: Product[] = [];
export const readDb: Product[] = [];
```

### ৬.২ Command: `commands/create-product.command.ts`

```ts
export class CreateProductCommand {
  constructor(public readonly name: string) {}
}
```

### ৬.৩ Command Handler: `commands/create-product.handler.ts`

```ts
import { CommandHandler, ICommandHandler } from '@nestjs/cqrs';
import { CreateProductCommand } from './create-product.command';
import { writeDb } from '../product.store';

@CommandHandler(CreateProductCommand)
export class CreateProductHandler implements ICommandHandler<CreateProductCommand> {
  async execute(command: CreateProductCommand) {
    const product = { id: Date.now(), name: command.name };
    writeDb.push(product);
    return product;
  }
}
```

### ৬.৪ Query: `queries/get-products.queries.ts`

```ts
export class GetProductsQuery {
  constructor(public readonly filter?: Record<string, unknown>) {}
}
```

### ৬.৫ Query Handler: `queries/get-products.handler.ts`

```ts
import { IQueryHandler, QueryHandler } from '@nestjs/cqrs';
import { GetProductsQuery } from './get-products.queries';
import { readDb } from '../product.store';

@QueryHandler(GetProductsQuery)
export class GetProductsHandler implements IQueryHandler<GetProductsQuery> {
  async execute() {
    return readDb;
  }
}
```

### ৬.৬ Consumer: `product.consumer.ts`

```ts
import { Controller } from '@nestjs/common';
import { EventPattern, Payload } from '@nestjs/microservices';
import { Product, readDb } from './product.store';

@Controller()
export class ProductConsumer {
  @EventPattern('product_created')
  handleProductCreated(@Payload() data: Product) {
    readDb.push(data);
    console.log('Read Model Updated!');
  }
}
```

### ৬.৭ Controller: `product.controller.ts`

```ts
import { Body, Controller, Get, Inject, Post } from '@nestjs/common';
import { CommandBus, QueryBus } from '@nestjs/cqrs';
import { ClientKafka } from '@nestjs/microservices';
import { CreateProductCommand } from './commands/create-product.command';
import { GetProductsQuery } from './queries/get-products.queries';

@Controller('products')
export class ProductController {
  constructor(
    private readonly commandBus: CommandBus,
    private readonly queryBus: QueryBus,
    @Inject('KAFKA_SERVICE')
    private readonly kafkaClient: ClientKafka,
  ) {}

  @Post()
  async create(@Body() body: { name: string }) {
    const product = await this.commandBus.execute(
      new CreateProductCommand(body.name),
    );
    this.kafkaClient.emit('product_created', product);
    return { message: 'Command Executed!', product };
  }

  @Get()
  async getProducts() {
    return this.queryBus.execute(new GetProductsQuery());
  }
}
```

### ৬.৮ Module: `app.module.ts`

```ts
import { Module } from '@nestjs/common';
import { CqrsModule } from '@nestjs/cqrs';
import { ClientsModule, Transport } from '@nestjs/microservices';
import { ProductController } from './product.controller';
import { ProductConsumer } from './product.consumer';
import { CreateProductHandler } from './commands/create-product.handler';
import { GetProductsHandler } from './queries/get-products.handler';

@Module({
  imports: [
    CqrsModule,
    ClientsModule.register([
      {
        name: 'KAFKA_SERVICE',
        transport: Transport.KAFKA,
        options: {
          client: { clientId: 'cqrs-client', brokers: ['localhost:9092'] },
          consumer: { groupId: 'cqrs-group' },
        },
      },
    ]),
  ],
  controllers: [ProductController, ProductConsumer],
  providers: [CreateProductHandler, GetProductsHandler],
})
export class AppModule {}
```

### ৬.৯ Entry Point: `main.ts`

একই app এখানে HTTP server এবং Kafka consumer দুটোই (hybrid application)।

```ts
import { NestFactory } from '@nestjs/core';
import { Transport } from '@nestjs/microservices';
import { AppModule } from './app/app.module';

async function bootstrap() {
  const app = await NestFactory.create(AppModule);

  app.connectMicroservice({
    transport: Transport.KAFKA,
    options: {
      client: { clientId: 'cqrs-consumer', brokers: ['localhost:9092'] },
      consumer: { groupId: 'cqrs-group' },
    },
  });

  await app.startAllMicroservices();
  await app.listen(3000);
}

bootstrap();
```

---

## ৭. Run ও Test

```bash
npx nx serve product-service
```

| Method | URL | Body |
|---|---|---|
| `POST` | `http://localhost:3000/products` | `{ "name": "Laptop" }` |
| `GET` | `http://localhost:3000/products` | নেই |

> Nx-এর generated `main.ts`-এ `api` global prefix থাকে। উপরের `main.ts` দিয়ে replace করলে prefix থাকবে না।

**POST-এর ফলাফল**

<img width="1552" height="752" alt="POST request" src="https://github.com/user-attachments/assets/2d808ace-121c-4fd3-9ab6-8cc08ff3b122" />

**GET-এর ফলাফল**

<img width="1554" height="752" alt="GET request" src="https://github.com/user-attachments/assets/129f2db2-e214-4699-bb55-7cefc53950a2" />

---

## ৮. অতিরিক্ত: PATCH দিয়ে Update

`@Patch()` route না থাকলে `Cannot PATCH /products` (404) আসে। Update যোগ করতে:

**`commands/update-product.command.ts`**

```ts
export class UpdateProductCommand {
  constructor(
    public readonly id: number,
    public readonly name: string,
  ) {}
}
```

**`commands/update-product.handler.ts`**

```ts
import { NotFoundException } from '@nestjs/common';
import { CommandHandler, ICommandHandler } from '@nestjs/cqrs';
import { UpdateProductCommand } from './update-product.command';
import { writeDb } from '../product.store';

@CommandHandler(UpdateProductCommand)
export class UpdateProductHandler implements ICommandHandler<UpdateProductCommand> {
  async execute({ id, name }: UpdateProductCommand) {
    const product = writeDb.find((p) => p.id === id);
    if (!product) throw new NotFoundException(`Product ${id} not found`);
    product.name = name;
    return product;
  }
}
```

**`product.controller.ts`-এ যোগ করুন** (`Patch`, `Param`, `ParseIntPipe`, `UpdateProductCommand` import করুন)

```ts
@Patch(':id')
async update(
  @Param('id', ParseIntPipe) id: number,
  @Body() body: { name: string },
) {
  const product = await this.commandBus.execute(
    new UpdateProductCommand(id, body.name),
  );
  this.kafkaClient.emit('product_updated', product);
  return { message: 'Product updated!', product };
}
```

**`product.consumer.ts`-এ যোগ করুন**

```ts
@EventPattern('product_updated')
handleProductUpdated(@Payload() data: Product) {
  const index = readDb.findIndex((p) => p.id === data.id);
  if (index !== -1) readDb[index] = data;
}
```

শেষে `app.module.ts`-এর `providers`-এ `UpdateProductHandler` যোগ করুন। Request পাঠাতে হবে `PATCH /products/<id>` ঠিকানায়।

---

## ৯. সাধারণ সমস্যা

| সমস্যা | কী দেখবেন |
|---|---|
| Kafka connection error | `docker compose ps` দিয়ে container চলছে কিনা |
| `Cannot PATCH /products` | `@Patch(':id')` আছে কিনা, URL-এ `id` দিয়েছেন কিনা |
| Restart-এর পর data নেই | স্বাভাবিক, store in-memory array |
| Unknown topic error | topic auto-create বন্ধ থাকলে manually বানান |

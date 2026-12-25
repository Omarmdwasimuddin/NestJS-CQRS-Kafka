## CQRS + Kafka

#### Create Project
```bash
npx create-nx-workspace@latest cqrs-kafka-nestjs
```
```bash
cd cqrs-kafka-nestjs
```
```bash
npm i -D @nx/nest
```
```bash
npx nx g @nx/nest:app product-service
```
```bash
npm i @nestjs/cqrs @nestjs/microservices kafkajs
```
```bash
wsl -d Ubuntu
```
```bash
nano docker-compose.yml
```
```ts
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
> code ta powershell e paste kore daw ar Ctrl+s and Ctrl+x chapo

```bash
docker compose up -d
```
```bash
code .
```
---

#### File-folder banaw---> product-service/src/app/commands/create-product.command.ts
#### File-folder banaw---> product-service/src/app/commands/create-product.handler.ts
#### File-folder banaw---> product-service/src/app/queries/create-products.handler.ts
#### File-folder banaw---> product-service/src/app/queries/create-products.queries.ts
#### File banaw---> product-service/src/app/product.consumer.ts
#### File banaw---> product-service/src/app/product.controller.ts
#### File banaw---> product-service/src/app/product.store.ts

#### `product.store.ts`
```ts
export const writeDb = [];
export const readDb = [];
```

#### `create-product.command.ts`
```ts
export class CreateProductCommand {
    constructor(
        public readonly name: string,
    ) {}
}
```

#### `create-product.handler.ts`
```ts
import { CommandHandler, ICommandHandler } from "@nestjs/cqrs";
import { CreateProductCommand } from "./create-product.command";

import { writeDb } from "../product.store";

@CommandHandler(CreateProductCommand)
export class CreateProductHandler implements ICommandHandler<CreateProductCommand> {
    async execute(command: CreateProductCommand){
        const product = {
            id: Date.now(),
            name: command.name,
        };
        (writeDb).push(product);
        return product;
    }
}
```

#### `get-products.handler.ts`
```ts
import { IQueryHandler, QueryHandler } from "@nestjs/cqrs";

import { GetProductsQuery } from './get-products.queries';

import { readDb } from "../product.store";

@QueryHandler(GetProductsQuery)
export class GetProductsHandler implements IQueryHandler<GetProductsQuery>{
    async execute(){
        return readDb;
    }
}
```

#### `get-products.queries.ts`
```ts
export class GetProductsQuery{
    constructor(public readonly filter?: Record<string, unknown>){}
}
```

#### `product.consumer.ts`
```ts
import { Controller } from "@nestjs/common";

import { EventPattern, Payload } from "@nestjs/microservices";

import { readDb } from "./product.store";

@Controller()
export class ProductConsumer{
    @EventPattern('product_created')
    handleProductCreated(@Payload() data: any) {
        readDb.push(data);

        console.log('Read Model Updated!')
    }
}
```

#### `product.controller.ts`
```ts
import { Body, Controller, Get, Post, Inject } from "@nestjs/common";
import { CommandBus, QueryBus } from "@nestjs/cqrs";
import { ClientKafka } from "@nestjs/microservices";
import { CreateProductCommand } from "./commands/create-product.command";
import { GetProductsQuery } from "./queries/get-products.queries";

@Controller('products')
export class ProductController{
    constructor(
        private readonly commandBus: CommandBus,
        private readonly queryBus: QueryBus,

        @Inject('KAFKA_SERVICE')
        private readonly kafkaClient: ClientKafka
    ){}

    @Post()
    async create(@Body() body: any){
        const product = await this.commandBus.execute(new CreateProductCommand(body.name));

        this.kafkaClient.emit(
            'product_created',
            product
        );

        return {
            message: "Command Executed!",
            product
        }
    }

    @Get()
    async getProducts(){
        return this.queryBus.execute(
            new GetProductsQuery()
        )
    }
}
```


#### `app.module.ts`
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
          client: {
            clientId: 'cqrs-client',
            brokers: ['localhost:9092']
          },
          consumer: {
            groupId: 'cqrs-group'
          }
        }
      }
    ])
  ],
  controllers: [ProductController, ProductConsumer],
  providers: [CreateProductHandler, GetProductsHandler],
})
export class AppModule {}
```


#### `main.ts`
```ts
import { NestFactory } from '@nestjs/core';
import { AppModule } from './app/app.module';
import { Transport } from '@nestjs/microservices';

async function bootstrap() {
  const app = await NestFactory.create(AppModule);
  app.connectMicroservice({
    transport: Transport.KAFKA,
    options: {
          client: {
            clientId: 'cqrs-consumer',
            brokers: ['localhost:9092']
          },
          consumer: {
            groupId: 'cqrs-group'
          }}
  })
  await app.startAllMicroservices();
  app.listen(3000);
}

bootstrap();
```

#### project run 
```bash
npx nx serve product-service
```
> for POST method
<img width="1552" height="752" alt="image" src="https://github.com/user-attachments/assets/2d808ace-121c-4fd3-9ab6-8cc08ff3b122" />

> for GET method
<img width="1554" height="752" alt="image" src="https://github.com/user-attachments/assets/129f2db2-e214-4699-bb55-7cefc53950a2" />


---

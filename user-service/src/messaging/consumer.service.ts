import { Injectable, Logger, OnModuleInit } from '@nestjs/common';
import { RabbitConnection } from './rabbit.connection';
import { DataSource } from 'typeorm';
import { Inbox } from '../inbox/inbox.entity';

@Injectable()
export class ConsumerService implements OnModuleInit {
  private readonly logger = new Logger(ConsumerService.name);

  constructor(
    private readonly rabbit: RabbitConnection,
    private readonly dataSource: DataSource,
  ) {}

  async onModuleInit() {
    await this.consume();
  }

  async consume() {
    const channel = await this.rabbit.connect(process.env.RABBITMQ_URL);

    channel.prefetch(10);

    await channel.assertExchange('orders.fanout', 'fanout', { durable: true });
    await channel.assertExchange('orders.dlx', 'fanout', { durable: true });

    await channel.assertQueue('orders.dead', { durable: true });
    await channel.bindQueue('orders.dead', 'orders.dlx', '');

    await channel.assertQueue('orders.retry', {
      durable: true,
      arguments: {
        'x-message-ttl': 10000,
        'x-dead-letter-exchange': 'orders.fanout',
      },
    });

    const q = await channel.assertQueue('orders.queue', { durable: true });
    await channel.bindQueue(q.queue, 'orders.fanout', '');

    const inboxRepo = this.dataSource.getRepository(Inbox);

    this.logger.log('Consumer started...');

    channel.consume(q.queue, async (msg) => {
      if (!msg) return;

      let payload: any;

      try {
        payload = JSON.parse(msg.content.toString());
      } catch {
        channel.ack(msg);
        return;
      }

      const eventId = payload?.id;
      if (!eventId) {
        channel.ack(msg);
        return;
      }

      const retryCount = (msg.properties.headers?.['x-retry-count'] ||
        0) as number;

      try {
        const existing = await inboxRepo.findOne({ where: { eventId } });

        if (existing?.status === 'PROCESSED') {
          channel.ack(msg);
          return;
        }

        if (!existing) {
          await inboxRepo.save(
            inboxRepo.create({
              eventId,
              message: payload,
              status: 'PENDING',
            }),
          );
        }

        await inboxRepo.update({ eventId }, { status: 'PROCESSED' });

        channel.ack(msg);
      } catch {
        const nextRetry = retryCount + 1;

        if (nextRetry >= 5) {
          await inboxRepo.update({ eventId }, { status: 'FAILED' });

          channel.publish('orders.dlx', '', msg.content, { persistent: true });

          channel.ack(msg);
          return;
        }

        channel.sendToQueue('orders.retry', msg.content, {
          persistent: true,
          headers: { 'x-retry-count': nextRetry },
        });

        channel.ack(msg);
      }
    });
  }
}

// Always error .

// import { Injectable, Logger, OnModuleInit } from '@nestjs/common';
// import { RabbitConnection } from './rabbit.connection';
// import { DataSource } from 'typeorm';
// import { Inbox } from '../inbox/inbox.entity';

// @Injectable()
// export class ConsumerService implements OnModuleInit {
//   private readonly logger = new Logger(ConsumerService.name);

//   constructor(
//     private readonly rabbit: RabbitConnection,
//     private readonly dataSource: DataSource,
//   ) {}

//   async onModuleInit() {
//     await this.consume();
//   }

//   async consume() {
//     const channel = await this.rabbit.connect(process.env.RABBITMQ_URL);

//     channel.prefetch(10);

//     await channel.assertExchange('orders.fanout', 'fanout', { durable: true });
//     await channel.assertExchange('orders.dlx', 'fanout', { durable: true });

//     await channel.assertQueue('orders.dead', {
//       durable: true,
//       arguments: {
//         'x-message-ttl': 100000,
//       },
//     });
//     await channel.bindQueue('orders.dead', 'orders.dlx', '');

//     await channel.assertQueue('orders.retry', {
//       durable: true,
//       arguments: {
//         'x-message-ttl': 10000,
//         'x-dead-letter-exchange': 'orders.fanout',
//       },
//     });

//     const q = await channel.assertQueue('orders.queue', { durable: true });
//     await channel.bindQueue(q.queue, 'orders.fanout', '');

//     const inboxRepo = this.dataSource.getRepository(Inbox);

//     this.logger.log('Consumer started...');

//     channel.consume(q.queue, async (msg) => {
//       if (!msg) return;

//       let payload: any;

//       try {
//         payload = JSON.parse(msg.content.toString());
//       } catch {
//         channel.ack(msg);
//         return;
//       }

//       const eventId = payload?.id;
//       if (!eventId) {
//         channel.ack(msg);
//         return;
//       }

//       const retryCount = (msg.properties.headers?.['x-retry-count'] ||
//         0) as number;

//       try {
//         const existing = await inboxRepo.findOne({ where: { eventId } });

//         if (existing?.status === 'PROCESSED') {
//           channel.ack(msg);
//           return;
//         }

//         if (!existing) {
//           await inboxRepo.save(
//             inboxRepo.create({
//               eventId,
//               message: payload,
//               status: 'PENDING',
//             }),
//           );
//         }

//         if (process.env.FORCE_CONSUMER_ERROR === 'true') {
//           throw new Error('Forced test failure');
//         }
//         await inboxRepo.update({ eventId }, { status: 'PROCESSED' });

//         channel.ack(msg);
//       } catch {
//         const nextRetry = retryCount + 1;

//         if (nextRetry >= 5) {
//           await inboxRepo.update({ eventId }, { status: 'FAILED' });

//           channel.publish('orders.dlx', '', msg.content, { persistent: true });

//           channel.ack(msg);
//           return;
//         }

//         channel.sendToQueue('orders.retry', msg.content, {
//           persistent: true,
//           headers: { 'x-retry-count': nextRetry },
//         });

//         channel.ack(msg);
//       }
//     });
//   }
// }

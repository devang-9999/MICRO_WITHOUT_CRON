import { Injectable, Logger } from '@nestjs/common';
import { OutboxService } from '../services/outbox.service';
import { PublisherService } from '../messaging/publisher.service';

@Injectable()
export class DispatchService {
  private readonly logger = new Logger(DispatchService.name);

  constructor(
    private readonly outbox: OutboxService,
    private readonly publisher: PublisherService,
  ) {}

  async dispatchMessages() {
    this.logger.log('Checking outbox...');

    const messages = await this.outbox.getPendingMsg();

    if (!messages.length) {
      this.logger.log('No pending messages');
      return;
    }

    for (const msg of messages) {
      try {
        await this.publisher.publish(msg);
        await this.outbox.markDispatched(msg.id);
        this.logger.log(`Dispatched ${msg.id}`);
      } catch (err) {
        this.logger.error(`Publish failed for ${msg.id}`, err);
        await this.outbox.markFailed(msg.id);
      }
    }

    this.logger.log('Dispatch finished');
  }
}

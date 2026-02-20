import { Module } from '@nestjs/common';
import { TypeOrmModule } from '@nestjs/typeorm';
import { dataSourceOptions } from '../data-source';

import { DispatchService } from './dispatch.service';
import { MessagingModule } from '../messaging/messaging.module';
import { OutboxService } from '../services/outbox.service';

@Module({
  imports: [TypeOrmModule.forRoot(dataSourceOptions), MessagingModule],
  providers: [DispatchService, OutboxService],
})
export class DispatchModule {}

import { NestFactory } from '@nestjs/core';
import { DispatchModule } from '../dispatch/dispatch.module';
import { DispatchService } from '../dispatch/dispatch.service';
import { DataSource } from 'typeorm';

async function bootstrap() {
  const app = await NestFactory.createApplicationContext(DispatchModule);

  const dataSource = app.get(DataSource);
  if (!dataSource.isInitialized) {
    await dataSource.initialize();
  }

  console.log('Database connected');

  const dispatcher = app.get(DispatchService);
  await dispatcher.dispatchMessages();

  console.log('Dispatch completed');

  await app.close();
}

bootstrap();

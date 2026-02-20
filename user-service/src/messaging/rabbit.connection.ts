/* eslint-disable @typescript-eslint/no-unused-vars */
import * as amqp from 'amqplib';

export class RabbitConnection {
  private connection: amqp.Connection;
  private channel: amqp.Channel;
  private connecting = false;

  async connect(url: string): Promise<amqp.Channel> {
    if (this.channel) return this.channel;
    if (this.connecting) return;

    this.connecting = true;

    try {
      this.connection = await amqp.connect(url);

      this.connection.on('close', () => {
        console.log('RabbitMQ closed. Reconnecting...');
        this.channel = null;
        this.connection = null;
        setTimeout(() => this.connect(url), 2000);
      });

      this.connection.on('error', (err) => {
        console.log('RabbitMQ error', err.message);
      });

      this.channel = await this.connection.createChannel();

      console.log('RabbitMQ connected');
      return this.channel;
    } catch (err) {
      console.log('RabbitMQ connect failed. Retrying...');
      this.connecting = false;
      setTimeout(() => this.connect(url), 2000);
    } finally {
      this.connecting = false;
    }
  }
}

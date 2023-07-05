import { Module } from '@nestjs/common';
import { MongooseModule } from '@nestjs/mongoose';
import { MailService } from 'src/mail/mail.service';
import { LogsController } from './logs.controller';
import { LogsService } from './logs.service';
import { LogsSchema } from './schemas/logs.schemas';

@Module({
  controllers: [LogsController],
  providers: [LogsService, MailService],
  imports: [
    MongooseModule.forFeature([{ name: 'assets', schema: LogsSchema }]),
  ],
})
export class LogsModule {}

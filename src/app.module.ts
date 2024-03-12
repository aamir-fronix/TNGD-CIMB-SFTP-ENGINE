/* eslint-disable @typescript-eslint/no-var-requires */
import { Module } from '@nestjs/common';

import { AppController } from './app.controller';
import { AppService } from './app.service';
import path from 'path';
import { MongooseModule } from '@nestjs/mongoose';
import { LogsModule } from './logs/logs.module';
import { CertsModule } from './certs/certs.module';

import * as winston from 'winston';

import 'winston-daily-rotate-file';
import { WinstonModule } from 'nest-winston';
import { CertsService } from './certs/certs.service';
import { CertsSchema } from './certs/schemas/certs.schemas';
import { ConfigModule, ConfigService } from '@nestjs/config';
import { LogsService } from './logs/logs.service';
import { LogsSchema } from './logs/schemas/logs.schemas';
import { MailModule } from './mail/mail.module';
import { ScheduleModule } from '@nestjs/schedule';
import { BullModule } from '@nestjs/bull';
import { TNGDInputFileProcessor } from './processors/tngd-input-file.processor';
import { TNGDResponseFileProcessor } from './processors/cimb-h2h-response-file.processor';


const fs = require('fs');

@Module({
  imports: [
    BullModule.forRoot({
      // limiter: {
      //   max: 1,
      //   duration: 20000
      // },
      
      redis: {
        host: 'localhost',
        port: 6379,
      },
      // limiter: {
      //   max: 1,      // Max number of jobs processed
      //   duration: 10000, // per duration in milliseconds
      //   bounceBack: false // When jobs get rate limited, they stay in the waiting queue and are not moved to the delayed queue
      // },
      // defaultJobOptions:{
      //   delay:10000,
      //   lifo:true
      // },
      
      // settings:{
      //   lockDuration: 300000,
      //   lockRenewTime:150000
      // }
    }),
    BullModule.registerQueueAsync({
      name: 'process-tngd-h2h-input-file-que',
      
    },
    {
      name: 'process-tngd-h2h-response-file-que'
    }
    ),
    ScheduleModule.forRoot(),
    MongooseModule.forFeature([{ name: 'assets', schema: LogsSchema }]),
    ConfigModule.forRoot({
      isGlobal: true,
      envFilePath: `${process.cwd()}/.env.${process.env.NODE_ENV}`,
    }),
    MongooseModule.forFeature([{ name: 'certs', schema: CertsSchema }]),
    WinstonModule.forRoot({
      transports: [
        new winston.transports.DailyRotateFile({
          filename:
            `${process.cwd()}/` + 'logs/app-logs/error/error-%DATE%.log',
          datePattern: 'YYYY-MM-DD-HH',
          zippedArchive: false,
          maxSize: '20m',
          maxFiles: '14d',
          level: 'error',
          format: winston.format.combine(
            winston.format.timestamp({ format: 'MMM-DD-YYYY HH:mm:ss' }),
            winston.format.align(),
            winston.format.printf(
              (error) =>
                `${error.level}: ${[error.timestamp]}: ${error.message}`,
            ),
          ),
        }),
        new winston.transports.DailyRotateFile({
          filename: `${process.cwd()}/` + 'logs/app-logs/warn/warn-%DATE%.log',
          datePattern: 'YYYY-MM-DD-HH',
          zippedArchive: false,
          maxSize: '20m',
          maxFiles: '14d',
          level: 'warn',
          format: winston.format.combine(
            winston.format.timestamp({ format: 'MMM-DD-YYYY HH:mm:ss' }),
            winston.format.align(),
            winston.format.printf(
              (warn) => `${warn.level}: ${[warn.timestamp]}: ${warn.message}`,
            ),
          ),
        }),
        new winston.transports.DailyRotateFile({
          filename: `${process.cwd()}/` + 'logs/app-logs/info/info-%DATE%.log',
          datePattern: 'YYYY-MM-DD-HH',
          zippedArchive: false,
          maxSize: '20m',
          maxFiles: '14d',
          level: 'info',
          format: winston.format.combine(
            winston.format.timestamp({ format: 'MMM-DD-YYYY HH:mm:ss' }),
            winston.format.align(),
            winston.format.printf(
              (info) => `${info.level}: ${[info.timestamp]}: ${info.message}`,
            ),
          ),
        }),
        new winston.transports.DailyRotateFile({
          filename: `${process.cwd()}/` + 'logs/app-logs/info/info-%DATE%.log',
          datePattern: 'YYYY-MM-DD-HH',
          zippedArchive: false,
          maxSize: '20m',
          maxFiles: '14d',
          level: 'debug',
          format: winston.format.combine(
            winston.format.timestamp({ format: 'MMM-DD-YYYY HH:mm:ss' }),
            winston.format.align(),
            winston.format.printf(
              (debug) =>
                `${debug.level}: ${[debug.timestamp]}: ${debug.message}`,
            ),
          ),
        }),

        new winston.transports.Http({
          level: 'info',
          format: winston.format.json(),
        }),
      ],
    }),
    MongooseModule.forRoot('mongodb://127.0.0.1:27017/tngd-cimb'),
    
    LogsModule,
    CertsModule,
    MailModule,

    
  ],
  controllers: [AppController],
  providers: [
    AppService,
    CertsService,
    ConfigService,
    LogsService,
    TNGDInputFileProcessor,
    TNGDResponseFileProcessor,

  ],
})
export class AppModule {}




// import { Module } from '@nestjs/common';
// import { AppController } from './app.controller';
// import { AppService } from './app.service';

// @Module({
//   imports: [],
//   controllers: [AppController],
//   providers: [AppService],
// })
// export class AppModule {}

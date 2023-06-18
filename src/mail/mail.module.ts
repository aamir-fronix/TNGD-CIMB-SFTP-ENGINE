import { MailerModule } from '@nestjs-modules/mailer';
import { HandlebarsAdapter } from '@nestjs-modules/mailer/dist/adapters/handlebars.adapter';
import { Module } from '@nestjs/common';
import { MailService } from './mail.service';
import { join } from 'path';

@Module({
  imports: [
    MailerModule.forRootAsync({
      useFactory: () => ({
        transport: {
          // host: config.get('MAIL_HOST'),
          // secure: false,
          // service: 'gmail',
          // // auth: {
          // //   user: config.get('MAIL_USER'),
          // //   pass: config.get('MAIL_PASSWORD'),
          // // },
          // auth: {
          //   user: 'utmb.supporrt@gmail.com',
          //   // pass: 'ornboohrfylvsrwu',
          //   pass: 'hftnlgxiywvdrpad',
          // },
          host: 'smtp.office365.com', // Office 365 server
          port: 587, // secure SMTP
          secure: false, // false for TLS - as a boolean not string - but the default is false so just remove this completely
          auth: {
            user: 'noreply@universal-trustee.com',
            pass: 'wS5oPUWxZ_',
          },
          tls: {
            ciphers: 'SSLv3',
          },
        },
        defaults: {
          // from: `"No Reply" <${config.get('MAIL_FROM')}>`,
          from: 'noreply@universal-trustee.com',
        },
        template: {
          dir: join(__dirname, './templates'),
          adapter: new HandlebarsAdapter(),
          options: {
            strict: true,
          },
        },
      }),
      // inject: [ConfigService],
    }),
  ],
  providers: [MailService],
  exports: [MailService],
})
export class MailModule {}

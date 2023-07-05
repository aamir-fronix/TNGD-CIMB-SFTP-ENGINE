import { Body, Controller, Post } from '@nestjs/common';
import { LogsService } from './logs.service';

@Controller('assets')
export class LogsController {
  constructor(private readonly logsService: LogsService) {

    
  }

  // @Post('sendMail')
  // async sendMail(@Body() body) {
  //   console.log('sendMail called :');

  //   return this.logsService.sendEmailNotificationToTNG(
  //     body.subject,
  //     body.fileName,
  //     body.uploadedDate,
  //     body.downloadedDate,
  //   );
  // }

  // @Post('testSendMail')
  // async testSendMail(@Body() body) {
  //   console.log('sendMail called :');

  //   return this.logsService.updateDownloadStatusLog(
  //     'DNW000005253520230208006.pgp',
  //     'DNW000005253520230208006RCVD.xml.pgp',
  //     'RCVD',
  //   );
  // }
}

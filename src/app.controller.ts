import {
  Body,
  Controller,
  Get,
  Post,
  UnauthorizedException,
} from '@nestjs/common';import { AppService } from './app.service';
import { CertsService } from './certs/certs.service';

@Controller()
export class AppController {
  constructor(private readonly appService: AppService,
        private certsService: CertsService,
) {



  //this.appService.start_TNGD_CIMB_INBOUND_Watcher('/Users/rangaswamy/workspace/kritya-projects/UTMB/TNGD-CIMB/test/TNGD_CIMB/TNGD_CIMB_IN/');
  //this.appService.decrypt_TNGD_CIMB_INBOUND('/Users/rangaswamy/workspace/kritya-projects/UTMB/TNGD-CIMB/test/TNGD_CIMB/TNGD_CIMB_IN/','tngd_test.txt.pgp', 'test.pgp');
  this.appService.start_CIMB_TNGD_H2H_RESPONSE_Watcher('/Users/rangaswamy/workspace/kritya-projects/UTMB/TNGD-CIMB/test/TNGD_CIMB/CIMB-TNGD-H2H-RESPONSE/');
}

  @Post('/createCert')
  async createCert(@Body() body) {
    return await this.certsService.createCert(body);
  }

  @Post('/getCert')
  async getCert(@Body() body) {
    return await this.certsService.getCertByName(body.cert_name);
  }

  @Post('/updateCert')
  async updateCert(@Body() body) {
    return await this.certsService.updateCert(body.cert_name, body.cert);
  }

  
}

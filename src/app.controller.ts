import {
  Body,
  Controller,
  Get,
  Post,
  UnauthorizedException,
} from '@nestjs/common';import { AppService } from './app.service';
import { CertsService } from './certs/certs.service';
import { ConfigService } from '@nestjs/config';

@Controller()
export class AppController {
  constructor(private readonly appService: AppService,
        private certsService: CertsService,
        private readonly configService: ConfigService,

) {


  

//let result = it.next();

  // let it = this.appService.generateFileSequenceNumber(1, 1000, 3);

console.log(this.configService.get<string>('TNGD_CIMB_IN'));


  this.appService.start_TNGD_CIMB_INBOUND_Watcher(this.configService.get<string>('TNGD_CIMB_IN'));
  this.appService.start_CIMB_TNGD_H2H_RESPONSE_Watcher(this.configService.get<string>('CIMB-TNGD-H2H-RESPONSE'));
  this.appService.start_TNGD_IN_MODIFIED_Watcher(this.configService.get<string>('TNGD_IN_MODIFIED'));
  //this.appService.encrypt_TNGD_CIMB_INBOUND('H2HAPS3257720220805002.txt', 'H2HAPS3257720220805002.PGP');
  //this.appService.decrypt_TNGD_CIMB_INBOUND('/Users/rangaswamy/workspace/kritya-projects/UTMB/TNGD-CIMB/test/TNGD_CIMB/TNGD_CIMB_IN/','tngd_test.txt.pgp', 'test.pgp');
  // this.appService.modify_TNGD_CIMB_INPUT_file('/Users/rangaswamy/workspace/kritya-projects/UTMB/TNGD-CIMB/test/test.txt', '/Users/rangaswamy/workspace/kritya-projects/UTMB/TNGD-CIMB/test/');
  // this.appService.modify_TNGD_CIMB_INPUT_file('/Users/rangaswamy/workspace/kritya-projects/UTMB/TNGD-CIMB/test/test.txt', '/Users/rangaswamy/workspace/kritya-projects/UTMB/TNGD-CIMB/test/');
  // this.appService.modify_TNGD_CIMB_INPUT_file('/Users/rangaswamy/workspace/kritya-projects/UTMB/TNGD-CIMB/test/test.txt', '/Users/rangaswamy/workspace/kritya-projects/UTMB/TNGD-CIMB/test/');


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

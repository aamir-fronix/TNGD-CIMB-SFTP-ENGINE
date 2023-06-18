import { Inject, Injectable } from '@nestjs/common';
import { InjectModel } from '@nestjs/mongoose';
import { Model } from 'mongoose';
import { WINSTON_MODULE_PROVIDER } from 'nest-winston';
import { Logger } from 'winston';

import moment = require('moment');
import { CertsEntity } from './schemas/certs.schemas';

@Injectable()
export class CertsService {
  constructor(
    @InjectModel('certs')
    private readonly certEntity: Model<CertsEntity>,
    @Inject(WINSTON_MODULE_PROVIDER) private readonly logger: Logger,
  ) {}

  async createCert(formData: any) {
    try {
      console.log('createCert called :', formData);
      const cert = new this.certEntity({
        cert_name: formData.cert_name,

        cert: formData.cert,
        issued_date: moment().format('YYYY-MM-DD HH:mm:ss'),
        updated_date: moment().format('YYYY-MM-DD HH:mm:ss'),
        active: true,
      });
      this.logger.info('created new cert :: CertsService :' + cert);
      console.log('created new cert :: CertsService :' + cert);

      return await cert.save();
    } catch (error) {
      console.log('Error in createCert :: CertsService :' + error);
      this.logger.error('Error in createCert :: CertsService :' + error);
    }
  }

  async getCertByName(cert_name) {
    try {
      console.log('getCert called');
      return await this.certEntity.findOne({
        cert_name: cert_name,
        active: true,
      });
    } catch (error) {
      console.log('Error in getCert :: CertsService');
      this.logger.error('Error in getCert :: CertsService :' + error);
    }
  }

  async updateCert(cert_name, cert) {
    try {
      console.log('getCert called');

      const updatedCert = await this.certEntity.findOneAndUpdate(
        {
          cert_name: cert_name,
          atctive: true,
        },
        {
          cert: cert,
          updated_date: moment().format('YYYY-MM-DD HH:mm:ss'),
        },
      );
      this.logger.info('updated cert :: CertsService :' + updatedCert);
      console.log('updated cert :: CertsService :' + updatedCert);

      return updatedCert;
    } catch (error) {
      console.log('Error in updateCert :: CertsService');
      this.logger.error('Error in updateCert :: CertsService :' + error);
    }
  }
}

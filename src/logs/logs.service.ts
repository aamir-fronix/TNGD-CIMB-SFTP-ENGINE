import { Inject, Injectable } from '@nestjs/common';
import { InjectModel } from '@nestjs/mongoose';
import { Model } from 'mongoose';
import { WINSTON_MODULE_PROVIDER } from 'nest-winston';
import { Logger } from 'winston';

import moment_tz = require('moment-timezone');
import { LogsEntity } from './schemas/logs.schemas';
import { MailService } from 'src/mail/mail.service';

@Injectable()
export class LogsService {
  constructor(
    @InjectModel('assets')
    private readonly logsEntity: Model<LogsEntity>,
    @Inject(WINSTON_MODULE_PROVIDER) private readonly logger: Logger,
    private readonly mailService: MailService,
  ) {}

  async createLog(formData: any) {
    try {
      console.log('createLog called :', formData);
      let moment = moment_tz().tz('Asia/Kuala_Lumpur');

      const cert = new this.logsEntity({
        file_name: formData.file_name,
        from: formData.from,
        original_file_name:formData.original_file_name,
        to: formData.to,
        status: formData.status,
        progress: formData.progress,
        description: formData.description,
        created_date: moment.format('YYYY-MM-DD HH:mm:ss'),
        updated_date: moment.format('YYYY-MM-DD HH:mm:ss'),
        source_path_with_file_name: formData.source_path_with_file_name,
        target_path_with_file_name: formData.target_path_with_file_name,
        active: true,
      });
      this.logger.info('created new createLog :: LogsService :' + cert);
      console.log('created new createLog :: LogsService :' + cert);

      return await cert.save();
    } catch (error) {
      console.log('Error in createLog :: LogsService :' + error);
      this.logger.error('Error in createLog :: LogsService :' + error);
    }
  }

  getYesterdayDate() {
    let today = new Date();
    console.log(today.toDateString()); // prints Mon Apr 27 2020
    let yesterday = new Date(today);
    yesterday.setDate(today.getDate() - 1);
    console.log(yesterday.toDateString()); // prints Tue Apr 28 2020

    let dd = yesterday.getDate();
    let mm = yesterday.getMonth();
    let yyyy = yesterday.getFullYear();
    mm = mm + 1;
    console.log('month : ' + mm + ', year : ' + yyyy);

    let yesterdayDate =
      yyyy + '-' + (mm < 10 ? '0' + mm : mm) + '-' + (dd < 10 ? '0' + dd : dd);
    console.log(yesterdayDate); // prints 28/04/2020

    return yesterdayDate;
  }

  async getLogs(formData: any) {
    try {
      console.log('getLogs called');
      return await this.logsEntity
        .find({
          active: true,
        })
        .sort({ _id: -1 });
    } catch (error) {
      console.log('Error in getLogs :: LogsService');
      this.logger.error('Error in getLogs :: LogsService :' + error);
    }
  }

  async getLastThreedsysLogs() {
    try {
      let fromDate = this.getYesterdayDate() + ' 00:00:00';
      let toDate = this.getYesterdayDate() + ' 23:59:59';
      console.log('getLastThreedsysLogs called');
      return await this.logsEntity
        .find({
          active: true,
          created_date: {
            $gte: fromDate,
            $lte: toDate,
          },
          status: { $ne: 'DOWNLOADED' },
        })
        .sort({ _id: -1 });
    } catch (error) {
      console.log('Error in getLastThreedsysLogs :: LogsService');
      this.logger.error(
        'Error in getLastThreedsysLogs :: LogsService :' + error,
      );
    }
  }

  async updateLog(formData) {
    try {
      console.log('updateLog called');

      const updatedCert = await this.logsEntity.findOneAndUpdate(
        {
          file_name: formData.file_name,
          active: true,
        },
        formData,
      );
      this.logger.info('updated log :: LogsService :' + updatedCert);
      console.log('updated log  :: LogsService :' + updatedCert);

      return updatedCert;
    } catch (error) {
      console.log('Error in updateLog :: LogsService');
      this.logger.error('Error in updateLog :: LogsService :' + error);
    }
  }

  async sendEmailNotificationToTNG(
    subject,
    fileName,
    uploadedDate,
    downloadedDate,
    status = '',
    errorMessage = '',
  ) {
    console.log(
      'sendEmailNotificationToTNG called =================================',
    );
    this.mailService.sendErrorMessage(
      subject,
      fileName,
      uploadedDate,
      downloadedDate,
      status,
      errorMessage,
    );
  }

  async updateDownloadStatusLog(
    originalFileName,
    fileName,
    fileType: string,
    decryptedData = '',
  ) {
    try {
      console.log(
        'updateDownloadStatusLog called==================================',
      );
      console.log('originalFileName : ' + originalFileName);
      console.log('fileName : ' + fileName);
      console.log('fileType : ' + fileType);

      let assets: any;
      let moment = moment_tz().tz('Asia/Kuala_Lumpur');

      if (fileType === 'RCVD') {
        // eslint-disable-next-line prefer-const
        assets = await this.logsEntity.findOneAndUpdate(
          {
            file_name: originalFileName,
            RCVD_file_downloaded: false,
            active: true,
          },
          {
            RCVD_file_name: fileName,
            RCVD_file_downloaded: true,
            RCVD_file_downloaded_date: moment.format('YYYY-MM-DD HH:mm:ss'),
            updated_date: moment.format('YYYY-MM-DD HH:mm:ss'),
            status: 'DOWNLOADED',
            description: 'Downloaded RCVD file from CIMB',
            from: 'CIMB',
            to: 'UTMB',
          },
          {
            returnOriginal: false,
          },
        );
        this.sendEmailNotificationToTNG(
          'Received RCVD File',
          fileName,
          assets.created_date,
          assets.RCVD_file_downloaded_date,
          'Success',
        );
      }

      if (fileType === 'ACSP') {
        // eslint-disable-next-line prefer-const
        assets = await this.logsEntity.findOneAndUpdate(
          {
            file_name: originalFileName,
            ACSP_file_downloaded: false,
            active: true,
          },
          {
            ACSP_file_name: fileName,
            ACSP_file_downloaded: true,
            ACSP_file_downloaded_date: moment.format('YYYY-MM-DD HH:mm:ss'),
            updated_date: moment.format('YYYY-MM-DD HH:mm:ss'),
            status: 'DOWNLOADED',
            description: 'Downloaded ACSP file from CIMB',
            from: 'CIMB',
            to: 'UTMB',
          },
          {
            returnOriginal: false,
          },
        );

        this.sendEmailNotificationToTNG(
          'Received ACSP File',
          fileName,
          assets.created_date,
          assets.ACSP_file_downloaded_date,
          'Success',
        );
      }

      if (fileType === 'RJCT') {
        // eslint-disable-next-line prefer-const
        assets = await this.logsEntity.findOneAndUpdate(
          {
            file_name: originalFileName,
            RJCT_file_downloaded: false,
            active: true,
          },
          {
            RJCT_file_name: fileName,
            RJCT_file_downloaded: true,
            RJCT_file_downloaded_date: moment.format('YYYY-MM-DD HH:mm:ss'),
            updated_date: moment.format('YYYY-MM-DD HH:mm:ss'),
            status: 'DOWNLOADED',
            description: 'Downloaded RJCT file from CIMB',
            from: 'CIMB',
            to: 'UTMB',
          },
          {
            returnOriginal: false,
          },
        );
        this.sendEmailNotificationToTNG(
          'Received RJCT File',
          fileName,
          assets.created_date,
          assets.RJCT_file_downloaded_date,
          'Failed',
          decryptedData,
        );
      }

      if (fileType === 'ACTC') {
        // eslint-disable-next-line prefer-const
        assets = await this.logsEntity.findOneAndUpdate(
          {
            file_name: originalFileName,
            ACTC_file_downloaded: false,
            active: true,
          },
          {
            ACTC_file_name: fileName,
            ACTC_file_downloaded: true,
            ACTC_file_downloaded_date: moment.format('YYYY-MM-DD HH:mm:ss'),
            updated_date: moment.format('YYYY-MM-DD HH:mm:ss'),
            status: 'DOWNLOADED',
            description: 'Downloaded ACTC file from CIMB',
            from: 'CIMB',
            to: 'UTMB',
          },
          {
            returnOriginal: false,
          },
        );

        this.sendEmailNotificationToTNG(
          'Received ACTC File',
          fileName,
          assets.created_date,
          assets.ACTC_file_downloaded_date,
          'Success',
        );
      }

      if (fileType === 'ERR') {
        // eslint-disable-next-line prefer-const
        assets = await this.logsEntity.findOneAndUpdate(
          {
            file_name: originalFileName,
            ERROR_file_downloaded: false,
            active: true,
          },
          {
            ERROR_file_name: fileName,
            ERROR_file_downloaded: true,
            ERROR_file_downloaded_date: moment.format('YYYY-MM-DD HH:mm:ss'),
            updated_date: moment.format('YYYY-MM-DD HH:mm:ss'),
            status: 'DOWNLOADED',
            description: 'Downloaded ERR file from CIMB',
            from: 'CIMB',
            to: 'UTMB',
          },
          {
            returnOriginal: false,
          },
        );

        this.sendEmailNotificationToTNG(
          'Received ERR File',
          fileName,
          assets.created_date,
          assets.ERROR_file_downloaded_date,
          'Failed',
          decryptedData,
        );
      }

      this.logger.info('updated log :: LogsService :' + assets);
      console.log('updated log  :: LogsService :' + assets);

      return assets;
    } catch (error) {
      console.log('Error in updateLog :: LogsService');
      this.logger.error('Error in updateLog :: LogsService :' + error);
    }
  }

  async isItAlreadyDownloaded(fileName) {
    try {
      console.log('isItAlreadyDownloaded called : FileName : ' + fileName);
      let log = await this.logsEntity.findOne({
        original_file_name:fileName,
        active: true,
      });

      console.log('Database log : ' + log);

      if (log) {
        return true;
      }
    } catch (error) {
      console.log('Error in isItAlreadyDownloaded :: LogsService');
      this.logger.error('Error in isItAlreadyDownloaded :: LogsService :' + error);
    }
    return false;
  }

  async isIt_H2H_Response_Downloaded(fileName) {
    try {
      console.log('isIt_H2H_Response_Downloaded called : FileName : ' + fileName);
      let log = await this.logsEntity.findOne({
        H2H_response_file_name:fileName,
        active: true,
      });

      console.log('Database log : ' + log);

      if (log) {
        return true;
      }
    } catch (error) {
      console.log('Error in isIt_H2H_Response_Downloaded :: LogsService');
      this.logger.error('Error in isIt_H2H_Response_Downloaded :: LogsService :' + error);
    }
    return false;
  }


  async isIt_H2H_Error_Response_Downloaded(fileName) {
    try {
      console.log('isIt_H2H_Error_Response_Downloaded called : FileName : ' + fileName);
      let log = await this.logsEntity.findOne({
        ERROR_file_name:fileName,
        active: true,
      });

      console.log('Database log : ' + log);

      if (log) {
        return true;
      }
    } catch (error) {
      console.log('Error in isIt_H2H_Error_Response_Downloaded :: LogsService');
      this.logger.error('Error in isIt_H2H_Error_Response_Downloaded :: LogsService :' + error);
    }
    return false;
  }



  async get_log_with_original_file_name(fileNameWithoutExtension) {
    try {
      console.log('get_log_with_original_file_name called : fileName : ' + fileNameWithoutExtension);
      let log = await this.logsEntity.findOne({
        file_name:fileNameWithoutExtension + '.PGP',
        active: true,
      });

      console.log('Database log : ' + log);

      if (log) {
        return log;
      }
    } catch (error) {
      console.log('Error in isIt_file_uploaded_to_TNGD :: LogsService');
      this.logger.error('Error in isIt_file_uploaded_to_TNGD :: LogsService :' + error);
    }
    return null;
  }


  async get_TNGD_CIMB_log(fileNameWithoutExtension) {
    try {
      console.log('get_TNGD_CIMB_log called : fileName : ' + fileNameWithoutExtension);
      let log = await this.logsEntity.findOne({
        file_name:{'$regex':fileNameWithoutExtension},
        active: true,
      });

      console.log('Database log : ' + log);

      if (log) {
        return log;
      }
    } catch (error) {
      console.log('Error in get_TNGD_CIMB_log :: LogsService');
      this.logger.error('Error in get_TNGD_CIMB_log :: LogsService :' + error);
    }
    return null;
  }


}

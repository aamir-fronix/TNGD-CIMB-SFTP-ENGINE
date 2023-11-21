import { Injectable } from '@nestjs/common';
import { MailerService } from '@nestjs-modules/mailer';

const PROD = false;

@Injectable()
export class MailService {
  constructor(private mailerService: MailerService) {}

  async sendErrorMessage(
    subject,
    fileName,
    uploadedDate,
    downloadedDate,
    status,
    errorMessage,
  ) {
    let hostName = '';
    if (PROD) {
      hostName = 'cimb.universal-trustee.com';
    } else {
      hostName = 'dev.universal-trustee.com';
    }

    try {
      await this.mailerService.sendMail({
        to: 'prince@krityatechnologies.com,rangaswamy@krityatechnologies.com',
        subject: 'Notification : ' + subject,
        template: '../templates/response-file-notification',
        context: {
          fileName: fileName,
          uploadedDate: uploadedDate,
          status: status,
          errorMessage: errorMessage,
          downloadedDate: downloadedDate,
          hostName: hostName,
        },
      });
      
    } catch (error) {

      console.log("Error :: sendErrorMessage "+error)
      
    }

    
  }

  async sendUploadNotification(subject, fileName, uploadedDate, message) {
    let hostName = '';
    if (PROD) {
      hostName = 'cimb.universal-trustee.com';
    } else {
      hostName = 'dev.universal-trustee.com';
    }

    try {
      await this.mailerService.sendMail({
        to: 'prince@krityatechnologies.com,rangaswamy@krityatechnologies.com',
        subject: 'Notification : ' + subject,
        template: '../templates/input-file-notification',
        context: {
          fileName: fileName,
          uploadedDate: uploadedDate,
          message: message,
          hostName: hostName,
        },
      });
      
    } catch (error) {

      console.log("Error :: sendUploadNotification "+error)
      
    }
    
  }

  async sendUploadErrorNotification(subject, fileName, createdDate, message) {
    let hostName = '';
    if (PROD) {
      hostName = 'cimb.universal-trustee.com';
    } else {
      hostName = 'dev.universal-trustee.com';
    }

    try {
      await this.mailerService.sendMail({
        to: 'prince@krityatechnologies.com,rangaswamy@krityatechnologies.com',
        subject: 'Notification : ' + subject,
        template: '../templates/input-file-error-notification',
        context: {
          fileName: fileName,
          createdDate: createdDate,
          message: message,
          hostName: hostName,
        },
      });
      
    } catch (error) {

      console.log("Error :: "+error)
      
    }
    
  }
}

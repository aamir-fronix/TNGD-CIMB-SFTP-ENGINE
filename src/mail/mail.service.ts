import { Injectable } from '@nestjs/common';
import { MailerService } from '@nestjs-modules/mailer';

const PROD = true;
const TEMPLATE_PATH = '/Users/rangaswamy/WORKSPACE/UTMB-PROJECTS/TNGD-CIMB-SFTP-ENGINE/test/TNGD_CIMB/TEMPLATE_PATH';
//const TEMPLATE_PATH = '/var/TNGD_CIMB/TEMPLATE_PATH';// PRODUCTION TEMPLATE PATH

//UNCOMMENT THIS FOR PRODUCTIONS
//const TO_ADDESSES = 'prince@krityatechnologies.com,rangaswamy@krityatechnologies.com';
const TO_ADDESSES = 'rangaswamy@krityatechnologies.com';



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
        to: TO_ADDESSES,
        subject: 'Notification : ' + subject,
        template: TEMPLATE_PATH + '/templates/response-file-notification',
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
        to: TO_ADDESSES,
        subject: 'Notification : ' + subject,
        template: TEMPLATE_PATH + '/templates/input-file-notification',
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
        to: TO_ADDESSES,
        subject: 'Notification : ' + subject,
        template: TEMPLATE_PATH + '/templates/input-file-error-notification',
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

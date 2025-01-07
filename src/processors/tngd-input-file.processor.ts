import { InjectQueue, OnQueueActive, OnQueueCompleted, OnQueueError, OnQueueWaiting, Process, Processor } from '@nestjs/bull';
import { ConfigService } from '@nestjs/config';
import axios from 'axios';
import { Job, Queue } from 'bull';

import { WINSTON_MODULE_PROVIDER } from 'nest-winston';

import moment_tz = require('moment-timezone');
import { CertsService } from 'src/certs/certs.service';
import { LogsService } from 'src/logs/logs.service';
import { MailService } from 'src/mail/mail.service';
import { Inject } from '@nestjs/common';
import { Logger } from 'winston';
import * as readline from 'node:readline';
import https = require('https');





const openpgp = require('openpgp');
const fs = require('fs');

const isProd = true;


const bicLookUp = [
  { id: '08', value: 'ARBKMYKL' },
  { id: '12', value: 'MFBBMYKL' },
  { id: '53', value: 'RJHIMYKL' },
  { id: '32', value: 'PHBMMYKL' },
  { id: '49', value: 'AGOBMYKL' },
  { id: '41', value: 'BMMBMYKL' },
  { id: '45', value: 'BIMBMYKL' },
  { id: '02', value: 'BKRMMYKL' },
  { id: '10', value: 'BSNAMYK1' },
  { id: '07', value: 'BOFAMY2X' },
  { id: '52', value: 'BOTKMYKX' },
  { id: '60', value: 'BNPAMYKL' },
  { id: '35', value: 'CIBBMYKL' },
  { id: '17', value: 'CITIMYKL' },
  { id: '44', value: 'CTBBMYKL' },
  { id: '19', value: 'DEUTMYKL' },
  { id: '23', value: 'EONFMYK1' },
  { id: '24', value: 'HLBBMYKL' },
  { id: '22', value: 'HBMBMYKL' },
  { id: '64', value: 'IIMBMYKL' },
  { id: '59', value: 'ICBKMYKL' },
  { id: '48', value: 'CHASMYKX' },
  { id: '47', value: 'KFHOMYKL' },
  { id: '27', value: 'MBBEMYKL' },
  { id: '73', value: 'MHCBMYKA' },
  { id: '72', value: 'NBADAEAA' },
  { id: '29', value: 'OCBCMYKL' },
  { id: '33', value: 'PBBEMYKL' },
  { id: '18', value: 'RHBBMYKL' },
  { id: '39', value: 'MSMEMYK1' },
  { id: '14', value: 'SCBLMYKX' },
  { id: '51', value: 'SMBCMYKL' },
  { id: '46', value: 'RBSSGBKA' },
  { id: '26', value: 'UOVBMYKL' },
];




let UAT_DATE_OBJECTS = [
  {
    currentDate:'20231121',
    uatDateYYYYMMDD:'20221115',
    uatDateDDMMYYYY:'15112022'

  },
  {
    currentDate:'20231122',
    uatDateYYYYMMDD:'20221116',
    uatDateDDMMYYYY:'16112022'
  },
  {
    currentDate:'20231123',
    uatDateYYYYMMDD:'20221117',
    uatDateDDMMYYYY:'17112022'
  },
  {
    currentDate:'20231124',
    uatDateYYYYMMDD:'20221118',
    uatDateDDMMYYYY:'18112022'
  },

  {
    currentDate:'20231125',
    uatDateYYYYMMDD:'20221119',
    uatDateDDMMYYYY:'19112022'
  },

  {
    currentDate:'20231126',
    uatDateYYYYMMDD:'20221119',
    uatDateDDMMYYYY:'19112022'
  },

  {
    currentDate:'20231127',
    uatDateYYYYMMDD:'20221119',
    uatDateDDMMYYYY:'19112022'
  },

  {
    currentDate:'20231128',
    uatDateYYYYMMDD:'20221120',
    uatDateDDMMYYYY:'20112022'
  },

  {
    currentDate:'20231129',
    uatDateYYYYMMDD:'20221121',
    uatDateDDMMYYYY:'21112022'
  },

  {
    currentDate:'20231130',
    uatDateYYYYMMDD:'20221122',
    uatDateDDMMYYYY:'22112022'
  },

  {
    currentDate:'20231201',
    uatDateYYYYMMDD:'20221123',
    uatDateDDMMYYYY:'23112022'
  },

  {
    currentDate:'20231202',
    uatDateYYYYMMDD:'20221124',
    uatDateDDMMYYYY:'24112022'
  },
  

];




@Processor('process-tngd-h2h-input-file-que')
export class TNGDInputFileProcessor {

  fromAccNo = this.getValueFromConfigName('TNGD_FROM_ACCOUNT_NO');

  constructor(
   
    private certsService: CertsService,
    private readonly configService: ConfigService,
    private readonly logService: LogsService,
    @Inject(WINSTON_MODULE_PROVIDER) private readonly logger: Logger,
    @InjectQueue('process-tngd-h2h-input-file-que') private readonly processInputFileQue: Queue,

         

    ) {
      this.processInputFileQue.empty();

    }

  @Process('process-tngd-h2h-input-file')
  async process_TNGD_Input_File(job: Job<any>) {


    try{
    //await job.takeLock();


    console.log("\n\n\n\n==================================================================================================================");

    console.log("=========NEW JOB : \nJob Id :" +job.id+"\nFile Name : " + job.data.fileName); 
    console.log("===================================N========================================================================================");

    let path = job.data.path;
    let fileName = job.data.fileName;
    let sequenceObject = job.data.sequenceObject

   // return await this.processTheNewInputFileSync(path, fileName, job);
   return this.decrypt_TNGD_CIMB_INBOUND(path, fileName, sequenceObject);


    }
    catch(error ){
      console.log("Error :: process_TNGD_Input_File : " + error.message);

    }
    return;

    console.log("===============LOCK IS RELEASING ==========================================================================");
    //await job.releaseLock();
    console.log("===============LOCK IS RELEASED ==========================================================================");

  //  return {test : "test"};

  }

  @OnQueueCompleted()
  async onQueCompleted(job: Job<any>, result: any)
  {


    console.log("DECRYPT PATH  :" + result.current_date_folder);
    console.log("DECRYPT FILE NAME   :" + result.decrypt_file_name);

    // this.modify_TNGD_CIMB_INPUT_fileAndEncrypt(result.current_date_folder +
    // result.decrypt_file_name, result);
    
    console.log('******************************************************************')
    console.log("*******JOB COMPLETED : : Job Id :" +job.id+ " , " +JSON.stringify(result)) ;
    console.log('******************************************************************')

  }


  getValueFromConfigName(configName: string): string {
    return this.configService.get<string>(configName);
  }






  //========================================TNG_IN DECRYPTION============================================

///=======================DIRECT DECRYPTION USING TERMINAL COMMAND WRAPPER==============================================================


async decrypt_TNGD_CIMB_INBOUND(path: string, fileName: string, sequenceObject: any) {

  console.log("============CALLED decrypt_TNGD_CIMB_INBOUND ========================");

  let certName: string;
  if (isProd) {
    certName = 'PROD-TNGD-CIMB-DECRYPT-KEY';
    
  } else {
    certName = 'UAT-TNGD-CIMB-DECRYPT-KEY';
  }
  // const decryptionPrivateKeyArmored = await this.certsService.getCertByName(
  //   certName,
  // );


   let decryptionPrivateKeyArmored=`-----BEGIN PGP PRIVATE KEY BLOCK-----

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
ydd9AXXOAUnzPlyi4g+m2tsJpQ==
=BbWq
-----END PGP PRIVATE KEY BLOCK-----`;


if(!isProd){
decryptionPrivateKeyArmored = 
`-----BEGIN PGP PRIVATE KEY BLOCK-----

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
+poJ2VlHUIrGVbjGZ97JOsvNoA==
=Sd+l
-----END PGP PRIVATE KEY BLOCK-----`;
}



// THIS KEY IS RENEWED ON 
decryptionPrivateKeyArmored = `-----BEGIN PGP PRIVATE KEY BLOCK-----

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
=2yR7
-----END PGP PRIVATE KEY BLOCK-----`;




  //console.log("Decryption key :"+decryptionPrivateKeyArmored.cert);

  console.log('decrypt_TNGD_CIMB_INBOUND::DECRYPTING FILE :' + fileName);
  this.info('decrypt_TNGD_CIMB_INBOUND::DECRYPTING FILE :' + fileName);

  const passphrase = 'Kritya@123_';

  const decryptionKey = await openpgp.decryptKey({
    privateKey: await openpgp.readPrivateKey({
      armoredKey: decryptionPrivateKeyArmored,
    }),
    passphrase,
  });

  try {
    fs.accessSync(this.getValueFromConfigName('TNGD_CIMB_IN_PROCESSED') + fileName);
    console.log('decrypt_TNGD_CIMB_INBOUND::duplicate file found :'+fileName);
    this.info('decrypt_TNGD_CIMB_INBOUND::duplicate file found: '+fileName);

    let isMoved = this.moveFolder(
      path + '/' + fileName,
      this.getValueFromConfigName('TNGD_CIMB_IN_DUPLICATE') + fileName,
    );

    if (isMoved) {
      console.log(
        'Moved File To Duplicate Folder Path :' +
          this.getValueFromConfigName('TNGD_CIMB_IN_DUPLICATE') +
          fileName,
      );
      this.info(
        'Moved File To Duplicate Folder Path :' +
          this.getValueFromConfigName('TNGD_CIMB_IN_DUPLICATE') +
          fileName,
      );
    } else {
      console.log(
        'Failed to move file to duplicate path :' +
          this.getValueFromConfigName('TNGD_CIMB_IN_DUPLICATE') +
          fileName,
      );
      this.info(
        'Failed to move file to duplicate path :' +
          this.getValueFromConfigName('TNGD_CIMB_IN_DUPLICATE') +
          fileName,
      );
      return;
    }
    console.log(
      'skipping the decryption  : ' +
        this.getValueFromConfigName('TNGD_CIMB_IN_DUPLICATE') +
        fileName,
    );
    this.info(
      'skipping the decryption  : ' +
        this.getValueFromConfigName('TNGD_CIMB_IN_DUPLICATE') +
        fileName,
    );
    return;
  } catch (err) {
    console.log('No duplicate file found:' + err.message);
    this.info('No duplicate file found:' + err.message);

    let isMoved = this.moveFolder(
      path + '/' + fileName,
      this.getValueFromConfigName('TNGD_CIMB_IN_PROCESSED') + fileName,
    );

    if (isMoved) {
      console.log(
        'Moved File To :' +
          this.getValueFromConfigName('TNGD_CIMB_IN_PROCESSED') +
          fileName,
      );
      this.info(
        'Moved File To :' +
          this.getValueFromConfigName('TNGD_CIMB_IN_PROCESSED') +
          fileName,
      );

      let moment = moment_tz().tz('Asia/Kuala_Lumpur');

      await this.logService.updateLog({
        file_name: sequenceObject.encrypt_file_name,  
        from: 'TNGD',
        to: 'UTMB',
        status: 'MOVED',
        description: 'TNGD Input File Moved To TNGD_CIMB_IN_PROCESSED',
        source_path_with_file_name: path + fileName,
        target_path_with_file_name:
          this.getValueFromConfigName('TNGD_CIMB_IN_PROCESSED') + fileName,
        moved_date: moment.format('YYYY-MM-DD HH:mm:ss'),
        updated_date: moment.format('YYYY-MM-DD HH:mm:ss'),
      });
    } else {
      console.log(
        'Failed to move file to :' +
          this.getValueFromConfigName('TNGD_CIMB_IN_PROCESSED') +
          fileName,
      );
      this.info(
        'Failed to move file to :' +
          this.getValueFromConfigName('TNGD_CIMB_IN_PROCESSED') +
          fileName,
      );

      let moment = moment_tz().tz('Asia/Kuala_Lumpur');

      await this.logService.updateLog({
       file_name: sequenceObject.encrypt_file_name,  
        from: 'TNGD',
        to: 'UTMB',
        status: 'FAILED',
        description: 'FAILED: To Move TNGD Input File To TNGD_CIMB_IN_PROCESSED',
        source_path_with_file_name: path + fileName,
        target_path_with_file_name:
          this.getValueFromConfigName('TNGD_CIMB_IN_PROCESSED') + fileName,
        failed_date: moment.format('YYYY-MM-DD HH:mm:ss'),
        updated_date: moment.format('YYYY-MM-DD HH:mm:ss'),
      });
      return;
    }
  }

  //await new Promise((r) => setTimeout(r, 5000));

  console.log(
    'Reading the file to decrypt :' +
      this.getValueFromConfigName('TNGD_CIMB_IN_PROCESSED') +
      fileName,
  );
  this.info(
    'Reading the file to decrypt :' +
      this.getValueFromConfigName('TNGD_CIMB_IN_PROCESSED') +
      fileName,
  );

  // const dataToBeDecryptedInPGPFormat = fs.readFileSync(
  //   this.getValueFromConfigName('TNGD_CIMB_IN_PROCESSED') + fileName,
  // );

  // // console.log(
  // //   'data to be decrypted in pgp format :' + dataToBeDecryptedInPGPFormat,
  // // );

  // const encryptedMessage = await openpgp.readMessage({
  //   binaryMessage: dataToBeDecryptedInPGPFormat, // parse encrypted bytes
  // });

  // //console.log('actual encrypted message :' + encryptedMessage);

  // const { data: decryptedData } = await openpgp.decrypt({
  //   message: encryptedMessage,
  //   decryptionKeys: decryptionKey, // decrypt with password
  //   config: { allowInsecureDecryptionWithSigningKeys: true },
  // });

  //console.log('decrypted message :' + Buffer.from(decryptedData).toString()); // Uint8Array([0x01, 0x01, 0x01])


   await this.direct_decryption_from_terminal(this.getValueFromConfigName('TNGD_CIMB_IN_PROCESSED') + fileName,
     sequenceObject.current_date_folder + sequenceObject.decrypt_file_name, 
     sequenceObject
  );

  console.log(
    'File decrypted as :' +
      sequenceObject.current_date_folder +
     sequenceObject.decrypt_file_name,
  );

  this.info(
    'File decrypted as :' +
      sequenceObject.current_date_folder +
     sequenceObject.decrypt_file_name
  );

  // fs.writeFileSync(
  //    sequenceObject.current_date_folder +
  //     sequenceObject.decrypt_file_name,
  //   Buffer.from(decryptedData).toString(),
  // );

  let moment = moment_tz().tz('Asia/Kuala_Lumpur');

  await this.logService.updateLog({
    file_name: sequenceObject.encrypt_file_name,  
    from: 'TNGD',
    to: 'UTMB',
    status: 'DECRYPTED',
    description: 'Decrypted The TNGD Input File',
    source_path_with_file_name: this.getValueFromConfigName('TNGD_CIMB_IN_PROCESSED') + fileName,
    target_path_with_file_name:
      sequenceObject.current_date_folder +
      sequenceObject.decrypt_file_name,
    decrypted_date: moment.format('YYYY-MM-DD HH:mm:ss'),
    updated_date: moment.format('YYYY-MM-DD HH:mm:ss'),
  });

  // this.modify_TNGD_CIMB_INPUT_fileAndEncrypt(sequenceObject.current_date_folder +
  //    sequenceObject.decrypt_file_name, sequenceObject);
  // return Buffer.from(decryptedData).toString();

  await new Promise((r) => setTimeout(r, 15000));
  return sequenceObject;
}





///=============================MOVE FOLDER===========================================================
async moveFolder(source_path_with_file_name: string, target_path_with_file_name: string) {
  const fs = require('fs');

  const currentPath = source_path_with_file_name;
  const destinationPath = target_path_with_file_name;

  return fs.rename(currentPath, destinationPath, function (err: { message: string; }) {
    if (err) {
      console.log(
        'ERROR whiel moving file from : ' +
          source_path_with_file_name +
          ' to ' +
          target_path_with_file_name +
          ' : ' +
          err.message,
      );
     
      return false;
    } else {
      console.log(
        'Successfully moved the file from : ' +
          source_path_with_file_name +
          ' to : ' +
          target_path_with_file_name,
      );
     
      return true;
    }
  });
}

///========================MOVE FOLDER=====================================================






///=======================DIRECT DECRYPTION USING TERMINAL COMMAND WRAPPER==============================================================

async direct_decryption_from_terminal(sourcePath, destinationPath,sequenceObject){



  const gpg = require("gpg")


  
  let privateKey=`-----BEGIN PGP PRIVATE KEY BLOCK-----
  
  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
  ydd9AXXOAUnzPlyi4g+m2tsJpQ==
  =BbWq
  -----END PGP PRIVATE KEY BLOCK-----`;

  if(!isProd){

  privateKey = `-----BEGIN PGP PRIVATE KEY BLOCK-----

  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
  +poJ2VlHUIrGVbjGZ97JOsvNoA==
  =Sd+l
  -----END PGP PRIVATE KEY BLOCK-----`
  
  }


// THIS KEY IS RENEWED ON 
privateKey = `-----BEGIN PGP PRIVATE KEY BLOCK-----

lQdGBGdNOvwBEADTJOjMytCb7zXtmZLSL/nXl9JwY8vwUjVAlniYNxAvbsT8WMiD
kDSoFWumdvKbNpII4zylvdsmmNLXPGg++nH/019X1VxdB9LHO5EEo7dFKGsqpGR4
8kBM2yi077c+QgPLHKOHPbmGs8aWtXgmxQmeGkJm5gfZj2nU6rR96bgJ/1quAbwY
3fN2kdWdw9xANzZ040dCUedx0VAwia2bzIcMi3cw/t39DXeFE5xi3UEiwWCcDqgs
t7IpJT6oLJ40chR3+QYt0HRYdOqfsdItl0Ukx5YThRUUCYNTFP/l1/rifkeC3wct
0kajf/M31LVPwyKqH8IBaisaToPciFcVi4UjqCNE4X+BOLNiBa9pP6HsW9DUwL0F
8UxRL0qDCbEo6pFq8FmnCk/AxJxJwnqGmgW8v4u+uhKDaoLUAMRAiMW0gMmfdkpX
zPRmyrNGCqNreIkc6GpcTU3LlkH65WyLpxK4ZypLrAL1lf09+CuvLewXb8KsNI59
2FPrIDw7c2GH+soXNlDTKzGjNKRkzIlpMd1GWIxGnz7dqx9a+nqsyDAH89QYPVnV
Yc1SWsBrIjw9gsGf+gIqttuSsiQmjtwhlFQ8vvP63SnsNyL667DlpOffCvQqwtQI
dcoiBPLs2qfrcSwDQOOvP1fbOLbFGZjpDfPNhQIASy6btQP0MqPJG/kgAwARAQAB
/gcDAvcxVaZQ7NRn/9rJCKIDZA63u0Wr+gwfxjHlbnc3Mmk0GJpu116I29Q5mj2m
4AoXIbsx9YiSN71h7HJxnaudg2jZsieXG7sQXoSgQLAI8TtwFZXN8UL2F4CWyIS0
e+MJCD2LmKj1nJLk0fhEla4/vsjxX2AH6B4lLvndDnXwXa+WT3/2Gsl8e/qA0g51
TqtROOf9UGxSfw5Q+PXAcSiihm5HSxG+rChaRSj2FQuk5qTg+ELPofcnr0uYj2lR
OPkyihx1kJDSRQiniBntNw/uB4cW4zKYYmsaLi0TEfwIqoSa+4nCemXVC5ThM8go
wFYjeRlf6F4lZLUaAKUXRXjQELq48Roo1OzlvWgndlTRASy0hr5VG6G/Hwj42l+A
MBREaSoP9q2m5jCnm1RMZYfLIOPG360UVA1L+LKBy4Ao+AheyGm9NKxsTWd5UsjR
NxntK9x3qJnzKuM6WkpOM2b6VL58GjaXThcrD2qe2SzprTPdofB3uWxFXZOqJlBz
ZFNxuLyKq9yLAxGFipbCaKWxSU7k2XJheAsKaUaG0rpTUFdeymCwcvcIotUziRp3
HdehgddgBPCj/eJG9HC3PmapnC0g11k8KuTc4olet3NEvPZrDy3BAn2XlYbv/6vY
FhVXiNfLcQjP7HUia1QWYyOtUGGlqDBTDJGBsaeP5bcroMzQjJJOzhNUDbVOyu+5
Mng8KqJ0zgg72DpoRARg1nLKF0Sva2C630OqBrKgJgpI2yy/eueu5YLm3Rrcsihy
R/tv+DcwZAdQjdyo7kliyrVP4RzUjQVybHLMTEmYa6QIaglgJtnXy6m+w23atFaN
JQlpILucBDOZhDG+ZMGSYvxTcDIUQr8q7fecLEIEsKX+UQS3TfGS1ExBf/o1zLIA
vH2eNjaWrkbFMBnaAJW0X+NJ0Fq/b1CWVAVv/a0YIPLnSkuJXDS8iLzx645Nr1o3
mzBVHb/NusbkqcBT0x3aojC+Qf4YjupSMTLQ/r6igSQcKGNhBDTiaSbTN463eYSZ
h6OoN12IfDSvrFeiR5o4nzu06qK/UefjBoKs/cbFb1/eWTx2iMrucShZ/tzS3b5j
W9qAYQRIq0XqyoXVw83fJX3aueWmwuVCiYknQSbLq09Smm7zwnUsSAgyEBgnbozh
A89Jc/msSM/KnkdAkVPzIGCK3g/coKUUsWD38uujVlmYQ3uhY8H+C422YPQvasA9
/IruPrPdEpSvKG5imvvp+jDUcwUkpRNrAwHOn/xW9rxBcSLVhP+lJRpJh5x/fBHR
A1DR8cwACFbte29Wuh9dbNcgB0pIE09KV18Wk6fJAuUQLBc7F8+31iXQp2N5y1Yb
sb0wU5+OsSpSTVBijGbm/EopnidFV6Px19v8Oj005FUkzNKRRw3Yp9KEzVhxxKh+
DT8LJxlpiVARngvqTxayEwLoDbFmrUwDwuUfWEfM2IJgc2EnZCsuQ5Vp/DHbaYxW
YRgssn07EoqiEfDt6M6axPT3Z7FbRM+qlIyoThXOO13BIKJF5KlREH2FRvzqBJAg
sLeGLi733Y+ecYoslhEEKw5vRbSAV+Ft/1ql+sOF8H6f59DJK/b3kshIAWfV6Yeb
H3/1y/6QjKm21i8hXQRN4LcDXWIy4L7PTv6wucCGiKW+EukqQCAtdEH9j4fG1hqv
ox/UxWri4SY6tDCQsPpmGXP9zBIud2fFEStglTGmrhC5g0K9a4pTAOquWLRYxXqt
GsoNuNigr90G36FXAWb40CtNNBlyEb9Epp4ZdX7K1UR+gGmrlOgg+k+0T0pFUkVU
IENIUklTVE9QSEVSIChUTkcgVE5HRCBDSU1CIEJhbmsgVVRNQiBEYXRhIFByb3Rl
Y3Rpb24pIDxqZXJldEB1dG1iLmNvbS5teT6JAlQEEwEKAD4WIQQ3+ohK/rLJ35O4
0iB4qICA+6vMoQUCZ006/AIbAwUJA8JnAAULCQgHAgYVCgkICwIEFgIDAQIeAQIX
gAAKCRB4qICA+6vMoZZYD/4zsqUjF/bgGCpyg90I0K3IGvcTckvJnF5tg3eA6MoJ
yBx4iXs4JtuKxKZ5aCFwk1tYmxNJCqJ41vX4GRiA3h7J3WaLjKz/fWoDNOPCrG3l
EC2SokkQFI/xwveKbyWMAM8URcR8+NSwIC3k/m+UnSwUvtgsR1VkU+nLgt46e47/
9dUtgxP8FAXoCELgmInW19dm9CqBr2/wBruq2C9qLdQc8OJ4/kBlAZXcc+nwTIlA
mPPWuhUGzhCgvQUKUb9fyAmfvUEIaUal6vxb9fxImh/bRz1DqrF/AOz5qASPYvAs
Kpu3rLzHMRfPLpqzj80A83S5jPYiH+jXSIf8jOnZ+VT1LISrxxsR7r0QRghQhZkC
mAttMU5m4Bjja9LuUqdovr95Qz3f9pvlDy/+ltHs6bSpsdmpRxOlKeAkWoYJ31J7
crFsJ0/miw09VcK0VEVnxjBwegDWkhpvQYxlxG+dZ90Nj+t7EgmhaK9JkEtrZeUd
FQd7EM55QhbbDpHSJ42NGjnguErX+0CbXiKyriaQDoF0eIlKSoqtulm+ezcwTc0T
RWdfUw2/18HUzncb7x0dRQcBYQ3NVyffOFJQZEegQTTKl6zv4UZNAfg3lPTZi5iy
JVzdS9nmTR2Pc3LEQgakYuDTP6Mu42CW3XxW07vlNnf/StET1dMckR/1Q4/EwRcb
Ip0HRgRnTTr8ARAAyg2K8XgnoNG+AvMUZX340R81POszjUwZrsUfdJO7qe9ZGO+l
lgeyaoJc4dzQs6tXBUERbHPYU48nFzCer3VG0ydyAL6ShJQkD257kS0PCl7UdyJw
YLuNVTj16kWBWHii3lQct4XOGE3yOQojecS//oRD31K/7IjfNyRfAH/lt8RUfomE
iS21usrNLS38rQiL460r4sy35pUCK9cDoce1lC86r9lb0g7JtEeBUqh8OYbO+Qha
RmavoTHh4+w6aOGc4RH5HasJi2cL4OPG9PqTEAZjuPVrZz7Ag4f2RZAIsB1Q0/ib
JeIjJ/BK1ggncaVaJ2SJmLNV2lirwWE5QSVMF/s2veoyU8Teg5X/9gd9mROa5IKM
u9MyjR3YQIXgIrB9RgW8Z4dH++jr+/BKe4YMnltZY4/Kji6cu1TaJI+5uzlkUXux
gaiU1Bet/42jhJujcA4nP00apC8LaTrD4XoyvSvWYFYg57ZOp6SUZX9NFuWqESvE
kfyNNbZpQ58InwBFoBaQ1PEvE5lLxV+s8jSLlOjXZmfhx4WoM49lwUcgai/SLO/D
OQvXHMrv6XGxibRh+Sosn5VbgOUs1lGmIE06t2YFfFFlryfCuaBibE8WbuepumM/
grxqD9RkVWC34dAEw6sAZVcijn06FkIBNNL93W/+7XtDvFnjgSeoDDu41UcAEQEA
Af4HAwLTz9TmyiDLj/9YB5Sc3UG0DS7wsNPecFzQZq1PVcwU7ho3eXOHsuNvtoxy
q4Xa/498KJAx2jbPJGAq5s2POZ8Tg54yCZ2OhxUwyuO2ecSKe97iIiZHnVQtui7P
xu0JRWTs7qz+EDfu6qR5QDGRblfKTnXcH7azSCPKV/soifEt1IM9fgNCljnIyfpm
7UV7Y5whLoImWPwthHM90IyPpn4rnh/BxhZ0ZwH/tzOsjAgX+DDNdePRhS5rbHBW
yE/OAlXuHUTEZ/gM+Z05a34iI6G4wZH2r1qCw7FAqZ/lE2qX5Mp1BDynKf2YkwIx
Y62Yk/YVPYVl4GUIW4ofZm+jJxKtL4SguLLjXE2keJO2268OFbmRUF9a/e/6W5K8
q8vPbhytAcDQRNi14KDHCUt3//C5368Dxy3LqS3DMbvtu+W6YcCuvK22OuUNE53G
tF29rWPw4E4mP3TvdumlygcfbmAI+4tKGiJYctn6u2Q7X6HF0d6yqmKcwLfKzOhH
WLE+9gPe9sGgy2LCw3YIhvy4POHl4tQpLLAUzxwE80IfAtqwgXexYwE0bIKr7RZi
Jiq1vFQ7oosprvEJLI53NCyMauU6IvLHEuUYLhhtWsHdXC/VCFPGBWj5oRyIuf1O
Cd58hcIeW+ZH2s3Lr33hRGPPCoINCi/yKk3MCQWcigA+IOqqc6FfXebZNPXq/m6r
8AHSRgCrAuOe6+FZx9cUwjGtPNm5/Vj7tAzziLo6QbfGaJjlUKujEEIp63MUqV06
YZ8OA6P//G4UNRecYfANv5Q3EeNlkrtf4WPiUZldLa9dlaLfMML1VOPv17mia/oW
coSonIlnicvIz99H/3MTwfe5/XeH54cBOn2H/YvvsH8Z5cn7sdcm7WTkc+ZWKLtD
OVrdLZvkjQehN6Ctp1uQ2SUgboANPQszLzzCVHCb4nnvuHSlxLRVx641y7HD1/To
Wd69tAJJbXVErDR657F212NtJ6M6+xdUv0OF+sFOuwVDw/tf7QXlCcs1la9vkBh9
q0UojKaU6b5EvbJAFVRtXlQPNOeftP8gC2kBewhKU/xS5zlqBMkj1ApIwDuwCV3p
jG3aHHVKiBCAKYycPkczSBlWNX2bFBM6OFD8+0BubVa97fTmFuBmB+dZVH5VMUZ7
4r9f6TqWzdWmyDRYDGd3MbrAGxcNtSmSCTbHg9ZvMKX2xFpkDZp4S4QHqqawF1rD
5eW2uPvbSqiCExUPWB18OYV2tX6LptEIdbreG8jKWwVgYd1uUI5WUqK+i7Y8+Peb
Hpjh8zlPz3LCHLvi1OpPnvDlfaN/ZoOQ9HUVZyExXdk20/x7rDaohqrhBDVwtOiJ
Ou8Uh9BNBwpwxvmTWQ0mbkmAnhbSUyzI4qf81gvDUf7yjYNHcERjVEZVh2HnYi/f
PuEdXGOv2fVMqnk81WFFYiKouXZ55Eu/8Lq6spN+3XpYRmkyDwAd5bIJtF8zZ5yi
CpPCz3d42pjQvsf/GwA0HquuNU73I249jqOJEApdXC1A3PZi7X/r8LC4us/VDGos
cjc5bmawA5nC1Hgb5XuHGghUodw1QxwQykBL5yTr9UpQO7pH/bWgMUPi+0F8t71e
0ZvsFZ63Frqdd4NWImZi20/8JHsDdRUefdW1wIWvfvS6VivK+wW1PcDtUXBfuWnu
kBtOcIxlxxP4IYwA3gw2PwKCbvlXexQKbevk8rBn77UBMnMZ2Vr/mStvJGEDAmGq
S4zMU4cTdoGFv8H28IFd+8Fw3XIUepHGo4xuckel8p2MC7fYtrMM9UsMiQI8BBgB
CgAmFiEEN/qISv6yyd+TuNIgeKiAgPurzKEFAmdNOvwCGwwFCQPCZwAACgkQeKiA
gPurzKHV8RAA0q4JVXs3kAWk/0fxdCz6oTr9S4SbycWHscY3+QYUw+Ev1SddfRn7
OzsrbMtakCMdBEWNSSMUu8sjrKs9q/pbLbJ1h8/0BiULuVtKYVXh9mBGWW7B1kiH
l1l7m/2c20YrGDkAtxC/WtGGSIvHBSUdx8Ezoc947kNuiswNKZdcYhEcv2xVtuxm
anVkOIgYQvm/eS8qyeyzjfUSfqSX2beNiIqgnojpIsxhvT0jDF+p8hv6FxSYQast
ccGoVqUsv4w7CSX9qeXwj8SAFN0MKQV3kiQVebNRkZ46HfhR5Y4J5kfVh+dZwdZQ
p+MIt4lW958Bgwv/5D7iYBWUUCtPMrzsmSGkHt7QJc47zoGpNZYcHXs2p/lkGrM9
F6q9XNvCsYzoub+0iljpVl6541YRlFp4HKg/KPpf9yVG2Gm0od2i/r8l7y93Bz5J
e8ZpWDmHclN6zc/UquZ8iJVPvMgE3WJAM6BBeqAihmQtKosAOuLlsZsp2+Op8v6s
/CBy/nPGOp/Ob4cocwHHl9cHwvJ4kbHpW2Z35lruFyf4x87ajsSWwyy17sPQjwiW
7yyIuxZ/dDC84U7tlVKRlFStWRG12s7KuUNphxEgkbs3E3WHUtnOzChzTzp+5KFt
z3Tmxzs1D0Lp/ZjQ95hnfyrNu9eEMfEyygCe+wZXnbZ4VvJPGX4i70s=
=2yR7
-----END PGP PRIVATE KEY BLOCK-----`;

privateKey=`-----BEGIN PGP PRIVATE KEY BLOCK-----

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
bAyvDeUb4qzPfC3s3/p5
=scYl
-----END PGP PRIVATE KEY BLOCK-----`

  
  
  gpg.importKey(privateKey, [], (success, err) => {
    const args = [
      "--pinentry-mode",
      "loopback",
      "--passphrase",
      "Kritya@123_",
    ]
    gpg.callStreaming(sourcePath, destinationPath, args, async (err, success) => {
       console.log("Success ",success); 
       console.log("Error : ",err);
  
  
      if(err == null){///after success full decryption
        console.log("====================INSIDE DECRYPT FUNCTION ==========================");
        console.log("DECRYPTION PATH :"+destinationPath);
        await new Promise((r) => setTimeout(r, 1000));
        await this.modify_TNGD_CIMB_INPUT_fileAndEncrypt(sequenceObject.current_date_folder +
          sequenceObject.decrypt_file_name, sequenceObject);

        
      }
      else///eafter failure
      {
        console.log("====================DECRYPTION FAILEED  =================: "+sequenceObject.decrypt_file_name);
       
      }
    })
  });
  
  }





///===========================================================================================================

getCurrent_UAT_DATE_OBJECT(currentDate){
  for (let i = 0; i < UAT_DATE_OBJECTS.length; i++) {
    if(currentDate == UAT_DATE_OBJECTS[i].currentDate){
       return UAT_DATE_OBJECTS[i];
    }
  }

  return null;
}


getTodaysDate() {
  var d = new Date(),
    month = '' + (d.getMonth() + 1),
    day = '' + d.getDate(),
    year = d.getFullYear();

  if (month.length < 2) month = '0' + month;
  if (day.length < 2) day = '0' + day;
let folderName =  [day,month,year ].join('');


if(!isProd){
folderName = this.getCurrent_UAT_DATE_OBJECT([year,month,day].join('')).uatDateDDMMYYYY;
}

return folderName;
}


async modify_TNGD_CIMB_INPUT_fileAndEncrypt(fileNameWithPath, sequenceObject:any){


  //fileNameWithPath = '/Users/rangaswamy/workspace/kritya-projects/UTMB/TNGD-CIMB/test/TNGD_CIMB/TNGD_CIMB_IN_PROCESSED/20220808/H2HAPS3257720220808012.txt'
  console.log("inside modify_TNGD_CIMB_INPUT_fileAndEncrypt");  
  console.log("File Object : "+sequenceObject);
  const fs = require('fs');
  const readline = require('readline');
  let totalTransactions = -2;
  let totalAmount = 0;
  let lastRecord = '';
  
try {
    if (!fs.existsSync(fileNameWithPath)) {
        console.log("Decrypted file does not exist: " + fileNameWithPath)
        throw new Error('File not found');
    }

    const fileStream = fs.createReadStream(fileNameWithPath);

    const rl = readline.createInterface({
        input: fileStream,
        crlfDelay: Infinity
    });    

    rl.on('line', (line) => {

        if(!line.startsWith('00')){
          if(line.startsWith('01')){
            console.log("todays date :"+this.getTodaysDate());
            line = line.replace(line.substring(47,55), this.getTodaysDate());
            line = line.replace(line.substring(2,7), '32577');
          }

          if(line.startsWith('03')){
            lastRecord = line;
            totalAmount = line.substring(8)/100
            
          }
            totalTransactions++;
            fs.appendFileSync(this.getValueFromConfigName('TNGD_IN_MODIFIED') + sequenceObject.modified_decrypt_file_name, line + '\n', 'utf-8', err => {
            if (err) {
                console.log("Error while writing to file :: modify_TNGD_CIMB_INPUT_file :: "+sequenceObject.modified_decrypt_file_name +" :: "+ err);

         }  });//appendFile end
        }
        
        
    });//on line end

    rl.on('close', async () => {
        let moment = moment_tz().tz('Asia/Kuala_Lumpur');
        console.log('Finished reading the file :: modify_TNGD_CIMB_INPUT_file');
        console.log("File Modified : "+fileNameWithPath);
        await this.logService.updateLog({
          file_name: sequenceObject.encrypt_file_name,
          from: 'TNGD',
          to: 'UTMB',
          status: 'MODIFIED',
          description:
            'Modified The TNGD Input File Content',
          source_path_with_file_name: sequenceObject.current_date_folder + sequenceObject.decrypt_file_name ,
          target_path_with_file_name: sequenceObject.current_date_folder + sequenceObject.modified_decrypt_file_name,
          modified_date: moment.format('YYYY-MM-DD HH:mm:ss'),
          updated_date: moment.format('YYYY-MM-DD HH:mm:ss'),
          total_transactions: totalTransactions,
          total_amount: totalAmount,
          last_record: lastRecord
        });
       // await this.encrypt_TNGD_CIMB_INBOUND(sequenceObject);
    });

    rl.on('error', async (err) => {
      let moment = moment_tz().tz('Asia/Kuala_Lumpur');
      await this.logService.updateLog({
          file_name: sequenceObject.encrypt_file_name,
          from: 'TNGD',
          to: 'UTMB',
          status: 'FAILED',
          description:
            'Failed To Modify The TNGD Input File Content',
          source_path_with_file_name: sequenceObject.current_date_folder + sequenceObject.decrypt_file_name ,
          target_path_with_file_name: sequenceObject.current_date_folder + sequenceObject.modified_decrypt_file_name,
          failed_date: moment.format('YYYY-MM-DD HH:mm:ss'),
          updated_date: moment.format('YYYY-MM-DD HH:mm:ss'),
          
        });
        console.log(`modify_TNGD_CIMB_INPUT_file::Error reading the file: ${err.message}`);
    });
} catch (err) {
    console.log(`modify_TNGD_CIMB_INPUT_file::Error: ${err.message}`);
}


}
  
  

  getBicCode(code: string) {
    let bicCode;
    for (const data of bicLookUp) {
      if (data.id == code) {
        bicCode = data.value;
        break;
      }
    }
    return bicCode;
  }


  ///===========================================================================================================

  isSameDay(d1, d2) {
    // console.log(' year ' + d1.getFullYear());
    // console.log(' month ' + d1.getMonth());
    // console.log(' day ' + d1.getDate());

    // console.log(' year ' + d2.getFullYear());
    // console.log(' month ' + d2.getMonth());
    // console.log(' day ' + d2.getDate());

    return (
      d1.getFullYear() === d2.getFullYear() &&
      d1.getDate() === d2.getDate() &&
      d1.getMonth() === d2.getMonth()
    );
  }












   info(message: string): void {
    this.logger.info(message);
  }
  error(message: string): void {
    this.logger.error(message);
  }


 

}



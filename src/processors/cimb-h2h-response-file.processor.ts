import { InjectQueue, OnQueueActive, OnQueueCompleted, OnQueueError, OnQueueWaiting, Process, Processor } from '@nestjs/bull';
import { ConfigService } from '@nestjs/config';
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
//let it: any;


const isProd = true;



let UAT_DATE_OBJECTS = [

  {
    currentDate:'20231220',
    uatDateYYYYMMDD:'20221209',
    uatDateDDMMYYYY:'09122022'
  },

  {
    currentDate:'20231221',
    uatDateYYYYMMDD:'20221210',
    uatDateDDMMYYYY:'10122022'
  },

  {
    currentDate:'20231222',
    uatDateYYYYMMDD:'20221211',
    uatDateDDMMYYYY:'11122022'
  },
  {
    currentDate:'20231223',
    uatDateYYYYMMDD:'20221212',
    uatDateDDMMYYYY:'12122022'
  },
  {
    currentDate:'20231224',
    uatDateYYYYMMDD:'20221212',
    uatDateDDMMYYYY:'12122022'
  },
  {
    currentDate:'20231225',
    uatDateYYYYMMDD:'20221212',
    uatDateDDMMYYYY:'12122022'
  },
  {
    currentDate:'20231226',
    uatDateYYYYMMDD:'20221212',
    uatDateDDMMYYYY:'12122022'
  },
  {
    currentDate:'20231227',
    uatDateYYYYMMDD:'20221213',
    uatDateDDMMYYYY:'13122022'
  },
  {
    currentDate:'20231228',
    uatDateYYYYMMDD:'20221214',
    uatDateDDMMYYYY:'14122022'
  },
  {
    currentDate:'20231229',
    uatDateYYYYMMDD:'20221215',
    uatDateDDMMYYYY:'15122022'
  },
  {
    currentDate:'20231230',
    uatDateYYYYMMDD:'20221216',
    uatDateDDMMYYYY:'16122022'
  },
  {
    currentDate:'20231231',
    uatDateYYYYMMDD:'20221216',
    uatDateDDMMYYYY:'16122022'
  },
  {
    currentDate:'20240111',
    uatDateYYYYMMDD:'20221216',
    uatDateDDMMYYYY:'16122022'
  },
  {
    currentDate:'20240102',
    uatDateYYYYMMDD:'20221216',
    uatDateDDMMYYYY:'16122022'
  },
  {
    currentDate:'20240103',
    uatDateYYYYMMDD:'20221217',
    uatDateDDMMYYYY:'17122022'
  },

  {
    currentDate:'20240104',
    uatDateYYYYMMDD:'20221218',
    uatDateDDMMYYYY:'18122022'
  },
  
  {
    currentDate:'20240105',
    uatDateYYYYMMDD:'20221219',
    uatDateDDMMYYYY:'19122022'
  },
  {
    currentDate:'20240106',
    uatDateYYYYMMDD:'20221220',
    uatDateDDMMYYYY:'20122022'
  },
  {
    currentDate:'20240107',
    uatDateYYYYMMDD:'20221220',
    uatDateDDMMYYYY:'20122022'
  },
  {
    currentDate:'20240108',
    uatDateYYYYMMDD:'20221220',
    uatDateDDMMYYYY:'20122022'
  },
  
];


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




@Processor('process-tngd-h2h-response-file-que')
export class TNGDResponseFileProcessor {

  fromAccNo = this.getValueFromConfigName('TNGD_FROM_ACCOUNT_NO');

  constructor(
   
    private certsService: CertsService,
    private readonly configService: ConfigService,
    private readonly logService: LogsService,
    private readonly mailService: MailService,
    @Inject(WINSTON_MODULE_PROVIDER) private readonly logger: Logger,

    ) {
      // it = this.generateFileSequenceNumber(1, 2000, 1);
      //this.processInputFileQue.empty();

    }

  @Process('process-tngd-h2h-response-file')
  async process_TNGD_Response_File(job: Job<any>) {


    try{

    console.log("process-tngd-h2h-response-file :: New Job Started To Process : Job Id :" +job.id+" , File Name : " + job.data.file_name); 
    console.log("process-tngd-h2h-response-file :: New Job Started To Process : Job Id :" +job.id+" , File Name : " + job.data.path); 

    let path = job.data.path;
    let fileName = job.data.file_name;

    return await this.processTheNewResponseFileSync(path, fileName, job);


    }
    catch(error ){
      console.log("Error :: process_TNGD_Response_File : " + error.message);

    }

    
    return {'message':"Failed to process tngd response file"};

  }







////======================PROCESS RESPONSE FILES===============================================================
async processTheNewResponseFileSync(path: string, fileName: string, job) {
  const fileExtension = fileName.substring(fileName.lastIndexOf('.') + 1);
  console.log('Processing new response path : ' + path);
  console.log('Processing new response file : ' + fileName);
  this.info('Processing new response file : ' + fileName);

  // try {
  //   let currentDateFolder = this.getValueFromConfigName('TNGD_CIMB_IN_PROCESSED') + this.getTodaysDateYYYYMMDD() + '/';
  //   let inputFileName = currentDateFolder + fileName.split('.')[0]+ '.txt';
  //   this.upload_TNGD_H2H_INBOUND_TO_PORTAL(inputFileName,fileName.split('.')[0]+ '.txt' ); 
  //   } catch (error) {
  //     console.log("processTheNewResponseFileSync :: Error while Uploading to Email Engine in PORTAL: "+error);
  //   }

  let fileType;
  
  if (fileName.includes('.txt')) {
    fileType = 'txt';
  }
  if (fileName.includes('.ERR')) {
    fileType = 'ERR';
  }

  if (fileExtension.toUpperCase() === 'pgp'.toUpperCase()) {

   let decryptedData = await this.decrypt_TNGD_CIMB_RESPONSE_file(
      this.getValueFromConfigName('CIMB-TNGD-H2H-RESPONSE'),
      this.getValueFromConfigName('CIMB-TNGD-H2H-RESPONSE-DECRYPTED'), 
      fileName,);
    let assets = this.logService.updateDownloadStatusLog(
      fileName,
      fileName,
      fileType,
      decryptedData,
    );
  } else {
    console.log('Found Non PGP TNGD CIMB Response File :' + fileName);
    this.info('Found Non PGP TNGD CIMB Response File :' + fileName);
  }

  await new Promise((r) => setTimeout(r, 30000));

}




//========================================upload decrypted file to send email=================================
async upload_TNGD_H2H_INBOUND_TO_PORTAL(
  localFullPathWithFileName,
  fileName

) {
 console.log("Called upload_TNGD_H2H_INBOUND_TO_PORTAL...");
 
 //this needs to be uncommented for normal working
 let remotePath = '/tngd/TNGD_INBOUND/CIMB-IBG/'+fileName;

 //this needs to be commented
 //let remotePath = '/home/tngd/PROXY_TNGD/UTMB/CIMBDN/'+fileName;

 

 console.log('remote file name  :' + fileName);
 console.log('remotePath :' + remotePath);
 console.log('localFullPathWithFileName :' + localFullPathWithFileName);


 
 //this needs to be uncommented for normal working
 const SSH_KEY = '/home/ubuntu/key_certs/SSH.KEY';


//this needs to be commented for normal working
 //const SSH_KEY = '/Users/rangaswamy/WORKSPACE/UTMB-PROJECTS/tngd-mail-engine/test/SSH.KEY';

 const Client = require('ssh2-sftp-client');

 let config;

 if (isProd) {
  config = {
    host: '13.213.242.216',
    port: 22,
    username: 'tngd',
    privateKey: fs.readFileSync(SSH_KEY),
  };
 } else {
   config = {
     host: '54.254.75.138',
     port: 6066,
     username: 'tngd',
     privateKey: fs.readFileSync(SSH_KEY),
   };
 }

 

 // let localFullPathWithFileName = '/Users/rangaswamy/WORKSPACE/UTMB-PROJECTS/tngd-mail-engine/test/TNGD-MAIL-TEMPLATES/20231107/test.hbs';

 
 const client = new Client();
 //this.logger.info('New TNGD DN File To Be Uploaded to CIMB Inbound :' + localFullPathWithFileName);
 console.log('New TNGD H2H File To Be Uploaded to PORTAL :' + localFullPathWithFileName);
 client
   .connect(config).
   then(async () => {
     console.log('PORTAL Uploading Path :' + remotePath );
     this.info('Portal Uploading Path :' + remotePath );

     return await client
       .put(
         fs.readFileSync(localFullPathWithFileName),
         remotePath,
       )
       .then(async (response) => {
          console.log('SFTP TNGD-H2H  Input File Upload To Portal Response :+' + JSON.stringify(response));
          this.info('SFTP TNGD-H2H  Input File Upload To Portal Response :+' + JSON.stringify(response));

        try {
          await this.copyFile(localFullPathWithFileName,this.getValueFromConfigName('CIMB-H2H-TNGD-UPLOADED-TO-EMAIL-ENGINE')+fileName);
          
        } catch (error) {
          console.log("Failed to copy file after upload to email engine :==>"+localFullPathWithFileName);
          
        }

         let moment = moment_tz().tz('Asia/Kuala_Lumpur');
        
       })
       .catch(async (err) => {
         console.log('TNGD-CIMB H2H Input File Upload To Portal  SFTP Error :' + JSON.stringify(err));
         this.info('TNGD-CIMB H2H Input File Upload To Portal SFTP Error :' + JSON.stringify(err));

         let moment = moment_tz().tz('Asia/Kuala_Lumpur');


         // this.error('SFTP Upload Error :' + JSON.stringify(err));
       });
   })
   .then(() => {
     ///console.log('upload_TNGD_DN_INBOUND_TO_CIMB::Closing SFTP Connection...');

     //this.info('Closing SFTP Connection...');

     client.end();
   })
   .catch((err) => {
     console.log('upload_TNGD_H2H_INBOUND_TO_PORTAL::Final Catch :'+err.message);
     this.logger.info('upload_TNGD_H2H_INBOUND_TO_PORTAL::Final Catch :'+err.message);
   });
}
//========================================upload decrypted file to send email=================================




getTodaysDateYYYYMMDD() {
  var d = new Date(),
    month = '' + (d.getMonth() + 1),
    day = '' + d.getDate(),
    year = d.getFullYear();

  if (month.length < 2) month = '0' + month;
  if (day.length < 2) day = '0' + day;
let folderName =  [year,month,day].join('');

if(!isProd){
folderName = this.getCurrent_UAT_DATE_OBJECT([year,month,day].join('')).uatDateYYYYMMDD;
}

return folderName;
}




getCurrent_UAT_DATE_OBJECT(currentDate){
  for (let i = 0; i < UAT_DATE_OBJECTS.length; i++) {
    if(currentDate == UAT_DATE_OBJECTS[i].currentDate){
       return UAT_DATE_OBJECTS[i];
    }
  }

  return null;
}

///============================================================================================================



//============================DECRYPT TNGD CIMB RESPONSE==================================
async decrypt_TNGD_CIMB_RESPONSE_file(path: string, decryptPath, fileName: string) {
  try {
    console.log('decrypt_TNGD_CIMB_RESPONSE_file  : ' + path + fileName);

    let certName;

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





    const passphrase = 'Kritya@123_';

    const decryptionKey = await openpgp.decryptKey({
      privateKey: await openpgp.readPrivateKey({
        armoredKey: decryptionPrivateKeyArmored,
      }),
      passphrase,
    });

    console.log('Reading Response PGP file to :' + path + fileName);
    this.info('Reading Response PGP file to :' + path + fileName);

    const dataToBeDecryptedInPGPFormat = fs.readFileSync(path + fileName);

    // console.log(
    //   'data to be decrypted in pgp format :' + dataToBeDecryptedInPGPFormat,
    // );

    const encryptedMessage = await openpgp.readMessage({
      armoredMessage: dataToBeDecryptedInPGPFormat.toString(), // parse encrypted bytes
    });

    //console.log('actual encrypted message :' + encryptedMessage);

    const { data: decryptedData } = await openpgp.decrypt({
      message: encryptedMessage,
      decryptionKeys: decryptionKey, // decrypt with password
      config: { allowInsecureDecryptionWithSigningKeys: true },
    });
    //console.log('decrypted message :' + Buffer.from(decryptedData).toString()); // Uint8Array([0x01, 0x01, 0x01])


    let log = await this.logService.get_TNGD_CIMB_log(fileName.split('.')[0]);

    let originalFileNameWithoutExtension = log.original_file_name.split('.')[0];

    let decryptedFileName =  originalFileNameWithoutExtension + "." +  fileName.split('.')[1];

    let fullFileName = log.file_name;

    fs.writeFileSync(
     decryptPath  + decryptedFileName,
      Buffer.from(decryptedData).toString(), 
    );

    console.log(
      'Decrypted the response file : ' +
        path +
        fileName +
        ' to : ' +
        decryptPath  + decryptedFileName
    );
    this.info(
      'Decrypted the response file : ' +
        path +
        fileName +
        ' to : ' +
        decryptPath + decryptedFileName
    );

    //UNCOMMENT FOR PRODUCTION
    this.encrypt_TNGD_CIMB_Response(decryptPath, decryptedFileName, fullFileName)

    return Buffer.from(decryptedData).toString();
  } catch (error) {
    console.log('Error in decrypt_TNGD_CIMB_RESPONSE_file : ' + error);
  }
}



//===========================DECRYPT TNGD CIMB RESPONSE====================================




///========================================TNGD-CIMB-RESPONSE ENCRYPTION============================================
async encrypt_TNGD_CIMB_Response(path, fileName: string, fullFileName) {

  let moment = moment_tz().tz('Asia/Kuala_Lumpur');

  console.log("encrypt_TNGD_CIMB_Response .... " );
  console.log("path : " + path);
  console.log("fileName : " + fileName);


  //THIS IS TNGD UAT ENCRYPTION KEY TO SEND CIMB RESPONSE FILE TO TNGD
let encryptionPublicKeyArmored =`-----BEGIN PGP PUBLIC KEY BLOCK-----

mQENBGRh3QwBCACtDGS+8xNPEO615fTmYEUmbcXSSj9BijWUMsoTeZIVmkGyta+q/woEJao4fFgN
MwSrc3aaNuFxH6KefXIFx3se9XARdMteD8uBxiOoiPvvKRCGQ+VzZVimtBHRJK+YRZdOkv51rDrR
EQUu0yWzf1a0++3+8X9+UW8Mf1rc/jLNuCm65cmdtPX0HfHvpfrToDIJ8bPfIGuE4SgwjN43MK52
Y4tPeacUFofpz4+MDSKgBiyPTBC+MY60RhodT5mVJPHaUcg26FGxPZhCISRdtYkc7rHc90FV5oOx
VNT89g1nubhsLMRA+r0ONd14dejzga1X1+67+GcSENmanwNBG2ADABEBAAG0AIkBHAQQAQIABgUC
ZGHdDAAKCRBY62RfgtJHy1J+CACS4KsCAM8FMkczhUeyvZSabOm8Y9JZE0ZBGaaUT+DEQkDNCsx6
wLIkv0P0/9M+XRi9BYAY+hkgOS18sbYKFNiv6oAmk9N5zQ4LHenIQZCxPGGrB4r7y2tb+BFTzgdc
1JOlI23ACQMQ110TW1G69ZEG8N1NIu3nEVwJS+3onjxYAMNXVogFyGtvyILtER6jl/anLm7DTwr7
InGuDCIbOhBeUys1joH7zHHrdbzO+TEBCI8dw/vXhJrxYNfO3g3PK/CzaiACca1z3dxZqr0cnYMI
+iEL1cccqLjDdGWmpzpnVJ4ea5R7A1FpMwAeQUdo8F3mwmt0jycB7HnH/zxcdixp
-----END PGP PUBLIC KEY BLOCK-----`;



if(!isProd){
encryptionPublicKeyArmored = `-----BEGIN PGP PUBLIC KEY BLOCK-----

mQENBGQmhGMBCACPcWVY8l0qT5EPA+AEJDx+nuHbFGcKHlrDOV9HHScinub8EwijvQV9J9G+uo5S
VUIFt+wgWOS9OrjX7RYWr98kbceOvUhfSO0ufdOtlFZvGZ9DWY9kMAq4l4kFk5RCK2OMq2l277ut
hHvEUDnUdWZT7s/xQzD2y2MV4urvho+WWY2xCFcWjvXv3owkqpMbO1v6+d/9bzMMufZvhpbaH6d9
oDLDclPxE10kpTH6ntGYSls4IadESv/VjZ54kjYIWF4tH8WVpNb5IkNoXquBNNQmFdB49ELWs1+g
ucZGAHHV218qHLB1XGdoet1h2VOSYVsBTmN2HS9h+sCA6yA7pycBABEBAAG0AIkBHAQQAQIABgUC
ZCaEYwAKCRCWclZbuUdoua04B/907wzkDbSO3C6By5e2iPbR2jYqkaTgyg4A6YZn68hF5fMd+Owg
qcJu7a4RCtqyN73qNA1BSLhcUptJ8jE4f4jQei+9OQiZFQlZfBzcArUhPTBH6HkeMu2tBAXIxjof
zK1gFgbJvlrKXYE7jNX49tgTIDLTvGzyBVyN8ZlzvsGtOBFnc3dk852/R1+G1DSW83eIBLSq5olV
kQ2SkCl+7vrwOW7/0vX6xY81bFcFJN7vnIFwEHfk7e7JwjA7FPA+ufnu6675rJ10dXp+sqr0vJsZ
9x1x0qVm5jOvgh/dleDNWrBgdwEi9qmICBlqDeqX+JWjmHVML1QetUJCGr3LgLXW
-----END PGP PUBLIC KEY BLOCK-----`;
}

 
  const encryptionKey = await openpgp.readKey({
    armoredKey: encryptionPublicKeyArmored,
  });

  const plainData = fs.readFileSync(
    path + fileName,
  );

  const binaryMessage = await openpgp.createMessage({
    binary: new Uint8Array(plainData),
  });

  const encryptedPGPMessage = await openpgp.encrypt({
    message: binaryMessage, // input as Message object
    encryptionKeys: encryptionKey,
    format: 'armored',
  });

  fs.writeFileSync(
    path  + fileName + '.pgp',
    encryptedPGPMessage,
  );

  await this.logService.updateLog({
    file_name:
     fullFileName,
    from: 'UTMB',
    to: 'TNGD',
    status: 'ENCRYPTED',
    description: 'Encrypted The CIMB-TNGD Response File',
    source_path_with_file_name:
      path  + fileName,
    target_path_with_file_name:
      path  + fileName + '.pgp',
    encrypted_date: moment.format('YYYY-MM-DD HH:mm:ss'),
    updated_date: moment.format('YYYY-MM-DD HH:mm:ss'),
  });

  let todaysDate = this.formatDate(new Date());
  let ftpLocation = this.getValueFromConfigName('TNGD-SFTP-OUTBOUND-PATH')+'/';
  console.log("Response File Encrypted Adnd Ready To Upload to TNGD");

  if(fs.existsSync(this.getValueFromConfigName('CIMB-TNGD-H2H-RESPONSE-UPLOADED')+fileName)){
        console.log("CIMB H2H Response File Already Uploaded To :" + ftpLocation + todaysDate + '/' + fileName);
        console.log("CIMB H2H Response File Exists :"+this.getValueFromConfigName('CIMB-TNGD-H2H-RESPONSE-UPLOADED')+fileName);
  }
  else{
    await this.upload_CIMB_Response_To_TNGD(
     path  + fileName + '.pgp',
    fileName + '.pgp',
    ftpLocation + todaysDate,
    fullFileName
  );

  }
  

  //console.log("Encrypted Message :",encryptedPGPMessage)

  return encryptedPGPMessage;
}

///========================================TNGD-CIMB-TNGD RESPONSE ENCRYPTION============================================



///========================================UPLOAD CIMB-TNGD RESPONSE ============================================

async upload_CIMB_Response_To_TNGD(
  localFullPathWithFileName: string,
  fileName: string,
  remotePath: string,
  fileNameInDB
) {

  console.log('called upload_CIMB_Response_To_TNGD...');

  let moment = moment_tz().tz('Asia/Kuala_Lumpur');
  this.info('localFullPathWithFileName :' + localFullPathWithFileName);
  this.info('file_name :' + fileName);
  console.log('localFullPathWithFileName :' + localFullPathWithFileName);
  console.log('file_name :' + fileName);
  console.log('remotePath :' + remotePath);

  const SSH_KEY = this.getValueFromConfigName('TNGD_CIMB_SFTP_KEY');
  const Client = require('ssh2-sftp-client');
  let remoteFileName = '';

  if(fileName.includes('.ERR.')){
    remoteFileName = fileName;

  }else{
    remoteFileName = "RES_"+fileName;

  }

  let config;

  if (isProd) {
    config = {
      host: '47.254.216.47',
      port: 2222,
      username: 'UTMB_user_prod',
      privateKey: fs.readFileSync(SSH_KEY),
    };
  } else {
    config = {
      host: '47.254.201.24',
      port: 2222,
      username: 'UTMB_user_sbx',
      privateKey: fs.readFileSync(SSH_KEY),
    };
  }

  const client = new Client();
  console.log('New H2H CIMB Response File Upload to TNGD :' + localFullPathWithFileName);
  client
    .connect(config)
    .then(async () => {
      return client.mkdir(remotePath, false);
    })
    .then(async () => {
      
      console.log('uploading to path :' + remotePath + '/' + fileName);
      return client.put(
        fs.readFileSync(localFullPathWithFileName),
        remotePath + '/' +remoteFileName,
      );
    })
    .then(async (response) => {
      await this.logService.updateLog({
        file_name: fileNameInDB,
        from: 'UTMB',
        to: 'TNGD',
        status: 'UPLOADED',
        description: 'Uploaded The CIMB Response File To TNGD SFTP',
        source_path_with_file_name: localFullPathWithFileName,
        target_path_with_file_name: remotePath + '/' + remoteFileName,
        uploaded_date: moment.format('YYYY-MM-DD HH:mm:ss'),
        updated_date: moment.format('YYYY-MM-DD HH:mm:ss'),
      });

      this.moveFolder(localFullPathWithFileName, this.getValueFromConfigName('CIMB-TNGD-H2H-RESPONSE-UPLOADED')+fileName);

      this.info('SFTP Upload Response File Response +' + JSON.stringify(response));
      console.log('SFTP Upload Response File Response +' + JSON.stringify(response));

    })
    .catch(async (err) => {
      console.log('SFTP Upload Error :' + JSON.stringify(err));
      await this.logService.updateLog({
        file_name: fileNameInDB,
        from: 'UTMB',
        to: 'TNGD',
        status: 'FAILED',
        description:
          'Failed To Upload The CIMB Response File To TNGD SFTP',
        source_path_with_file_name: localFullPathWithFileName,
        target_path_with_file_name: remotePath + '/' + fileName,
        uploaded_date: moment.format('YYYY-MM-DD HH:mm:ss'),
        updated_date: moment.format('YYYY-MM-DD HH:mm:ss'),
      });
    })
    .then(() => {
      console.log('upload_CIMB_Response_To_TNGD :: Closing SFTP Connection...');
      client.end();
    })
    .catch((err) => {
      console.log('upload_CIMB_Response_To_TNGD :: Final Catch Error :'+err.message);
      console.log(err.message);
      this.error(err.message);
    });
}
///========================================UPLOAD CIMB-TNGD RESPONSE ============================================






  @OnQueueCompleted()
  async onQueCompleted(job: Job<any>, result: any)
  {
    console.log('******************************************************************')
    console.log("** RESPONSE JOB COMPLETED : : Job Id :" +job.id+ " , " +JSON.stringify(result)) ;
    console.log('******************************************************************')

  }

  
//=============DATE FORMAT============================================================
formatDate(date) {
  var d = new Date(date),
    month = '' + (d.getMonth() + 1),
    day = '' + d.getDate(),
    year = d.getFullYear();

  if (month.length < 2) month = '0' + month;
  if (day.length < 2) day = '0' + day;

  return [year, month, day].join('');
}

  getValueFromConfigName(configName: string): string {
    return this.configService.get<string>(configName);
  }



info(message: string): void {
  this.logger.info(message);
}
error(message: string): void {
  this.logger.error(message);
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



async copyFile(source_path_with_file_name, target_path_with_file_name) {
  const fs = require('fs');

  const currentPath = source_path_with_file_name;
  const destinationPath = target_path_with_file_name;

  return fs.copyFile(currentPath, destinationPath, function (err) {
    if (err) {
      console.log(
        'ERROR whiel copying response file from : ' +
          source_path_with_file_name +
          ' to ' +
          target_path_with_file_name +
          ' : ' +
          err.message,
      );
      // this.error(
      //   'ERROR whiel moving file from : ' +
      //     source_path_with_file_name +
      //     ' to ' +
      //     target_path_with_file_name +
      //     ' : ' +
      //     err.message,
      // );
      return false;
    } else {
      console.log(
        'Successfully copied the file from : ' +
          source_path_with_file_name +
          ' to : ' +
          target_path_with_file_name,
      );
      // this.info(
      //   'Successfully moved the file from : ' +
      //     source_path_with_file_name +
      //     ' to : ' +
      //     target_path_with_file_name,
      // );
      return true;
    }
  });
}










 

}



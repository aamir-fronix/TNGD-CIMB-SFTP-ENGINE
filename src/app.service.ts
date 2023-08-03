
import { Inject, Injectable } from '@nestjs/common';
import moment_tz = require('moment-timezone');

import { WINSTON_MODULE_PROVIDER } from 'nest-winston';
import { Logger } from 'winston';

import { log } from 'console';
import { ConfigService } from '@nestjs/config';
import { CertsService } from './certs/certs.service';
import path from 'path';
import { LogsService } from './logs/logs.service';
import e = require('express');
import { Cron } from '@nestjs/schedule';
import { MailService } from './mail/mail.service';
import { AnyNaptrRecord } from 'dns';
let BASE_PATH = '';

const openpgp = require('openpgp');
const fs = require('fs');
const isProd = false;
let it: any;





let UAT_DATE_OBJECTS = [
  {
    currentDate:'20230724',
    uatDateYYYYMMDD:'20220822',
    uatDateDDMMYYYY:'22082022'

  },
  {
    currentDate:'20230725',
    uatDateYYYYMMDD:'20220823',
    uatDateDDMMYYYY:'23082022'

  },

  {
    currentDate:'20230726',
    uatDateYYYYMMDD:'20220824',
    uatDateDDMMYYYY:'24082022'

  },
  {
    currentDate:'20230727',
    uatDateYYYYMMDD:'20220825',
    uatDateDDMMYYYY:'25082022'

  },

  {
    currentDate:'20230728',
    uatDateYYYYMMDD:'20220826',
    uatDateDDMMYYYY:'26082022'

  },

  {
    currentDate:'20230729',
    uatDateYYYYMMDD:'20220827',
    uatDateDDMMYYYY:'27082022'

  },

  {
    currentDate:'20230730',
    uatDateYYYYMMDD:'20220827',
    uatDateDDMMYYYY:'27082022'

  },

  {
    currentDate:'20230731',
    uatDateYYYYMMDD:'20220827',
    uatDateDDMMYYYY:'27082022'

  },

  
  {
    currentDate:'20230801',
    uatDateYYYYMMDD:'20220828',
    uatDateDDMMYYYY:'28082022'

  },

  {
    currentDate:'20230802',
    uatDateYYYYMMDD:'20220829',
    uatDateDDMMYYYY:'29082022'

  },

  {
    currentDate:'20230803',
    uatDateYYYYMMDD:'20220830',
    uatDateDDMMYYYY:'30082022'

  },

  {
    currentDate:'20230804',
    uatDateYYYYMMDD:'20220831',
    uatDateDDMMYYYY:'31082022'

  },

  {
    currentDate:'20230805',
    uatDateYYYYMMDD:'20220901',
    uatDateDDMMYYYY:'01092022'

  },
  
  {
    currentDate:'20230806',
    uatDateYYYYMMDD:'20220901',
    uatDateDDMMYYYY:'01092022'

  },

  {
    currentDate:'20230807',
    uatDateYYYYMMDD:'20220901',
    uatDateDDMMYYYY:'01092022'

  },
  {
    currentDate:'20230808',
    uatDateYYYYMMDD:'20220902',
    uatDateDDMMYYYY:'02092022'

  },

  {
    currentDate:'20230809',
    uatDateYYYYMMDD:'20220903',
    uatDateDDMMYYYY:'03092022'

  },

  {
    currentDate:'20230810',
    uatDateYYYYMMDD:'20220904',
    uatDateDDMMYYYY:'04092022'

  },

  {
    currentDate:'20230811',
    uatDateYYYYMMDD:'20220905',
    uatDateDDMMYYYY:'05092022'

  },

  {
    currentDate:'20230812',
    uatDateYYYYMMDD:'20220906',
    uatDateDDMMYYYY:'06092022'

  },

  {
    currentDate:'20230813',
    uatDateYYYYMMDD:'20220906',
    uatDateDDMMYYYY:'06092022'

  },

  {
    currentDate:'20230814',
    uatDateYYYYMMDD:'20220906',
    uatDateDDMMYYYY:'06092022'

  },

  {
    currentDate:'20230815',
    uatDateYYYYMMDD:'20220907',
    uatDateDDMMYYYY:'07092022'

  },

  {
    currentDate:'20230816',
    uatDateYYYYMMDD:'20220908',
    uatDateDDMMYYYY:'08092022'

  },

  {
    currentDate:'20230817',
    uatDateYYYYMMDD:'20220909',
    uatDateDDMMYYYY:'09092022'

  },

  {
    currentDate:'20230818',
    uatDateYYYYMMDD:'20220910',
    uatDateDDMMYYYY:'10092022'

  },
  
  

  {
    currentDate:'20230819',
    uatDateYYYYMMDD:'20220911',
    uatDateDDMMYYYY:'11092022'

  },

  {
    currentDate:'20230820',
    uatDateYYYYMMDD:'20220911',
    uatDateDDMMYYYY:'11092022'

  },

  {
    currentDate:'20230821',
    uatDateYYYYMMDD:'20220911',
    uatDateDDMMYYYY:'11092022'

  },
  
  {
    currentDate:'20230822',
    uatDateYYYYMMDD:'20220912',
    uatDateDDMMYYYY:'12092022'

  },

  {
    currentDate:'20230823',
    uatDateYYYYMMDD:'20220913',
    uatDateDDMMYYYY:'13092022'

  },

  {
    currentDate:'20230824',
    uatDateYYYYMMDD:'20220914',
    uatDateDDMMYYYY:'14092022'

  },

  {
    currentDate:'20230825',
    uatDateYYYYMMDD:'20220915',
    uatDateDDMMYYYY:'15092022'

  },

  {
    currentDate:'20230826',
    uatDateYYYYMMDD:'20220916',
    uatDateDDMMYYYY:'16092022'

  },

  {
    currentDate:'20230827',
    uatDateYYYYMMDD:'20220916',
    uatDateDDMMYYYY:'16092022'

  },

  {
    currentDate:'20230828',
    uatDateYYYYMMDD:'20220916',
    uatDateDDMMYYYY:'16092022'

  },

  {
    currentDate:'20230829',
    uatDateYYYYMMDD:'20220917',
    uatDateDDMMYYYY:'17092022'

  },

  {
    currentDate:'20230830',
    uatDateYYYYMMDD:'20220918',
    uatDateDDMMYYYY:'18092022'

  },

  {
    currentDate:'20230831',
    uatDateYYYYMMDD:'20220919',
    uatDateDDMMYYYY:'19092022'

  },
]

@Injectable()
export class AppService {




  constructor(
    // private readonly sftpClient: SftpClientService,
    private certsService: CertsService,
    @Inject(WINSTON_MODULE_PROVIDER) private readonly logger: Logger,
    private readonly configService: ConfigService,
    private readonly logService: LogsService,
    private readonly mailService: MailService,
  ) {

     it = this.generateFileSequenceNumber(1, 2000, 1);
    let moment = moment_tz().tz('Asia/Kuala_Lumpur');

    console.log(
      'Current Malasian Time :' + moment.format('YYYY-MM-DD HH:mm:ss'),
    );
  }
  

  @Cron('0 */1 * * * *')
  get_TNGD_Inbound_Files() {
    console.log('get_TNGD_Inbound_Files');
    let config: { host: string; port: number; username: string; privateKey: any; };
    const SSH_KEY = this.getValueFromConfigName('TNGD_CIMB_SFTP_KEY');
    //console.log('SSH_KEY PATH :' + SSH_KEY);

    const Client = require('ssh2-sftp-client');

    if (isProd) {
      config = {
        host: '47.254.201.24',
        port: 2222,
        username: 'UTMB_user_sbx',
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
    const TNGD_CIMB_IN = this.getValueFromConfigName('TNGD_CIMB_IN');
    console.log('TNGD_CIMB_IN PATH : ' + TNGD_CIMB_IN);

    try {
      client
        .connect(config)
        .then(async () => {
          return await client
            .list('/UTMB/SIT/REQ_FILE/CIMB')
            .then((response: any[]) => {
              response.forEach(async (file: { name: string; }) => {
                console.log('TNGD-CIMB Input File Name : ' + file.name);
                try {
                  fs.accessSync(
                    TNGD_CIMB_IN + file.name,
                  );
                  console.log(
                    'TNGD-CIMB Input File Already  Downloaded Based On AccessSync : ' +
                      file.name,
                  );
                } catch (error) {
                  let downloadStatus =
                    await this.logService.isItAlreadyDownloaded(file.name);
                  if (downloadStatus == false) {
                    await this.download_TNGD_CIMB_INBOUND_SFTP_File(file.name);
                  } else {
                    console.log(
                      'TNGD-CIMB Input File  Already Downloaded Based On DB : ' +
                        file.name,
                    );
                  }
                }
              });

              client.end();
              console.log('get_TNGD_Inbound_Files::Close SFTP Connections...');
            })
            .catch((err: any) => {
              console.log('get_TNGD_Inbound_Files::SFTP List Error :' + JSON.stringify(err));
              client.end();
            });
        })
        .catch((err: string) => {
          console.log('get_TNGD_Inbound_Files::Error: SFTP Download Connection...' + err);
          client.end();
        });
    } catch (error) {
      client.end();
      console.log('get_TNGD_Inbound_Files::SFTP ERROR : ' + error);
    }
  }




  //========================DOWNLOAD TNGD-CIMB SFTP INBOUND FILE=================

  async download_TNGD_CIMB_INBOUND_SFTP_File(fileName: string) {
    this.info('SFTP TNGD-CIMB INBOUND File to be downloaded :' + fileName);

    const SSH_KEY = this.getValueFromConfigName('TNGD_CIMB_SFTP_KEY');
    const Client = require('ssh2-sftp-client');
    const TNGD_CIMB_IN = this.getValueFromConfigName('TNGD_CIMB_IN');
    const dst = fs.createWriteStream(TNGD_CIMB_IN + fileName);
    const remotePath = '/UTMB/SIT/REQ_FILE/CIMB/' + fileName;

    let config: { host: string; port: number; username: string; privateKey: any; };

    if (isProd) {
      config = {
        host: '47.254.201.24',
        port: 2222,
        username: 'UTMB_user_sbx',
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
    console.log('New TNGD-CIMB Inbound File Found To Download:' + fileName);
    // this.info('New Upload File Found :' + localFullPathWithFileName);
    client
      .connect(config)
      .then(async () => {
        console.log('New TNGD-CIMB Inbound File downloading to path :' + TNGD_CIMB_IN + fileName);

        await client
          .get(remotePath, dst)
          .then(async (response: any) => {
            this.info('New TNGD-CIMB Inbound File Download Response +' + JSON.stringify(response));
          })
          .catch(async (err: any) => {
            console.log('download_TNGD_CIMB_INBOUND_SFTP_File::SFTP Download Error :' + JSON.stringify(err));
            // this.error('SFTP Upload Error :' + JSON.stringify(err));
          });
      })
      .then((response: any) => {
        console.log('download_TNGD_CIMB_INBOUND_SFTP_File::Closing SFTP Download Connection...');
        // this.info('Closing SFTP Connection...');
        client.end();
      })
      .catch((err: { message: string; }) => {
        console.log("download_TNGD_CIMB_INBOUND_SFTP_File::"+err.message);
        this.error("download_TNGD_CIMB_INBOUND_SFTP_File::"+err.message);
      });
  }

  //========================DOWNLOAD TNGD-CIMB SFTP INBOUND FILE=================

//=========TNGD-CIMB-IN WATCHER========================================================
start_TNGD_CIMB_INBOUND_Watcher(path: string) {
    console.log('start_TNGD_CIMB_INBOUND_Watcher started...');
    const chokidar = require('chokidar');
    const INTERVAL = 10000;
    chokidar
      .watch(path, {
        persistent: false,

        ignoreInitial: false,
        followSymlinks: true,
        cwd: path,
        disableGlobbing: false,

        usePolling: true,
        interval: INTERVAL,
        binaryInterval: INTERVAL,
        alwaysStat: false,
        depth: 1,
        awaitWriteFinish: {
          stabilityThreshold: INTERVAL,
          pollInterval: INTERVAL,
        },

        ignorePermissionErrors: true,
        atomic: true,
      })
      .on('add', async (fileName: string) => {
        console.log('New TNGD-CIMB-INBOUND File  Detected : ' + fileName);
        this.info('New TNGD-CIMB-INBOUND File  Detected : ' + fileName);
        

    // let splitOriginalFileNameArray = fileName.split("_");
    // let dateInOriginalFileName = splitOriginalFileNameArray[3];
    // let sequenceInOriginalFileName = splitOriginalFileNameArray[5];
    //  sequenceInOriginalFileName = sequenceInOriginalFileName.split('.')[0];
    // let modifiedFileName ="H2HAPS32577" + dateInOriginalFileName + "0" + sequenceInOriginalFileName+".PGP";


   

    if(fs.existsSync(this.getValueFromConfigName('TNGD_CIMB_IN_PROCESSED') + fileName)){
      console.log("File Already Processed :",this.getValueFromConfigName('TNGD_CIMB_IN') + fileName);

    } 
    else{
      it = this.generateFileSequenceNumber(1, 2000, 1);
      let sequenceObject = await this.getNewSequenceNumber();
      console.log('Processing New TNGD-CIMB-INBOUND File : ' + fileName);
       await this.createLog(
          fileName,
          'TNGD',
          'UTMB',
          'NEW TNGD FILE',
          'New TNGD Input File Found',
          path + fileName,
          this.getValueFromConfigName('TNGD_CIMB_IN') + fileName,
          'create log error',
          sequenceObject.encrypt_file_name
          
        );
        this.decrypt_TNGD_CIMB_INBOUND(path, fileName, sequenceObject);
    }

       
      });
  }


  ///=====================TNGD-CIMB-IN DECRYPT============================================
  async decrypt_TNGD_CIMB_INBOUND(path: string, fileName: string, sequenceObject: any) {
    let certName: string;
    if (isProd) {
      certName = 'PROD-TNGD-CIMB-DECRYPT-KEY';
    } else {
      certName = 'UAT-TNGD-CIMB-DECRYPT-KEY';
    }
    const decryptionPrivateKeyArmored = await this.certsService.getCertByName(
      certName,
    );

    //console.log("Decryption key :"+decryptionPrivateKeyArmored.cert);

    console.log('decrypt_TNGD_CIMB_INBOUND::DECRYPTING FILE :' + fileName);
    this.info('decrypt_TNGD_CIMB_INBOUND::DECRYPTING FILE :' + fileName);

    const passphrase = 'Kritya@123_';

    const decryptionKey = await openpgp.decryptKey({
      privateKey: await openpgp.readPrivateKey({
        armoredKey: decryptionPrivateKeyArmored.cert,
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

    await new Promise((r) => setTimeout(r, 5000));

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

    const dataToBeDecryptedInPGPFormat = fs.readFileSync(
      this.getValueFromConfigName('TNGD_CIMB_IN_PROCESSED') + fileName,
    );

    // console.log(
    //   'data to be decrypted in pgp format :' + dataToBeDecryptedInPGPFormat,
    // );

    const encryptedMessage = await openpgp.readMessage({
      binaryMessage: dataToBeDecryptedInPGPFormat, // parse encrypted bytes
    });

    //console.log('actual encrypted message :' + encryptedMessage);

    const { data: decryptedData } = await openpgp.decrypt({
      message: encryptedMessage,
      decryptionKeys: decryptionKey, // decrypt with password
      config: { allowInsecureDecryptionWithSigningKeys: true },
    });

    //console.log('decrypted message :' + Buffer.from(decryptedData).toString()); // Uint8Array([0x01, 0x01, 0x01])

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

    fs.writeFileSync(
       sequenceObject.current_date_folder +
        sequenceObject.decrypt_file_name,
      Buffer.from(decryptedData).toString(),
    );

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

    this.modify_TNGD_CIMB_INPUT_fileAndEncrypt(sequenceObject.current_date_folder +
       sequenceObject.decrypt_file_name, sequenceObject);
    return Buffer.from(decryptedData).toString();
  }

  ///==============TNGD-CIMB-INBOUND DECRYPT================================================================



///========================================TNGD-CIMB-INBOUND ENCRYPTION============================================
  async encrypt_TNGD_CIMB_INBOUND(sequenceObject:any) {

       console.log("inside encrypt_TNGD_CIMB_INBOUND...");

       let modifiedDecryptFileNameWithPath =  sequenceObject.current_date_folder + sequenceObject.modified_decrypt_file_name;
       let encryptFileNameWithPath = sequenceObject.current_date_folder + sequenceObject.encrypt_file_name;
  
       console.log("Modified Decrypt File Name With Path: " + modifiedDecryptFileNameWithPath);
       console.log("Encrypted File Name With Path: " + encryptFileNameWithPath);
        let moment = moment_tz().tz('Asia/Kuala_Lumpur');

let encryptionPublicKeyArmored = `-----BEGIN PGP PUBLIC KEY BLOCK-----
Version: GnuPG v2.0.22 (GNU/Linux)

mQENBF7V8ZgBCAC/6qZ1NVzCdztnucmWx2Dj0iYGZkUQUoLnifWwzbMsMCNiMnjv
U90g/3ybN2YLOYaIX3G8tlm/m2Zid+OIwHVRT8iRrb53fOcl9gzEAQ/CAWTCsuyJ
mb6zznbxoweFVbFueeNkUK5+rYkslwy2vacdsiI51s1MXRVavMHLTtC2bDbw/t/j
91FqW7dlHFjO/vXq0wvYB6fqt5E6dTBOj3D6B+zQT6qQL02KXG+3eHOnlMTt56cA
vyNaNR3bUK4zGMIwcbo/cu7NP7dK0f2Vo7dyaJj+Oc7/g95jq9hEJHpKAzERmito
QmjQtHzfcbhu53L+MOUreyfw0iMCcouqayO1ABEBAAG0MmNpbWJzZmd1YXQgKENJ
TUJTRkdVQVQgS0VZKSA8ZXNiX3N1cHBvcnRAY2ltYi5jb20+iQE5BBMBAgAjBQJe
1fGYAhsDBwsJCAcDAgEGFQgCCQoLBBYCAwECHgECF4AACgkQ0cKEcL5TK0mtuQgA
veUQZscKcVm4mB0W2MTXoHEohRlK5KKCBQOU/b0JONmr/FaZ0gCf/WcFzJYCsSHO
AfkbTEvAMlRdAI+dVSvfVDWP2UKUfBeQewYvdlKcPhff3MST5hzFiQynNLZfiJKf
R9ATa2nMJczp4KPxnYmoaldJZ77kuOsQpYKL+bh7zWXtS+lC17sqTh+PgfuYNl14
L4q5itq3l6SjbV10rNWBszOxGUvdr7IpYo/wjMaI/XjqlQuYrfiGialSqKzi62tW
dtuRVynvaZC24tK2KsgIbDXz+dFZcWuWBxsO6GZNovWwbDS9JNegtzdGs/cqniqn
lqpOrg6gdeLn5934UBgrurkBDQRe1fGYAQgAt8cJLCjJHLCPIjHa0GxTwgW0OVCg
OF2KPRyJ4d5CVhJax7knAkut9qSg5a0uNOlZkiYDEeMq+EagV/kpSmqNQKPrhl6G
6GZDQHA1I5SHbBXWAAMsvXwdk++DX8rZVl3D9/z+MTKhNo9s3tRZxkszbZt+bFqx
fxYtbdXYD4sHEzWjFFgXaGgB+i0PTS5l5Ven8XDOFowkSUw0wCVdf6/1vw+32Cub
2BvyOCMKgyBmgwu86KJ2TfcAPf+bhqo+ATjcpIHif3Ax6QILFRnYDcKUoWDW4+6S
5TxBSHARyPSN2ALe6uHXHJ1W3v3LuJtXXw85B5Yt42j2Aq+F6FDqm7nIeQARAQAB
iQEfBBgBAgAJBQJe1fGYAhsMAAoJENHChHC+UytJ0pUH/3iIwsz8YcasNGV2Suz3
JWu0VVNRfQ9CznxHWh0TgiiACPS4U343Od2q6TUKUyeRB6HKxhvclReYfICB8sqK
drsB/UKGAfarsCwWEUpwqRLa3T1uXCy2uHKSki0rf/tdsb7eR40vTq/6CI57Mlrp
jA9hbMi0BGPlNijI2YLHLcFfNXy4haxAcYnQmm4Io47ObwxlOLkjt+uFpNrBPZzS
lKA8PEl/C+w8UhFSNAhHFZ6rWXy3fSEeqSIReW85PdTtUKTWZZq30E/tUCMEr9Om
rT4qEy+ZYxeZLfsngCyrVpjfIkRR2DF+drsi/S4N22rgdl7sz/cOWvG+y8Y1EOVE
cLM=
=tot2
-----END PGP PUBLIC KEY BLOCK-----`;
    const encryptionKey = await openpgp.readKey({
      armoredKey: encryptionPublicKeyArmored,
    });


    



    const plainData = fs.readFileSync(
      modifiedDecryptFileNameWithPath,
    );

    console.log("Data to be encrypted: ", plainData.toString());

    const binaryMessage = await openpgp.createMessage({
      binary: new Uint8Array(plainData),
    });

    const encryptedPGPMessage = await openpgp.encrypt({
      message: binaryMessage, // input as Message object
      encryptionKeys: encryptionKey,
      format: 'armored',
    });

    fs.writeFileSync(
      encryptFileNameWithPath,
      encryptedPGPMessage,
    );

    await this.logService.updateLog({
      file_name:sequenceObject.encrypt_file_name,  
      from: 'UTMB',
      to: 'CIMB',
      status: 'ENCRYPTED',
      description: 'Encrypted The TNGD Input File',
      source_path_with_file_name:
        modifiedDecryptFileNameWithPath,
      target_path_with_file_name:
        encryptFileNameWithPath ,
      encrypted_date: moment.format('YYYY-MM-DD HH:mm:ss'),
      updated_date: moment.format('YYYY-MM-DD HH:mm:ss'),
    });

   let isMoved =  this.moveFolder( encryptFileNameWithPath , this.getValueFromConfigName('TNGD_UTMB_CIMB_IN') + sequenceObject.encrypt_file_name )
   try{
    if (isMoved) {
        console.log(
          'Moved Encrypted File To :' +
            this.getValueFromConfigName('TNGD_UTMB_CIMB_IN') +
            sequenceObject.encrypt_file_name,
        );
        this.info(
          'Moved Encrypted File To :' +
            this.getValueFromConfigName('TNGD_UTMB_CIMB_IN') +
            sequenceObject.encrypt_file_name,
        );

        let moment = moment_tz().tz('Asia/Kuala_Lumpur');

        await this.logService.updateLog({
          file_name: sequenceObject.encrypt_file_name,
          from: 'TNGD',
          to: 'UTMB',
          status: 'MOVED ENCRYPTED FILE',
          description: 'TNGD Input File Moved To TNGD_UTMB_CIMB_IN After UTMB Encryption',
          source_path_with_file_name: encryptFileNameWithPath,
          target_path_with_file_name:
            this.getValueFromConfigName('TNGD_UTMB_CIMB_IN') + sequenceObject.encrypt_file_name,
          moved_date: moment.format('YYYY-MM-DD HH:mm:ss'),
          updated_date: moment.format('YYYY-MM-DD HH:mm:ss'),
        });
        this.upload_TNGD_INBOUND_TO_CIMB(this.getValueFromConfigName('TNGD_UTMB_CIMB_IN') + sequenceObject.encrypt_file_name, sequenceObject);
      } else {
        console.log(
          'Failed to move file to :' +
            this.getValueFromConfigName('TNGD_UTMB_CIMB_IN') +
            encryptFileNameWithPath,
        );
        this.info(
          'Failed to move file to :' +
            this.getValueFromConfigName('TNGD_UTMB_CIMB_IN') +
            encryptFileNameWithPath,
        );

        let moment = moment_tz().tz('Asia/Kuala_Lumpur');

        await this.logService.updateLog({
          file_name: sequenceObject.encrypt_file_name,
          from: 'TNGD',
          to: 'UTMB',
          status: 'FAILED',
          description: 'FAILED: To Move TNGD Input File To TNGD_UTMB_CIMB_IN After UTMB Encryption',
          source_path_with_file_name: encryptFileNameWithPath,
          target_path_with_file_name:
             this.getValueFromConfigName('TNGD_UTMB_CIMB_IN') + sequenceObject.encrypt_file_name,
          failed_date: moment.format('YYYY-MM-DD HH:mm:ss'),
          updated_date: moment.format('YYYY-MM-DD HH:mm:ss'),
        });
      }



   }
   catch(error){

    console.log(" Error while loggin of UTMB Encrypted file move :"+error);
    return;

   }
      

    // await this.upload_TNGD_INBOUND_TO_CIMB(this.getValueFromConfigName('TNGD_UTMB_CIMB_IN') + sequenceObject.encrypt_file_name,
    //  sequenceObject);
   // console.log("Encrypted Message :",encryptedPGPMessage)

   console.log("Encrypted Message  Successfully:");


    return encryptedPGPMessage;
  }
///========================================TNGD-CIMB-INBOUND ENCRYPTION============================================


///========================================TNGD-CIMB-INBOUND UPLOAD============================================
 async upload_TNGD_INBOUND_TO_CIMB(
    localFullPathWithFileName: string,
    sequenceObject:any
  ) {
    console.log("Called upload_TNGD_INBOUND_TO_CIMB...");
    let fileName = sequenceObject.encrypt_file_name;
    let remotePath = '/Inbound/'+fileName;
    // console.log('SFTP remotePath :' + localFullPathWithFileName);
    // console.log('localFile :' + fileName);
    this.info('localFullPathWithFileName :' + localFullPathWithFileName);
    this.info('localFile :' + fileName);
    this.info('remotePath :' + remotePath);

    
    const SSH_KEY = this.getValueFromConfigName('CIMB_SSH_KEY');
    const Client = require('ssh2-sftp-client');

    let config;

    if (isProd) {
      config = {
        host: 'esbssp.cimb.com',
        port: 6039,
        username: 'UTMB1',
        privateKey: fs.readFileSync(SSH_KEY),
      };
    } else {
      config = {
        host: 'uatesbssp.cimb.com',
        port: 6039,
        username: 'UTMB1',
        privateKey: fs.readFileSync(SSH_KEY),
      };
    }

    
    const client = new Client();
    console.log('New TNGD Inbound Upload File Found to CIMB Inbound :' + localFullPathWithFileName);
    client
      .connect(config).
      //  then(async () => {
      //   return client.mkdir(remotePath, false);
      // })
      then(async () => {
        console.log('CIMB SFTP Inbound Uploading Path :' + remotePath + '/' + fileName);
        // this.info('uploading to path :' + remotePath + '/' + fileName);

        return await client
          .put(
            fs.readFileSync(localFullPathWithFileName),
            remotePath,
          )
          .then(async (response) => {
             console.log('SFTP Inbound Upload Response :+' + JSON.stringify(response));

            let moment = moment_tz().tz('Asia/Kuala_Lumpur');
            await this.logService.updateLog({
              file_name: fileName,
              from: 'UTMB',
              to: 'CIMB',
              status: 'UPLOADED',
              description: 'Uploaded The TNGD Input File To CIMB SFTP Inbound',
              source_path_with_file_name: localFullPathWithFileName,
              target_path_with_file_name: remotePath + '/' + fileName,
              uploaded_date: moment.format('YYYY-MM-DD HH:mm:ss'),
              updated_date: moment.format('YYYY-MM-DD HH:mm:ss'),
            });

            this.info('SFTP Upload To CIMB Inbound +' + JSON.stringify(response));
            this.mailService.sendUploadNotification(
              'TNGD Input File : ' + fileName + ' Uploaded',
              fileName,
              moment.format('YYYY-MM-DD HH:mm:ss'),
              'TNGD Input File : ' +
                fileName +
                ' Has Been Uploaded To CIMB',
            );
          })
          .catch(async (err) => {
            console.log('CIMB Inbound SFTP Upload Error :' + JSON.stringify(err));
            let moment = moment_tz().tz('Asia/Kuala_Lumpur');

            await this.logService.updateLog({
              file_name: fileName,
              from: 'UTMB',
              to: 'CIMB',
              status: 'FAILED',
              description:
                'FAILED To Upload The TNGD Input File To CIMB SFTP Inbound',
              source_path_with_file_name: localFullPathWithFileName,
              target_path_with_file_name: remotePath + '/' + fileName,
              uploaded_date: moment.format('YYYY-MM-DD HH:mm:ss'),
              updated_date: moment.format('YYYY-MM-DD HH:mm:ss'),
            });

            // this.error('SFTP Upload Error :' + JSON.stringify(err));
          });
      })
      .then(() => {
        console.log('upload_TNGD_INBOUND_TO_CIMB::Closing SFTP Connection...');
        // this.info('Closing SFTP Connection...');

        client.end();
      })
      .catch((err) => {
        console.log('upload_TNGD_INBOUND_TO_CIMB::Final Catch :'+err.message);
        console.log(err.message);
        this.error(err.message);
      });
  }
///========================================TNGD-CIMB-INBOUND UPLOAD============================================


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


  ///=====================TNGD-CIMB-IN DECRYPT============================================

  async createLog(
    original_file_name: string,
    from: string,
    to: string,
    status: string,
    description: string,
    source_path_with_file_name: string,
    target_path_with_file_name: string,
    errorMessage: string,
    file_name: string
  ) {
    let moment = moment_tz().tz('Asia/Kuala_Lumpur');

    const log = {
      file_name,
      original_file_name,
      from,
      to,
      status,
      progress: 0,
      description,
      created_date: moment.format('YYYY-MM-DD HH:mm:ss'),
      updated_date: moment.format('YYYY-MM-DD HH:mm:ss'),
      source_path_with_file_name,
      target_path_with_file_name,
    };

    console.log("createdLog:: log :", log);

    try {
      await this.logService.createLog(log);
    } catch (error) {
      console.log(errorMessage + ' : ' + error);
      this.error(errorMessage + ' : ' + error);
    }
  }
//=========TNGD-CIMB-IN WATCHER========================================================



///===========GET CIMB SFTP OUTBOUND FILES TO UTMB========================================================================================================================
@Cron('0 */2 * * * *')
  get_Outbound_Response_Files_From_CIMB() {
    //appService.testMessage(data.file.filename);

    let config;
    const SSH_KEY = this.getValueFromConfigName('CIMB_SSH_KEY');
    //console.log('SSH_KEY :' + SSH_KEY);

    const Client = require('ssh2-sftp-client');
    console.log('get_Outbound_Response_Files_From_CIMB');

    if (isProd) {
      config = {
        host: 'esbssp.cimb.com',
        port: 6039,
        username: 'UTMB1',
        privateKey: fs.readFileSync(SSH_KEY),
      };
    } else {
      config = {
        host: 'uatesbssp.cimb.com',
        port: 6039,
        username: 'UTMB1',
        privateKey: fs.readFileSync(SSH_KEY),
      };
    }

    const client = new Client();
    const CIMB_RESPONSE = this.getValueFromConfigName('CIMB-TNGD-H2H-RESPONSE');
    console.log('CIMB-TNGD-H2H-RESPONSE : ' + CIMB_RESPONSE);

    try {
      client
        .connect(config)
        .then(async () => {
          return await client
            .list('/Outbound')
            .then((response) => {
              response.forEach(async (file) => {
                console.log('Reseponse File Name : ' + file.name);

                // let downloadStatus = await this.logService.isItAlreadyDownloaded("DNW000005253520230310004RCVD.xml.pgp");
                try {
                  fs.accessSync(
                    this.getValueFromConfigName('CIMB-TNGD-H2H-RESPONSE') + file.name,
                  );
                  console.log(
                    'Response File Already Downloaded Based On File : ' +
                      file.name,
                  );
                } catch (error) {
                  let downloadStatus = await this.logService.isIt_H2H_Response_Downloaded(file.name);
                  let log = await this.logService.get_log_with_original_file_name(
                  file.name.split('.')[0],
                  );


                  if(log){
                    let originalFileNameWithoutExtension = log.original_file_name.split('.')[0];
                    let uploadedOriginalFileName = originalFileNameWithoutExtension + '.' + file.name.split('.')[1]+'.pgp';


                     if(fs.existsSync(this.getValueFromConfigName('CIMB-TNGD-H2H-RESPONSE-UPLOADED')+uploadedOriginalFileName)){
                         console.log("STNGD H2H Response File Already Downloaded, Decrypted And Uploaded :"+uploadedOriginalFileName);
                         downloadStatus = true;
                     }
                     else{
                      downloadStatus = false;
                     }

                  }
                  
                  if (downloadStatus == false) {
                    await this.download_TNGD_CIMB_H2H_Response_File(file.name);
                  } else {
                    console.log(
                      'Response File Already Downloaded : ' +
                        file.name,
                    );
                  }
                }
              });

              client.end();
              console.log('Close SFTP Connections...');
            })
            .catch((err) => {
              console.log('SFTP List Error :' + JSON.stringify(err));
              client.end();
            });
        })
        .catch((err) => {
          console.log('Error: SFTP Download Connection...' + err);
          console.error(err.message);
          client.end();
        });
    } catch (error) {
      client.end();
      console.log('SFTP ERROR : ' + error);
    }



  }
///===========GET CIMB SFTP OUTBOUND FILES TO UTMB========================================================================================================================


///======================DOWNLOAD H2H RESPONSE FILE FROM CIMB================================================================================================================


  async download_TNGD_CIMB_H2H_Response_File(fileName: string) {
    this.info('SFTP File to be downloaded ::download_TNGD_CIMB_H2H_Response_File :' + fileName);

    const SSH_KEY = this.getValueFromConfigName('CIMB_SSH_KEY');
    const Client = require('ssh2-sftp-client');
    const CIMB_RESPONSE = this.getValueFromConfigName('CIMB-TNGD-H2H-RESPONSE');
    const dst = fs.createWriteStream(CIMB_RESPONSE + fileName);
    const remotePath = '/Outbound/' + fileName;

    let config;

    
    if (isProd) {
      config = {
        host: 'esbssp.cimb.com',
        port: 6039,
        username: 'UTMB1',
        privateKey: fs.readFileSync(SSH_KEY),
      };
    } else {
      config = {
        host: 'uatesbssp.cimb.com',
        port: 6039,
        username: 'UTMB1',
        privateKey: fs.readFileSync(SSH_KEY),
      };
    }

    const client = new Client();
    console.log('New H2H Response  File Found :: download_TNGD_CIMB_H2H_Response_File :' + fileName);
    // this.info('New Upload File Found :' + localFullPathWithFileName);
    client
      .connect(config)
      .then(async () => {
        console.log('downloading to path :: download_TNGD_CIMB_H2H_Response_File :' + CIMB_RESPONSE + fileName);
        // this.info('uploading to path :' + remotePath + '/' + fileName);

        await client
          .get(remotePath, dst)
          .then(async (response) => {
            // console.log('SFTP Upload Response +' + JSON.stringify(response));
            this.info('SFTP Download H2H Response :: download_TNGD_CIMB_H2H_Response_File:' + JSON.stringify(response));

          })
          .catch(async (err) => {
            console.log('SFTP Download Error :: download_TNGD_CIMB_H2H_Response_File :' + JSON.stringify(err));
            // this.error('SFTP Upload Error :' + JSON.stringify(err));
          });
      })
      .then((response) => {
        console.log('Closing SFTP Download Connection :: download_TNGD_CIMB_H2H_Response_File :');
        // this.info('Closing SFTP Connection...');
        client.end();
      })
      .catch((err) => {
        console.log('download_TNGD_CIMB_H2H_Response_File : ERROR :');
        console.log(err.message);
        this.error(err.message);
      });
  }




///===========GET CIMB SFTP OUTBOUND FILES TO UTMB========================================================================================================================
@Cron('0 */3 * * * *')
  get_Outbound_Error_Response_Files_From_CIMB() {
    //appService.testMessage(data.file.filename);

    let config;
    const SSH_KEY = this.getValueFromConfigName('CIMB_SSH_KEY');
    //console.log('SSH_KEY :' + SSH_KEY);

    const Client = require('ssh2-sftp-client');
    console.log('get_Outbound_Error_Response_Files_From_CIMB');

    if (isProd) {
      config = {
        host: 'esbssp.cimb.com',
        port: 6039,
        username: 'UTMB1',
        privateKey: fs.readFileSync(SSH_KEY),
      };
    } else {
      config = {
        host: 'uatesbssp.cimb.com',
        port: 6039,
        username: 'UTMB1',
        privateKey: fs.readFileSync(SSH_KEY),
      };
    }

    const client = new Client();
    const CIMB_RESPONSE = this.getValueFromConfigName('CIMB-TNGD-H2H-RESPONSE');
    console.log('CIMB-TNGD-H2H-RESPONSE : ' + CIMB_RESPONSE);

    try {
      client
        .connect(config)
        .then(async () => {
          return await client
            .list('/Error')
            .then((response) => {
              response.forEach(async (file) => {
                console.log('Error Reseponse File Name : ' + file.name);

                // let downloadStatus = await this.logService.isItAlreadyDownloaded("DNW000005253520230310004RCVD.xml.pgp");
                try {
                  fs.accessSync(
                    this.getValueFromConfigName('CIMB-TNGD-H2H-RESPONSE') + file.name,
                  );
                  console.log(
                    'Error Response File Already Downloaded Based On File : ' +
                      file.name,
                  );
                } catch (error) {
                  let downloadStatus = await this.logService.isIt_H2H_Error_Response_Downloaded(file.name);

                  let log = await this.logService.get_log_with_original_file_name(
                  file.name.split('.')[0],
                  );

                  if(log){
                    let originalFileNameWithoutExtension = log.original_file_name.split('.')[0];
                    let uploadedOriginalFileName = originalFileNameWithoutExtension + '.' + file.name.split('.')[1]+'.pgp';


                   if(fs.existsSync(this.getValueFromConfigName('CIMB-TNGD-H2H-RESPONSE-UPLOADED')+uploadedOriginalFileName)){
                     console.log("STNGD H2H Error Response File Already Downloaded, Decrypted And Uploaded :"+uploadedOriginalFileName);
                     downloadStatus = true;
                   }
                  }
                  
                  if (downloadStatus == false) {
                    await this.download_TNGD_CIMB_H2H_Error_Response_File(file.name);
                  } else {
                    console.log(
                      'Error Response File Already Downloaded : ' +
                        file.name,
                    );
                  }
                }
              });

              client.end();
              console.log('Error Response Watcher : Close SFTP Connections...');
            })
            .catch((err) => {
              console.log('Error Response Watcher: SFTP List Error :' + JSON.stringify(err));
              client.end();
            });
        })
        .catch((err) => {
          console.log('Error Response Watcher: SFTP Download Connection...' + err);
          console.error(err.message);
          client.end();
        });
    } catch (error) {
      client.end();
      console.log('Error Response Watcher : SFTP ERROR ' + error);
    }



  }
///===========GET CIMB SFTP OUTBOUND FILES TO UTMB========================================================================================================================


///======================DOWNLOAD H2H RESPONSE FILE FROM CIMB================================================================================================================


  async download_TNGD_CIMB_H2H_Error_Response_File(fileName: string) {
    this.info('SFTP File to be downloaded ::download_TNGD_CIMB_H2H_Error_Response_File :' + fileName);

    const SSH_KEY = this.getValueFromConfigName('CIMB_SSH_KEY');
    const Client = require('ssh2-sftp-client');
    const CIMB_RESPONSE = this.getValueFromConfigName('CIMB-TNGD-H2H-RESPONSE');
    const dst = fs.createWriteStream(CIMB_RESPONSE + fileName);
    const remotePath = '/Error/' + fileName;

    let config;

    
    if (isProd) {
      config = {
        host: 'esbssp.cimb.com',
        port: 6039,
        username: 'UTMB1',
        privateKey: fs.readFileSync(SSH_KEY),
      };
    } else {
      config = {
        host: 'uatesbssp.cimb.com',
        port: 6039,
        username: 'UTMB1',
        privateKey: fs.readFileSync(SSH_KEY),
      };
    }

    const client = new Client();
    console.log('New H2H Error Response  File Found :: download_TNGD_CIMB_H2H_Error_Response_File :' + fileName);
    // this.info('New Upload File Found :' + localFullPathWithFileName);
    client
      .connect(config)
      .then(async () => {
        console.log('downloading to path :: download_TNGD_CIMB_H2H_Error_Response_File :' + CIMB_RESPONSE + fileName);
        // this.info('uploading to path :' + remotePath + '/' + fileName);

        await client
          .get(remotePath, dst)
          .then(async (response) => {
            // console.log('SFTP Upload Response +' + JSON.stringify(response));
            this.info('SFTP Download H2H Error Response :: download_TNGD_CIMB_H2H_Error_Response_File:' + JSON.stringify(response));

          })
          .catch(async (err) => {
            console.log('SFTP Download Error Response :: download_TNGD_CIMB_H2H_Error_Response_File :' + JSON.stringify(err));
            // this.error('SFTP Upload Error :' + JSON.stringify(err));
          });
      })
      .then((response) => {
        console.log('Closing SFTP Download Connection :: download_TNGD_CIMB_H2H_Error_Response_File :');
        // this.info('Closing SFTP Connection...');
        client.end();
      })
      .catch((err) => {
        console.log('download_TNGD_CIMB_H2H_Error_Response_File : ERROR :');
        console.log(err.message);
        this.error(err.message);
      });
  }



///======================DOWNLOAD H2H RESPONSE FILE FROM CIMB================================================================================================================

///======================START CIMB TNGD H2H RESPONSE FOLDER WATCHER===========================================


  start_CIMB_TNGD_H2H_RESPONSE_Watcher(path: string) {
    const chokidar = require('chokidar');
    const INTERVAL = 20000;
    chokidar
      .watch(path, {
        persistent: false,

        ignoreInitial: false,
        followSymlinks: true,
        cwd: path,
        disableGlobbing: false,

        usePolling: true,
        interval: INTERVAL,
        binaryInterval: INTERVAL,
        alwaysStat: false,
        depth: 1,
        awaitWriteFinish: {
          stabilityThreshold: INTERVAL,
          pollInterval: INTERVAL,
        },

        ignorePermissionErrors: true,
        atomic: true,
      })
      .on('add', async (fileName) => {
        console.log('New TNGD H2H Response File Found : ' + fileName);
        this.info('New TNGD H2H Response File Found : ' + fileName);
        const { birthtime } = fs.statSync(path + fileName);

        console.log('created time : ' + birthtime);

        let log = await this.logService.get_log_with_original_file_name(
          fileName.split('.')[0],
        );

        if(log){
          let originalFileNameWithoutExtension = log.original_file_name.split('.')[0];
          let uploadedOriginalFileName = originalFileNameWithoutExtension + '.' + fileName.split('.')[1]+'.pgp';

          if(fs.existsSync(this.getValueFromConfigName('CIMB-TNGD-H2H-RESPONSE-UPLOADED')+uploadedOriginalFileName)){
            console.log("TNGD H2H Response File Already Decrypted And Uploaded :"+this.getValueFromConfigName('CIMB-TNGD-H2H-RESPONSE-UPLOADED')+uploadedOriginalFileName);
            return;
          }
        }
        
        //if(fileName.startsWith('H2HAPS3257720220810')){

            console.log("Processing New Response File : " + fileName);
            await this.process_TNGD_CIMB_ResponseFile(path, fileName);

        //}
      });
  }

///======================START CIMB TNGD H2H RESPONSE FOLDER WATCHER===========================================


////======================PROCESS RESPONSE FILES===============================================================
async process_TNGD_CIMB_ResponseFile(path: string, fileName: string) {
    const fileExtension = fileName.substring(fileName.lastIndexOf('.') + 1);
    console.log('Processing new response path : ' + path);
    console.log('Processing new response file : ' + fileName);
    this.info('Processing new response file : ' + fileName);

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
  }


///============================================================================================================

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
//====================================================================================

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

      const decryptionPrivateKeyArmored = await this.certsService.getCertByName(
        certName,
      );

      const passphrase = 'Kritya@123_';

      const decryptionKey = await openpgp.decryptKey({
        privateKey: await openpgp.readPrivateKey({
          armoredKey: decryptionPrivateKeyArmored.cert,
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
    let encryptionPublicKeyArmored = `-----BEGIN PGP PUBLIC KEY BLOCK-----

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
    let ftpLocation = '/UTMB/SIT/RES_FILE/CIMB/';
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

    let config;

    if (isProd) {
      config = {
        host: '47.254.201.24',
        port: 2222,
        username: 'UTMB_user_sbx',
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
          remotePath + '/' + fileName,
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
          target_path_with_file_name: remotePath + '/' + fileName,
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

getValueFromConfigName(configName: string): string {
    return this.configService.get<string>(configName);
  }
  info(message: string): void {
    this.logger.info(message);
  }
  error(message: string): void {
    this.logger.error(message);
  }

///===========================================================================================================
async modify_TNGD_CIMB_INPUT_fileAndEncrypt(fileNameWithPath, sequenceObject:any){


  //fileNameWithPath = '/Users/rangaswamy/workspace/kritya-projects/UTMB/TNGD-CIMB/test/TNGD_CIMB/TNGD_CIMB_IN_PROCESSED/20220808/H2HAPS3257720220808012.txt'
  console.log("inside modify_TNGD_CIMB_INPUT_fileAndEncrypt");  
  const fs = require('fs');
  const readline = require('readline');
  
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

        let todaysDate = this.getTodaysDate();


        if(!line.startsWith('00')){
          if(line.startsWith('01')){
            console.log("todays date :"+this.getTodaysDate());
            line = line.replace(line.substring(47,55), this.getTodaysDate());
            line = line.replace(line.substring(2,7), '32577');
          }

            fs.appendFileSync(sequenceObject.current_date_folder + sequenceObject.modified_decrypt_file_name, line + '\n', 'utf-8', err => {
            if (err) {
                console.log("Error while writing to file :: modify_TNGD_CIMB_INPUT_file : " + err)
         }  });//appendFile end
        }
        
        
    });//on line end

    rl.on('close', async () => {
        let moment = moment_tz().tz('Asia/Kuala_Lumpur');
        console.log('Finished reading the file :: modify_TNGD_CIMB_INPUT_file');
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
        });
        await this.encrypt_TNGD_CIMB_INBOUND(sequenceObject);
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

//03 Jul 23 Mon Sun, 07 Aug, 2022

//09 Jul 23 Sun Fri, 12 Aug, 2022

getTodaysDate() {
    var d = new Date(),
      month = '' + (d.getMonth() + 1),
      day = '' + d.getDate(),
      year = d.getFullYear();

    if (month.length < 2) month = '0' + month;
    if (day.length < 2) day = '0' + day;
let folderName =  [day,month,year ].join('');



folderName = this.getCurrent_UAT_DATE_OBJECT([year,month,day].join('')).uatDateDDMMYYYY;

return folderName;
  }

  getTodaysDateYYYYMMDD() {
    var d = new Date(),
      month = '' + (d.getMonth() + 1),
      day = '' + d.getDate(),
      year = d.getFullYear();

    if (month.length < 2) month = '0' + month;
    if (day.length < 2) day = '0' + day;
let folderName =  [year,month,day].join('');
folderName = this.getCurrent_UAT_DATE_OBJECT([year,month,day].join('')).uatDateYYYYMMDD;

return folderName;
  }


  generateFileSequenceNumber(start = 1, end = 2000, step = 1) {
      let nextIndex = start;
      let iterationCount = 0;

      const rangeIterator = {
      next() {
          let result;
          if (nextIndex < end) {
              result = { value: nextIndex, done: false };
              nextIndex += step;
              iterationCount++;
             return result;
          }
          return { value: iterationCount, done: true };
      },
     };
  return rangeIterator;
}


async getNewSequenceNumber()  {

  let currentDateFolder = this.getValueFromConfigName('TNGD_CIMB_IN_PROCESSED') + this.getTodaysDateYYYYMMDD() + '/';

  if (!fs.existsSync(currentDateFolder)){
    fs.mkdirSync(currentDateFolder);
    it = this.generateFileSequenceNumber(1, 2000, 1);
    console.log('Folder Created Successfully.');   
  }

  let sequenceNumber = it.next().value;

      let str = "" + sequenceNumber
      let pad = "000"
      let finalSequenceNumber = pad.substring(0, pad.length - str.length) + str;

       let decryptedFileName = 'H2HAPS32577'+this.getTodaysDateYYYYMMDD()+finalSequenceNumber+'.txt'

      while(fs.existsSync(currentDateFolder + decryptedFileName)){

        console.log("Sequence File exist :", decryptedFileName);
        sequenceNumber = it.next().value;

        str = "" + sequenceNumber
        finalSequenceNumber = pad.substring(0, pad.length - str.length) + str;
        decryptedFileName = 'H2HAPS32577'+this.getTodaysDateYYYYMMDD()+finalSequenceNumber+'.txt' 
      }
      fs.closeSync(fs.openSync(currentDateFolder + decryptedFileName, 'w'));


      let sequenceObject = {
        sequence_number: sequenceNumber,
        modified_sequence_number: finalSequenceNumber,
        decrypt_file_name : 'H2HAPS32577'+this.getTodaysDateYYYYMMDD()+finalSequenceNumber+'.txt',
        modified_decrypt_file_name: 'H2HAPS32577'+this.getTodaysDateYYYYMMDD()+finalSequenceNumber+'_modified.txt',
        encrypt_file_name: 'H2HAPS32577'+this.getTodaysDateYYYYMMDD()+finalSequenceNumber+'.PGP',
        current_date_folder: currentDateFolder
      };

      console.log("Sequence Object : " + sequenceObject);

      return sequenceObject;
}


getCurrent_UAT_DATE_OBJECT(currentDate){
  for (let i = 0; i < UAT_DATE_OBJECTS.length; i++) {
    if(currentDate == UAT_DATE_OBJECTS[i].currentDate){
       return UAT_DATE_OBJECTS[i];
    }
  }

  return null;
}




///===========================================================================================================

}


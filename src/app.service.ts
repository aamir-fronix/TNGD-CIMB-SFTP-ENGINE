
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
import { InjectQueue } from '@nestjs/bull';
import { Queue } from 'bull';
let BASE_PATH = '';

const openpgp = require('openpgp');
const fs = require('fs');
const isProd = true;
let it: any;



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


@Injectable()
export class AppService {




  constructor(
    // private readonly sftpClient: SftpClientService,
    private certsService: CertsService,
    @Inject(WINSTON_MODULE_PROVIDER) private readonly logger: Logger,
    private readonly configService: ConfigService,
    private readonly logService: LogsService,
    private readonly mailService: MailService,
    @InjectQueue('process-tngd-h2h-input-file-que') private readonly processInputFileQue: Queue,
    @InjectQueue('process-tngd-h2h-response-file-que') private readonly processResponseFileQue: Queue,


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
    const TNGD_CIMB_IN = this.getValueFromConfigName('TNGD_CIMB_IN');
    console.log('TNGD_CIMB_IN PATH : ' + TNGD_CIMB_IN);
    const TNGD_SFTP_INBOUND_PATH = this.getValueFromConfigName('TNGD-SFTP-INBOUND-PATH');

    try {
      client
        .connect(config)
        .then(async () => {
          return await client
            .list(TNGD_SFTP_INBOUND_PATH)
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
    const TNGD_SFTP_INBOUND_PATH = this.getValueFromConfigName('TNGD-SFTP-INBOUND-PATH');

    const remotePath = TNGD_SFTP_INBOUND_PATH +'/' + fileName;

    let config: { host: string; port: number; username: string; privateKey: any; };

    // HostName 47.254.216.47
    // User UTMB_user_prod
    // Port 2222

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
      console.log("Moving to Duplicate Folder :",this.getValueFromConfigName('TNGD_CIMB_IN_DUPLICATE') + fileName);
      this.info("File Already Processed :" + this.getValueFromConfigName('TNGD_CIMB_IN') + fileName);
      this.info("Moving to Duplicate Folder :" + this.getValueFromConfigName('TNGD_CIMB_IN_DUPLICATE') + fileName);
      this.moveFolder( this.getValueFromConfigName('TNGD_CIMB_IN') + fileName , this.getValueFromConfigName('TNGD_CIMB_IN_DUPLICATE') + fileName )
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

        let data = {path : path, fileName: fileName, sequenceObject};
          
           const job = await this.processInputFileQue.add('process-tngd-h2h-input-file',data, );
           console.log("=====================ADDED NEW FILE TO QUE ============:" +fileName);
    }

       
      });
  }


  ///=====================TNGD-CIMB-IN DECRYPT============================================

///=======================DIRECT DECRYPTION USING TERMINAL COMMAND WRAPPER==============================================================

// async direct_decryption_from_terminal(sourcePath, destinationPath,sequenceObject){

// const gpg = require("gpg")

// let privateKey=`-----BEGIN PGP PRIVATE KEY BLOCK-----

// lQdGBGO+RrgBEADAvBkuUJTyJuDy+AfKVV7s9Fn4xBuFmqHAeAX/BACwdUC+RuXo
// BwYDvPQc5/0iCBZnvXeWm/Fuxwf32WbrE6gNgDvZTp1qdqHwlnjgHdKaXqhPbYFq
// ICsu+jPeof3DOqT8YKUHEti/uWxDP+DzcVBNcKQUUqxhfLOnAp2Dlu9zRwV8bdHR
// AdgROZhxCe/MTZm/PuNPBGtFS2NUkb4FLp3+N0zVHuvKdIqRnT0Wve9gWrCrWonj
// v6GztybAXDexKj8utwgs1rNIyqyqJZVpiZPQfksePfgVjzXGXGSZF61sCvDA4q3p
// asOGduDKkYpOiw84nVtQRzdTMsKn+fi20Tpp/ulsIat+aqpYXL4JrOvl361m9lb6
// 13qQYAoL3TCg0xovEgBY1AtXfrbeY17572q9GP2LZU25/PyuaPXphW1wdlR+E0VM
// PEVUw8Y6kKix397ZLBrNBI0DsovpHq8cS9+26XHSNI+27n3ijhFfwpFJEc2sdLwn
// STKRtu795npY8qNcBOOUhsNDZPRjOqtBR+iDPfA4oZt5LK7dTjuRCtLfCl/zYq30
// 56Fw81JeZl0R/RnzEQsczkI4979ZoFe3HHdyBEzJ+mpx9fZixSUkmzchrJ4KTDaB
// ICAU2UApj23lmE+wQIZ7Hc5IfFCWMK7E1XkVBHCLLRDwZM8C7yw6sbgtAQARAQAB
// /gcDAjVTQ4mjBJus/00N73kZtsUhmKgA//CFzIsRNPspfOlAx52vLnKv3WYcFnLE
// 0SAp4ScqpCVeNL1BbjgOF3sYPTgoTj7QA52sssPgw/faXpsAe5fycr1eQAahCE4c
// eFpg94N2cf8iwcSbCfH+WJPwxoigUX/2hWlrj2mgQ6tIaLhsiyC6KLF3R2xpRy/a
// JXAmVXfGjlbKb2B7K+sEz0Hv6kBT5iZFDQcZ5PYV61alDcIB4Aw3RyiiHW4dytCn
// U/FzqKm/FoBirLBZL8Uno4FsFSf8Zjs8BDTKmA040jfKm5kPCHpqo4PcT2q29x2o
// 5L1vqm5EzvhiiK6npE2419AfkFbMj3/fq5EnhQ3ThAIUvbZLZ131g8C5LFQk0HIB
// 3PStV96ZaF2n7Lw3VA6VPzk7IPejhlU/nvlV3pGrA168Lh2cm27pZYv3D1ZbooW4
// +gYfg0sTXgOt6b8B0gDLARiK9pdbbTJfQxv3WZ3dppm/jPQZcBx7mB73u/SM/E+g
// doXTOfzSWozwI4qVgwSH9pj35j7quB/bGeupIbBkzZsP2QXM481RPRj/voOjBPDT
// hHyzqohblVYX+komEAHLeobYQpvf66ktqoOS136DA8ON6JZaXhBm5qZyYF9th+5C
// IlGqZv2B6V2zsw1PyfsrduGDnH+QW7ne8APeI/fmsVKmUN/GyxiFdOySaQc91dhu
// UvRGMJlQKhRXrv+1XgQWKZD2Z2f/V7GII+s54kdZDEh0gFdEjesy8SlO8gK+ac75
// MKuAidTgOzIVIdZYfll593PDqLH/wFsJM0rxvrP4gyec8MKOqFULejX8gtjDBLFr
// VoLfKiYkURfnu8OuCaA3pqBfHiyCeiyvBDuL9e7bHFSix7oocn3J1m8lHawQiyo1
// Wei8c5BoK5ad3cTV9ZTWQAL+fc3b+nD4VW8/IClNQCt7rdMwrC1+YLg7u0uIk/kI
// 08AqKDJ5vZS1mOzjhMVqSbXsQypaqN/Bun/4E0nAbzngtby/pM6q6rkgPrz9pFRk
// vbeVfNv15FZi/an8eBLjFi8uAHcOQ4FOIZNc5tKIXKnYQ9xx77UkPlHQrrT/SFf5
// PlbLv55wRI+T8BSLZ+S5D3I9uebieDc2PcZTAnR0paesltq6CSalVD7uPnRC/FKP
// xI4j49dujxn73dVG3HYi5R+/N5SSRIV9nzs5lmrz7z9Nyf5B52MspQfihc1bHgEC
// HwGriq1oNep2G75Vio6Poh+Qjzc5qfq8gVG9HCCVhGP7QvJi1lURCS3zpM8rvccy
// N2U3yLoEvPRj0X8YbOPlMjHYqX8yEDTtdldZDMctXHIT6N682h8u6t/zRPJlOHto
// k/J2RG0l3oylZn5CYq5pGsrLBg+NSje8jNtb99ipvIY4keLGrCg1zt7mrSJ++oMs
// uonV+K1u1spsab5K7KiaIH1lvklKQgjh5P9sGhH52WoJF0eBl81DRnO3BOJZZxYq
// EAMsw7297iXN/wRY1oXLNLPe7gaqrURyd6yE4g9oqD1HNOO0S7+dl5XxWs4c9NXz
// KFZ0X+SIaZMOO0MtURChWCwmVqH4TSqK6E9O/UZv+ivAEUGw1qGLFgPuTTOBWBmS
// 8sAH1BYiNfEFM5uig06A+5Tesh10uiYMlKYxB8TGOUGjDqFfxd5N8br0XV+0VgSd
// BpPwTY8jNRYHJUDhEonIF8bWILU1u5iIy9ebLam6zbGX7K+gtIeZ6d3AH6mt8J8H
// 7bdLnVIakK8g+EYRq0tqMKvsItF9yPPMJvYCJlkJ8qWWntRtbHPZE8S0OUpFUkVU
// IENIUklTVE9QSEVSIChVTklWRVJTQUwgVFJVU1RFRSkgPGplcmV0QHV0bWIuY29t
// Lm15PokCVAQTAQoAPhYhBKKys8ljkZPSdhCvmtzEY55AWJeGBQJjvka4AhsDBQkD
// wmcABQsJCAcCBhUKCQgLAgQWAgMBAh4BAheAAAoJENzEY55AWJeG0VIP/2dRhxVl
// gswhX5L5BQ8OUmPczSpggoQ/ZRSp/Tbji8JCt9oDt1qbJ3KwXRvR2eEtb8bPANsu
// FSBg5nSS8mlMcUOKSnFz6tXO9JPjfsRypn7lagx+ENwb8Lrc4C5hzE7HW4e87ejy
// XQLZco8nt7eIrWXCPU3kL9Edl6rgS8yNLpp3kYdXSKg/5Gv0By63nIaMkMU2Rrpo
// hTMZuC7R2Uw1IRkES/P4UNy7zgLIZCmJ3w3ftqNu+vgxJCUmPmfRCpdkBTj6ZXSO
// 8FJ1hqyBchGGkCupWf4poDslkqgyYaBy3rU/YEptIYvIFmCGqYnr3VxEfydC9j4i
// itvCZh6EWlrgJy75zJxLBmukuehyjF/WBpen9BRBCYAdaWm9JzmcCB78ORB+tlAe
// EMNQFKAJWi28R5NLAhy6M9TQ1yzm7Ofe2WGrSYcH9tpWLY3QWy/n7oIZknJt5mnF
// /AyyNlLVwqlrY2gJALHoeM9qTeTe76o1CUoCVma+9wsrOzdqPBQh3AIDwMUoX/Q+
// U5AnaVGFihcNyNovg38g9othSU8RDFCRFNVlPtQhOvwCi8A631t3yPnGGNy/IKxx
// XK+ydWjzXSI6tOI/NMrYC4PR9997UfBXjkv0EO94vwAYZrZmd9PFIInspJCKwCX9
// dnPB/Yqm6zqQF52jYnqdZOGwskq0Otnn8y5XnQdGBGO+RrgBEADJGPNrd0kZWV6i
// gs13JCOzZB/+FqjyfzytEZkNUEIg5i/vK9OzbTvHbcY3FdImauJI6fMC9y/UE/nX
// 38rz4cvUHAIWZcq3w6p4wuPdW5PKBD8KWx59iGZpZY/UM/VGuyHmCsdD/pIqsqoe
// Cg35XSe1N0BHQxrKikKqk06DyhL24HY44g6Jdl3jWNYMetS18OsQM0m4vXKeRDCZ
// Tc4rzdWTKibqfZFf1qyNbTwdSWRQFdhA0FeJGX/iP4F0s9bv2h0qpRjRGbUZ0fXN
// 3NMy1UXCgUj1z8i1KU5NUAEceCZgXR0wIPUKAgEs3685orPjsH82cCNx1ZE2L2ib
// lBEVnnf/ikAqhBfqit0/VIUxsqLKBPOMReFezqNEJkWHy3yAc9Dv2QB26iplMf1A
// zP0J8wjpcMmBAMLCyx8fTC6XSj9RKZDWgR8M+Gmki2L97JevaD37m3WEY6EJrZdV
// a9p+DEUx90gJqMFM/EZxMEV43RmNTk/WnUPROsaOClHn+qE7/3QSC2Du3OYzmZtQ
// q2Bddmx00br2Nw9f9xJ/PsUQj+h7ya1LHKmVVAuSXlkcfSCy27F1bwS4t+Nk4gN6
// lu2rWJqoxJlkM7jEO0fg3TBNvoflaktfqXL6ER4P3vsc3JXGmPm8vmMTg86okBCJ
// Bsc99DQoBVR67NVL+8Yw6chkPILdNQARAQAB/gcDApdsXyW8Mepl/5BVZdtgbtKc
// BZe8Z++nD3RMI/C57m6+25bm/37FzA9q6891QjNpBHT31V9KdWp3B10LZPpif7nV
// mPSsPsHgIFUdDGrY44OcrY3e0mISwcgzlls0HIUAlQdVmzOkw0VKUMlw12KU/TAi
// m3pYbTA9X+i1Tbgp43YAeYkoyX/5I8FELiBNCDji6ugdReM6CXJtN0dqllII7ogY
// RmTBY05AsS/t0SyuxObvKdmklYgt3SoHYbVva3Tp4l1pnMj9esUR9zBNwfHtO4oh
// khi3RNb1ZGeY45CaL4uwZPGglEayzgfQ86H4EwYYcSUVgNXiVL80yYmHyxa/mewo
// dUwstfokuiWmFqwpB0CbYpaNKEQ49dgNs2LU4I/tXec7mP56hUotnXG8+xDQZng3
// pwfr8ZEs8JJNqLN0ToTa53zk+uTIXlJHDQRZYEFq4HP9gZ96ymI5a7tHS0SHAlDD
// 82lkUaV/341Jl4BfaCybGN421KhAtOKmNX1GXyn6N5F3Sr4LeXjzA/cFi/5hCV8+
// C/8P6f+PYNzPL/Vg6+6eDxpUf1Wp9BTDmyyKOJSLLS2KEdFf1Vx7/fdG6Ep+elrc
// N7pT+JANjwAFaIX4Wi1XY6rY8ZqhkXLwFAf62A34NSd0wVaQ8W0p7AD4HGEtYGbG
// ThC/+Yfsec2bXmPhdbp72q9HQMxZuYppHn7Gugv5Ioa3FJE8C6xOHmtze6062IZi
// JJ6FawOAT1VefxbmSfiEUYVHzrE+KkpYHHIQgg56jmG9Vk9vEsMHlA5RvOxj4Ve3
// WIA2eqQMfIp2NMgSyoPa1mY1yIZ7GzbY0J1zSFkpCq5ClGZ3DZK+LzIetWwBgZCq
// ScFMbXiT2JuPr7r1w/ACkk2f/NY1ACuOedCLtaNaKHD5XwPFDVrc8X32dxi8Pm6o
// hWffqTQSSYQcD7/xYB9F4wBH9MI9olMiTJLJ0d8BGsV03A5nlMzFtC2d0qBwRnJ7
// 2fL9w2yblcZ4S8+pb6j2qpYqXmRO+vKkgXTm5dv+H5lmavvoIhZvYklyci2tzi71
// JJ2HVi2U1ctwOoXLljPxq9ncZ9ZIP9rhncVqKm5BSMFMDVAZnzGV/N5k0jnhArs6
// R4e3Mt4bMOAaOdale4pGAvAKPg7TedVIAFbZVpS7Appd0ktkTReNkaLY1V0eVHjR
// FMv9ytKYyJm6QKMc+CV6NEW7t6cwHz43r/YDWVeeMvOylxIGcAZShCxk3uTs3nmf
// HXHCKRWloZ3sXNd4mP6sIa9yB6tPpumHzU8lpFcrieov8D1Bu4WBBuzsEbnNCMud
// iVb4Tfv5bCMdRGoV0oY67AsSCJTTgfghGmRyohv9z6yswFoUa6Djgv9K+12Ncrqy
// 0jh5uKbiqzKigk/f19BFxnojyIHgFIyWcsFFLLeLBG1HKlLeLNoVh8P8Co/pHdb1
// SMr2L046OUAgIIDSXVNshsv0qS5haQLNMyFOV5DrEHdTuAXVn+CF2SWX+HNBtLEv
// vGvUKVdB970QpyrWE868qHyvpCxLrpt7ElML9oqxDZnxZF9SV/iT4j0kOMk8cu69
// prPOU+cktMVRxhyYQz0HqrNrFREMoYA8zr4rinJfhGRSYgvoik6DbneEUqzcy/Xr
// 7K/SK6wUiLoUujTG9oqGZ+cWMyaxERojo0xKkdvw/UlXL0dATjt8HGKFrrgWjQ7z
// i/vux5+ipw9HydeADBhh1asFVSox9SVDMD7lgf2XpqHSkIYU2WEDLfOaIZ7y1xVE
// DBiYTHU2TpiTRxaK9Ffs1NhZNGSJAjwEGAEKACYWIQSisrPJY5GT0nYQr5rcxGOe
// QFiXhgUCY75GuAIbDAUJA8JnAAAKCRDcxGOeQFiXhlGREACWDuoCwuTTlwxdO1dX
// 8t+D0YTeLWGXZbRhqfDVG9WKxhNCPo2HnnkFc+NHe1+W7lK9wiC4PhuiNzPPyXca
// Ra/dQwcCorne0qCJ9xqfootJjnoD+m4kI2xHEs+JUNCeXrrkK6cBhlaZ4iSn/1v9
// hUUQX22uzP8i1udeSURCh9QBN3Ap6qB62NHgouX1H4MJVVBAWpBof+EH9v5PDtNG
// Vn1/R7yHTVGqCMdupLbyEgwpidw/dlB5xXY+om42c0MKiNCFMmbqHyguMU/BG5Bq
// Tys+xKzoHFcKweyq3V/mBE0Wn3CtXnfZ1mPVGgc03i1YMjmiZQPVxEBNyjJtb83F
// yvJ009VWOdEtaetZpNw6bx7xqNfogIS6RCDFJf3pxl6D6+UavBGlyAqHoxQWuBRh
// yiatNtVzW5UzHly+CpzdIJld4VtYEIJ8N80VSSFpfPlbjw70PcQ+sHsHWsA0TuEp
// HKeUlgG2w8STs+wxMrxbp6ts6zzjo3oa4KllGMW91BZY21V4pcKrXwo7NWMVeLRY
// cRXYjXz22CrYNf+ZCnNkZPd+o+iOu/oaToQK1JJlE9UcXfzB4yQ7tIrjEOqP/gDw
// vJRH0ag6QPniw8g9SR5bO+Q0ZYIECVYh4FYqQMgjuzUW65qeo1RkHKDuusu7MVjA
// ydd9AXXOAUnzPlyi4g+m2tsJpQ==
// =BbWq
// -----END PGP PRIVATE KEY BLOCK-----`;




// gpg.importKey(privateKey, [], (success, err) => {
//   const args = [
//     "--pinentry-mode",
//     "loopback",
//     "--passphrase",
//     "Kritya@123_",
//   ]
//   gpg.callStreaming(sourcePath, destinationPath, args, (err, success) => {
//      console.log("Success ",success); 
//      console.log("Error : ",err);


//     if(err == null){///after success full decryption
//       console.log("====================Inside DECRYPT FUNCTION ==========================");
//       this.modify_TNGD_CIMB_INPUT_fileAndEncrypt(sequenceObject.current_date_folder +
//         sequenceObject.decrypt_file_name, sequenceObject);
      
//     }
//     else///eafter failure
//     {
     
//     }
//   })
// });

// }














///=======================DIRECT DECRYPTION USING TERMINAL COMMAND WRAPPER==============================================================


//   async decrypt_TNGD_CIMB_INBOUND(path: string, fileName: string, sequenceObject: any) {
//     let certName: string;
//     if (isProd) {
//       certName = 'PROD-TNGD-CIMB-DECRYPT-KEY';
//     } else {
//       certName = 'UAT-TNGD-CIMB-DECRYPT-KEY';
//     }
//     // const decryptionPrivateKeyArmored = await this.certsService.getCertByName(
//     //   certName,
//     // );


//      let decryptionPrivateKeyArmored=`-----BEGIN PGP PRIVATE KEY BLOCK-----

// lQdGBGO+RrgBEADAvBkuUJTyJuDy+AfKVV7s9Fn4xBuFmqHAeAX/BACwdUC+RuXo
// BwYDvPQc5/0iCBZnvXeWm/Fuxwf32WbrE6gNgDvZTp1qdqHwlnjgHdKaXqhPbYFq
// ICsu+jPeof3DOqT8YKUHEti/uWxDP+DzcVBNcKQUUqxhfLOnAp2Dlu9zRwV8bdHR
// AdgROZhxCe/MTZm/PuNPBGtFS2NUkb4FLp3+N0zVHuvKdIqRnT0Wve9gWrCrWonj
// v6GztybAXDexKj8utwgs1rNIyqyqJZVpiZPQfksePfgVjzXGXGSZF61sCvDA4q3p
// asOGduDKkYpOiw84nVtQRzdTMsKn+fi20Tpp/ulsIat+aqpYXL4JrOvl361m9lb6
// 13qQYAoL3TCg0xovEgBY1AtXfrbeY17572q9GP2LZU25/PyuaPXphW1wdlR+E0VM
// PEVUw8Y6kKix397ZLBrNBI0DsovpHq8cS9+26XHSNI+27n3ijhFfwpFJEc2sdLwn
// STKRtu795npY8qNcBOOUhsNDZPRjOqtBR+iDPfA4oZt5LK7dTjuRCtLfCl/zYq30
// 56Fw81JeZl0R/RnzEQsczkI4979ZoFe3HHdyBEzJ+mpx9fZixSUkmzchrJ4KTDaB
// ICAU2UApj23lmE+wQIZ7Hc5IfFCWMK7E1XkVBHCLLRDwZM8C7yw6sbgtAQARAQAB
// /gcDAjVTQ4mjBJus/00N73kZtsUhmKgA//CFzIsRNPspfOlAx52vLnKv3WYcFnLE
// 0SAp4ScqpCVeNL1BbjgOF3sYPTgoTj7QA52sssPgw/faXpsAe5fycr1eQAahCE4c
// eFpg94N2cf8iwcSbCfH+WJPwxoigUX/2hWlrj2mgQ6tIaLhsiyC6KLF3R2xpRy/a
// JXAmVXfGjlbKb2B7K+sEz0Hv6kBT5iZFDQcZ5PYV61alDcIB4Aw3RyiiHW4dytCn
// U/FzqKm/FoBirLBZL8Uno4FsFSf8Zjs8BDTKmA040jfKm5kPCHpqo4PcT2q29x2o
// 5L1vqm5EzvhiiK6npE2419AfkFbMj3/fq5EnhQ3ThAIUvbZLZ131g8C5LFQk0HIB
// 3PStV96ZaF2n7Lw3VA6VPzk7IPejhlU/nvlV3pGrA168Lh2cm27pZYv3D1ZbooW4
// +gYfg0sTXgOt6b8B0gDLARiK9pdbbTJfQxv3WZ3dppm/jPQZcBx7mB73u/SM/E+g
// doXTOfzSWozwI4qVgwSH9pj35j7quB/bGeupIbBkzZsP2QXM481RPRj/voOjBPDT
// hHyzqohblVYX+komEAHLeobYQpvf66ktqoOS136DA8ON6JZaXhBm5qZyYF9th+5C
// IlGqZv2B6V2zsw1PyfsrduGDnH+QW7ne8APeI/fmsVKmUN/GyxiFdOySaQc91dhu
// UvRGMJlQKhRXrv+1XgQWKZD2Z2f/V7GII+s54kdZDEh0gFdEjesy8SlO8gK+ac75
// MKuAidTgOzIVIdZYfll593PDqLH/wFsJM0rxvrP4gyec8MKOqFULejX8gtjDBLFr
// VoLfKiYkURfnu8OuCaA3pqBfHiyCeiyvBDuL9e7bHFSix7oocn3J1m8lHawQiyo1
// Wei8c5BoK5ad3cTV9ZTWQAL+fc3b+nD4VW8/IClNQCt7rdMwrC1+YLg7u0uIk/kI
// 08AqKDJ5vZS1mOzjhMVqSbXsQypaqN/Bun/4E0nAbzngtby/pM6q6rkgPrz9pFRk
// vbeVfNv15FZi/an8eBLjFi8uAHcOQ4FOIZNc5tKIXKnYQ9xx77UkPlHQrrT/SFf5
// PlbLv55wRI+T8BSLZ+S5D3I9uebieDc2PcZTAnR0paesltq6CSalVD7uPnRC/FKP
// xI4j49dujxn73dVG3HYi5R+/N5SSRIV9nzs5lmrz7z9Nyf5B52MspQfihc1bHgEC
// HwGriq1oNep2G75Vio6Poh+Qjzc5qfq8gVG9HCCVhGP7QvJi1lURCS3zpM8rvccy
// N2U3yLoEvPRj0X8YbOPlMjHYqX8yEDTtdldZDMctXHIT6N682h8u6t/zRPJlOHto
// k/J2RG0l3oylZn5CYq5pGsrLBg+NSje8jNtb99ipvIY4keLGrCg1zt7mrSJ++oMs
// uonV+K1u1spsab5K7KiaIH1lvklKQgjh5P9sGhH52WoJF0eBl81DRnO3BOJZZxYq
// EAMsw7297iXN/wRY1oXLNLPe7gaqrURyd6yE4g9oqD1HNOO0S7+dl5XxWs4c9NXz
// KFZ0X+SIaZMOO0MtURChWCwmVqH4TSqK6E9O/UZv+ivAEUGw1qGLFgPuTTOBWBmS
// 8sAH1BYiNfEFM5uig06A+5Tesh10uiYMlKYxB8TGOUGjDqFfxd5N8br0XV+0VgSd
// BpPwTY8jNRYHJUDhEonIF8bWILU1u5iIy9ebLam6zbGX7K+gtIeZ6d3AH6mt8J8H
// 7bdLnVIakK8g+EYRq0tqMKvsItF9yPPMJvYCJlkJ8qWWntRtbHPZE8S0OUpFUkVU
// IENIUklTVE9QSEVSIChVTklWRVJTQUwgVFJVU1RFRSkgPGplcmV0QHV0bWIuY29t
// Lm15PokCVAQTAQoAPhYhBKKys8ljkZPSdhCvmtzEY55AWJeGBQJjvka4AhsDBQkD
// wmcABQsJCAcCBhUKCQgLAgQWAgMBAh4BAheAAAoJENzEY55AWJeG0VIP/2dRhxVl
// gswhX5L5BQ8OUmPczSpggoQ/ZRSp/Tbji8JCt9oDt1qbJ3KwXRvR2eEtb8bPANsu
// FSBg5nSS8mlMcUOKSnFz6tXO9JPjfsRypn7lagx+ENwb8Lrc4C5hzE7HW4e87ejy
// XQLZco8nt7eIrWXCPU3kL9Edl6rgS8yNLpp3kYdXSKg/5Gv0By63nIaMkMU2Rrpo
// hTMZuC7R2Uw1IRkES/P4UNy7zgLIZCmJ3w3ftqNu+vgxJCUmPmfRCpdkBTj6ZXSO
// 8FJ1hqyBchGGkCupWf4poDslkqgyYaBy3rU/YEptIYvIFmCGqYnr3VxEfydC9j4i
// itvCZh6EWlrgJy75zJxLBmukuehyjF/WBpen9BRBCYAdaWm9JzmcCB78ORB+tlAe
// EMNQFKAJWi28R5NLAhy6M9TQ1yzm7Ofe2WGrSYcH9tpWLY3QWy/n7oIZknJt5mnF
// /AyyNlLVwqlrY2gJALHoeM9qTeTe76o1CUoCVma+9wsrOzdqPBQh3AIDwMUoX/Q+
// U5AnaVGFihcNyNovg38g9othSU8RDFCRFNVlPtQhOvwCi8A631t3yPnGGNy/IKxx
// XK+ydWjzXSI6tOI/NMrYC4PR9997UfBXjkv0EO94vwAYZrZmd9PFIInspJCKwCX9
// dnPB/Yqm6zqQF52jYnqdZOGwskq0Otnn8y5XnQdGBGO+RrgBEADJGPNrd0kZWV6i
// gs13JCOzZB/+FqjyfzytEZkNUEIg5i/vK9OzbTvHbcY3FdImauJI6fMC9y/UE/nX
// 38rz4cvUHAIWZcq3w6p4wuPdW5PKBD8KWx59iGZpZY/UM/VGuyHmCsdD/pIqsqoe
// Cg35XSe1N0BHQxrKikKqk06DyhL24HY44g6Jdl3jWNYMetS18OsQM0m4vXKeRDCZ
// Tc4rzdWTKibqfZFf1qyNbTwdSWRQFdhA0FeJGX/iP4F0s9bv2h0qpRjRGbUZ0fXN
// 3NMy1UXCgUj1z8i1KU5NUAEceCZgXR0wIPUKAgEs3685orPjsH82cCNx1ZE2L2ib
// lBEVnnf/ikAqhBfqit0/VIUxsqLKBPOMReFezqNEJkWHy3yAc9Dv2QB26iplMf1A
// zP0J8wjpcMmBAMLCyx8fTC6XSj9RKZDWgR8M+Gmki2L97JevaD37m3WEY6EJrZdV
// a9p+DEUx90gJqMFM/EZxMEV43RmNTk/WnUPROsaOClHn+qE7/3QSC2Du3OYzmZtQ
// q2Bddmx00br2Nw9f9xJ/PsUQj+h7ya1LHKmVVAuSXlkcfSCy27F1bwS4t+Nk4gN6
// lu2rWJqoxJlkM7jEO0fg3TBNvoflaktfqXL6ER4P3vsc3JXGmPm8vmMTg86okBCJ
// Bsc99DQoBVR67NVL+8Yw6chkPILdNQARAQAB/gcDApdsXyW8Mepl/5BVZdtgbtKc
// BZe8Z++nD3RMI/C57m6+25bm/37FzA9q6891QjNpBHT31V9KdWp3B10LZPpif7nV
// mPSsPsHgIFUdDGrY44OcrY3e0mISwcgzlls0HIUAlQdVmzOkw0VKUMlw12KU/TAi
// m3pYbTA9X+i1Tbgp43YAeYkoyX/5I8FELiBNCDji6ugdReM6CXJtN0dqllII7ogY
// RmTBY05AsS/t0SyuxObvKdmklYgt3SoHYbVva3Tp4l1pnMj9esUR9zBNwfHtO4oh
// khi3RNb1ZGeY45CaL4uwZPGglEayzgfQ86H4EwYYcSUVgNXiVL80yYmHyxa/mewo
// dUwstfokuiWmFqwpB0CbYpaNKEQ49dgNs2LU4I/tXec7mP56hUotnXG8+xDQZng3
// pwfr8ZEs8JJNqLN0ToTa53zk+uTIXlJHDQRZYEFq4HP9gZ96ymI5a7tHS0SHAlDD
// 82lkUaV/341Jl4BfaCybGN421KhAtOKmNX1GXyn6N5F3Sr4LeXjzA/cFi/5hCV8+
// C/8P6f+PYNzPL/Vg6+6eDxpUf1Wp9BTDmyyKOJSLLS2KEdFf1Vx7/fdG6Ep+elrc
// N7pT+JANjwAFaIX4Wi1XY6rY8ZqhkXLwFAf62A34NSd0wVaQ8W0p7AD4HGEtYGbG
// ThC/+Yfsec2bXmPhdbp72q9HQMxZuYppHn7Gugv5Ioa3FJE8C6xOHmtze6062IZi
// JJ6FawOAT1VefxbmSfiEUYVHzrE+KkpYHHIQgg56jmG9Vk9vEsMHlA5RvOxj4Ve3
// WIA2eqQMfIp2NMgSyoPa1mY1yIZ7GzbY0J1zSFkpCq5ClGZ3DZK+LzIetWwBgZCq
// ScFMbXiT2JuPr7r1w/ACkk2f/NY1ACuOedCLtaNaKHD5XwPFDVrc8X32dxi8Pm6o
// hWffqTQSSYQcD7/xYB9F4wBH9MI9olMiTJLJ0d8BGsV03A5nlMzFtC2d0qBwRnJ7
// 2fL9w2yblcZ4S8+pb6j2qpYqXmRO+vKkgXTm5dv+H5lmavvoIhZvYklyci2tzi71
// JJ2HVi2U1ctwOoXLljPxq9ncZ9ZIP9rhncVqKm5BSMFMDVAZnzGV/N5k0jnhArs6
// R4e3Mt4bMOAaOdale4pGAvAKPg7TedVIAFbZVpS7Appd0ktkTReNkaLY1V0eVHjR
// FMv9ytKYyJm6QKMc+CV6NEW7t6cwHz43r/YDWVeeMvOylxIGcAZShCxk3uTs3nmf
// HXHCKRWloZ3sXNd4mP6sIa9yB6tPpumHzU8lpFcrieov8D1Bu4WBBuzsEbnNCMud
// iVb4Tfv5bCMdRGoV0oY67AsSCJTTgfghGmRyohv9z6yswFoUa6Djgv9K+12Ncrqy
// 0jh5uKbiqzKigk/f19BFxnojyIHgFIyWcsFFLLeLBG1HKlLeLNoVh8P8Co/pHdb1
// SMr2L046OUAgIIDSXVNshsv0qS5haQLNMyFOV5DrEHdTuAXVn+CF2SWX+HNBtLEv
// vGvUKVdB970QpyrWE868qHyvpCxLrpt7ElML9oqxDZnxZF9SV/iT4j0kOMk8cu69
// prPOU+cktMVRxhyYQz0HqrNrFREMoYA8zr4rinJfhGRSYgvoik6DbneEUqzcy/Xr
// 7K/SK6wUiLoUujTG9oqGZ+cWMyaxERojo0xKkdvw/UlXL0dATjt8HGKFrrgWjQ7z
// i/vux5+ipw9HydeADBhh1asFVSox9SVDMD7lgf2XpqHSkIYU2WEDLfOaIZ7y1xVE
// DBiYTHU2TpiTRxaK9Ffs1NhZNGSJAjwEGAEKACYWIQSisrPJY5GT0nYQr5rcxGOe
// QFiXhgUCY75GuAIbDAUJA8JnAAAKCRDcxGOeQFiXhlGREACWDuoCwuTTlwxdO1dX
// 8t+D0YTeLWGXZbRhqfDVG9WKxhNCPo2HnnkFc+NHe1+W7lK9wiC4PhuiNzPPyXca
// Ra/dQwcCorne0qCJ9xqfootJjnoD+m4kI2xHEs+JUNCeXrrkK6cBhlaZ4iSn/1v9
// hUUQX22uzP8i1udeSURCh9QBN3Ap6qB62NHgouX1H4MJVVBAWpBof+EH9v5PDtNG
// Vn1/R7yHTVGqCMdupLbyEgwpidw/dlB5xXY+om42c0MKiNCFMmbqHyguMU/BG5Bq
// Tys+xKzoHFcKweyq3V/mBE0Wn3CtXnfZ1mPVGgc03i1YMjmiZQPVxEBNyjJtb83F
// yvJ009VWOdEtaetZpNw6bx7xqNfogIS6RCDFJf3pxl6D6+UavBGlyAqHoxQWuBRh
// yiatNtVzW5UzHly+CpzdIJld4VtYEIJ8N80VSSFpfPlbjw70PcQ+sHsHWsA0TuEp
// HKeUlgG2w8STs+wxMrxbp6ts6zzjo3oa4KllGMW91BZY21V4pcKrXwo7NWMVeLRY
// cRXYjXz22CrYNf+ZCnNkZPd+o+iOu/oaToQK1JJlE9UcXfzB4yQ7tIrjEOqP/gDw
// vJRH0ag6QPniw8g9SR5bO+Q0ZYIECVYh4FYqQMgjuzUW65qeo1RkHKDuusu7MVjA
// ydd9AXXOAUnzPlyi4g+m2tsJpQ==
// =BbWq
// -----END PGP PRIVATE KEY BLOCK-----`;


// if(!isProd){
//  decryptionPrivateKeyArmored = 
// `-----BEGIN PGP PRIVATE KEY BLOCK-----

// lQdGBGO+REMBEACo0hHhzaU+EEZil4uKDFOcUEJI+84zJu1JqzN/Lgsnf92bveRo
// Fj7vUB4G4b9LmJ98MPazeFYmZgEGOu3RqFXxSxObTV+X3ElNn1QcB42Ir/aR9l/h
// Xs1W8WUEBRrN6r/QJpqa6cN+b1pWzjCQX/DehJ3VAf8qRoYZizH5s/PhuFXPhUy7
// TidxRh2v3CRhhMXXA8h9LXKl6KID4TestPDUILLimEm0mGUc2QeNj61XJDkvcdzc
// /MjoKsFNn86kVplHsGgDwyEY8yK0+Lg3CRa9VBZeAgwSPNFpHmN7iM5vQeS3pCVD
// gR8WgzXLbBSGAHIvj++TPzZfBLIW1Px/97pbju+GtPJszB1hix2zAfl00SP2eDuj
// Wug8sQXZaJ/SrmAgbBUWE1Uhv5MDHQIpWIdsM55l5dMCcyFj+TYDKjU3Q5A+Vecp
// HZVLenP2gV3lbwL/JB0HfraUU+gRRI6iTocUbgVu/rsifpluMIR+hR2J+QjgNm0u
// E8S0nGSHQtrD7tafSl04x/imw3j071n7fNndpWKRgNXRBnR0gwpcGk5xPX6gAjL9
// 42iA9iAoQcsmQNUTawFlgvtceRmtbLs6OU/Jv1mTGTycF6nK2eKBvED0HIbZT2Cy
// bWgBj9Bg0v7ZOBI3LdeBDlq+S7+n051ohjE3OVp7SGSAxSFV26JJLri0kwARAQAB
// /gcDAj62Ob89qA/U/wrkWK7Lq5sXoM/owzXLLvO0Wsb+un9gl2NzbYzYiI4Vg4/K
// ZOCIBZYmL6NvrPzaBMUmAXZ+aIs3+6VVbhe+TIC5lrxQza/3obm9TikCwGlf0gV1
// CYUpWOE6/zOnB+UJZ2jADo34ITCHRUH6bYpnnAp3OMsTzbE65Ff4xhev2fGHZdue
// PN3tkMamiUcCSBS/YWILFPCsqN9MdDd+x98N+kfYZ90z+rdPb1H41xhVhknSRIXq
// mKm46LgS3sWDEs4OmatWFNR8uiidUTSMn3rIj988a3FCOEP6Txjn3pUmCCg97UIO
// vMFf0abQjv91h/FRwKndAklX28oqf9MC8YfC8EP0V3C1LnlojIrXhiwWYimjBcbr
// 0Jv3sZjbkp9gsoeedPhwCeO+wnfuBdKpkQx9EqIKzE7pA3ySv3sTaENqZR2iLwZ8
// bfVj3U+WFogfK2aQZ824B4zf9hxcKc6JQA+7hcVeBd+d0jFZQ+apA69c0oMynjsD
// pyT0EYj9RotS+JpY54xI0Ni1ESVk/LBkw9PZBoG/FkQIwp79j6IZujeVNQIlni3D
// bR5EAjDNn01/uNKZd2JZmbxHozMN8XRMj63Rf1/w+6CsIRNjD9i/K1MNCD+sZAW+
// XP91Vcfd4YZhwu78+7Jo0Yvgo2zJSAJb2FTLkdq6sDfNRny+OrJYgWQfgt8UayUa
// z4thbUX9KLCTfV0Ii5EM8hU10/U2yGxygd19CEcbLLRlRWIuJFLVH0Cc2WyCafD0
// 8R3A46XghIBoB45aGzBITlcVOwg2k99i8eVpJp2uC+ial4XHnagkXJQnBz2cuybu
// r/uUl7B4BFvSs7Y+J1Zw+sFlwM/P4IgnqeleaPYIhAhvkfyCeNYNVGHz5yssgDAo
// zwACJuUp7Al5qhTnWQxdRYC6Ge07b3Nxg/1UFcAYesS6KKu8BPqsts4JpuIHJ7aT
// 690/wPtm/rPdnmtNYxpc/JEp1iEODp1bz1Ke1rEVKPqPxE370NPAv6WZsIBQ2jIw
// JNOPjflpTMqEtxDIT+s+EVtTsqUai0aORh0XjENlhIHLUoYONWMMuoOjJAw3g5Gz
// iZU4BuvC9V8eiDZLbQYj+iKCCfijF7DhgvSMLpU1dgFfOBaN7XWdaFrAbV7wId8p
// UukudqD3rmqJHTt7sDu7cFwBFaSLNSbGASPnpbCpJFZrgMyyna3jfund1AVlqLQe
// KFoCMBAwlZrfm8ChNN42l4Whm/67WOuMzjieGXpVZPbEVfuixlWWkV322EIsweqM
// brTNn0DJqwgclY0KRyqXoeUmvV1o4fhA807YascQ25WwQGUvZ8AQ2TWRDiJFA61F
// Q3/7B4UkbQ7OCl15kz0fjZWOYkUPXimTUQ0rvMMOEQ7NWMldJu1czvS/nCB4JLIH
// CN4cYy8bHpLB+TiUNJoD1kCgR8FH9fuGoeqbrREzn316yC+4SB1DLFrrjkQ/RUnW
// Jsx4Z7LTCZiIQdg93GS3AGDcpbqkfe8dVF6ksth1Prwd6R2FSJglIKiMUkFamoW5
// L7+DIAOO4pKjO87gsOfH19FZhojGjz+6GjS3BurUhFkpty3iGNG47uHdGDh7y64T
// A+Whljm49gUxhEiF+MpGHyGokcC0RWp05wILgW1eKIcuoutTdwWoPYHEUeaoXhL+
// R0+KKB99XWRx9fudhk2leweljjCg2umWtKZrMnEWi47JQm1OLAdZbAgmfAdN71T4
// e72YLkbzEajVNWzB1bCVv7RfrGQ5HBExaQ+ZYPx4W0N1HJ2zYMgcfJq0OUpFUkVU
// IENIUklTVE9QSEVSIChVTklWRVJTQUwgVFJVU1RFRSkgPGplcmV0QHV0bWIuY29t
// Lm15PokCVAQTAQoAPhYhBNRe5YN7dj31jtrNCjjZAhHXuk6pBQJjvkRDAhsDBQkD
// wmcABQsJCAcCBhUKCQgLAgQWAgMBAh4BAheAAAoJEDjZAhHXuk6p/JcQAKGPMy2p
// PH29v9FZEyKOUfaT5L7gw74XuQoFF3KNzyn7ezUzJh9x5xBOZp1slG5dobxAVUNS
// jbbz6qt1T9CfLnAe1pxCVPI8hO/NeoU27y0Ytkk+aQQ1a9hBEdmtEpiAWctoMOSv
// dO7LhSRJseSvID8DYK/30l9gBpodBo+yR05FNDCqM+3fYZlDxBeESDdtG5ZlT8A9
// JbP1TLZ3mEOoKjSNbKcEkHY9q5404lbhoD5irFbp262uhVvqXUr0MCLLg3BD3ysP
// hvh9hcTsjDgIA8WCR9wmW/ZxECuRUo7rFYSLgdV8lGlIARtoU50OvHw5mgyswAgy
// a5S5ZzzhnVh4rzGgx5l7O0M0FPHSSGD4Pw8DMJ9mRqjVlIdgmU3Rd7Ehkdutevtu
// lT2IyNYnFRwz6l688OD4JlmtxVHAyQi9IU/piDTeVUTyrUziN/ED/LiBRcE8WjWr
// RJgnYbng7lr57omFSROo1mMqzCEmN2NyKOhzdLKhbNqcWWEasK2KhbwpqnypOBAZ
// CCf49bzJpVTAdCcd2syBKqekyCknPecPr482MYsNEnXRLPqa04Pbqgsl+L28m55E
// h0X6UGjIqvrVF3sFN26qFcMbFJ7Tjxp2hfg6FnfGUIzSkLul6uRv4G6livUcnGb0
// K8GrDiG8eoS9uHmsd0CEFmj/62ONPe/Xw7x0nQdGBGO+REMBEADQFVIdCOa1W0gV
// JtrBcENLZYVzRT+I+GEMyBFIU+G2Ojj8emYGOm8/SX+SbYv00cE9+3IhLPUUNiUp
// obIQnL1zyPw6uS72dWniOpuGy57IUbqARUQCrV0SucWQ5DYUo3ZepbT3SArrEAcy
// X7UED7F0hFhJ+TR47TYXRkRyVipA9oa7qaYM5VQTncSG2VQgp2UtwdGsehsuwEOG
// 4N1QBBzQfnvOawk9kUdb7w1JU6bGxFZYIZNoRA9pFK6gOiRyMn0wFM8AsycdLOCk
// SpZ7WTf/T6IXGL5HZcmwq7vNXkcIcJ3gXVZ9mWiaP3CRSBUmpi0di36JRWViW+rr
// WQXs/sF1MbWwUp4QkeeIOrmzG8HHy1+ZjSEnAP5foqy+Sm+8RwcZflKTetBPHtrS
// Vg9I3HIMz6cHNC/jVn6LtAWTOUAW48akF8v4PEhuUAhXynqp0M7rS7FadhUrOleF
// HQxA5NOBCbd2nPv+yH7DyFByDNaj2uBYTPhFRAzOdFvIsAMvcT7AxMH1aytai28e
// km8WrlNkPRCuWqTrVVhgDZBfjpfhH82xG3zClCE5sRHBzLqL7xewo/R+8ysXgKZ5
// DXcXIr+Ri1rMztEoCEcVCHj/jTyYOX0oK7QYsL1lsE0qzYd2wm+H1L4Fw0+YcGbF
// AeP7WTeuSKLq/x6AUEZ1uj0ziumUEQARAQAB/gcDArYUFfcSbabI/8DW5UzdQbqR
// P/x8/OwQziodfhAINIMcpWdeGkwymnBCgr5RXAeAiDfNe/ZLAvgcuGw7h1Yk1/0f
// uASFUGGdCGrHPewOx4ulllVD1J/PWXtsyBOGIKviU2WNgQ5dGjnIDeSh7gRW4S/K
// zz9CGS4G9E7ihVe953WVJEdztep/94fZSjJEeSVTL6smzRt9Mr2XhAE7Ft+hSd17
// 9x5j2VDKIHU5/dH3ppea5/QfKOn2ceEyNZiExKZ4ZErJ9FztH+iHi3EpiO64wZ+c
// rsD1DZW4U/MYLCYnfpjg3d5Yjxt29RiFGUp6+wJX51tpo0zAiZyaY4Wo6nRdOO1b
// ZQ//L8BmjGAhmhiXH1JzEcU/re8GI8bILbxF1JiBCiKlSKOnyoAS4b8NKxmNVL6Z
// 0H9RgtqR2lvc8+k4wuDziiadv1YeGL8WosqwuHAZa7c/rsEB9Z4fsr0uPHFc0k1d
// MWK/N70OFi9RbgRTVlKqGy6uGa8zwtCWnOB0IAWTP9PGIGXJe1H2kK83NAufoczG
// 1z04dClz5LOSQ7+uCWD4Rh2lqrwzoDfp3lqg9yykoGvrlTtKzSIrLhEo8XouD1Iv
// 7MKONuuEMfaKUF6xK26uhGIzbaWZAIJNfDLprw124CdvaSKHobQv5vT7GKgk5AQi
// 57VHDTi7kWvcNXQzlwFatxdQSWQGKZ8qX/PPAqzrgjeoMBP6CRXKCrtf3zUJIhvi
// mMhIP0gxLvzGXtG0h1aAKpER2xwNobzd6qtutogdmTf4SFKZuRJbd2hWhe2v9vcH
// G2QcvkXAhxiJ7didLvTyVh6YRJtRwdez25tUahRSWUa5Ek74lJIGtuL7mpNjN1Rn
// 4uLGV9DbDrZlGX2Zc6OHFc8TO6HsB3d9ZFDPMrgv2cYxZQ9HkvaJtA4U/A5bJVMC
// c5raBX++80du0QDA/D09/4SMzBfAamN3cnhBRVR927h2LTTCVKUDSbs+m2fIpK1L
// sZsjLH34c4QYACiDO3FcguYNrks2cuoyxR1q6rKQwvXY4wqjYHOqpFxrf8sjK5Pu
// WGR4QuXrN+qUE7zY7M1ICoi0yZtvJTJfGefaoUhXk0Or69DkPaKLevHqRa4+VCH+
// sZgfNLgO6Li+ymG1UDHfF0g3lDpTU0bp8FvIdOm8Ze1r886h2i+p+e0dI2KUT76W
// nXbjUwVQsozMnllI17E1yKMmQYjDmqPm6oR/3mVkyO5kkVL/JYQvK8A+g8QwoDDA
// xJDHlgvWCsjQFxoVfxsykuneh7DohQOXCkSM/2Si7nBlh1ohF0ufQwsZnpUu4Qz+
// wamKsDbO/ED/75kXIbwNVauW4nTMN+ocu6OTpngfZrwnQ1NvCQJkbU2QCWxe6mOH
// oSFxh2/3XPwEnlhzMsFt8at2IWqJDZ0aUgWPWBAWtU9zwblGjp4kxTmDJfUJay+L
// WDDglpxNCINBOO8sc6oN8lf9R48ZM354zjeRbRmIhT2fo+Kvk0AFQHKSqAmiVxP4
// yHxZNqvTgQpu82OI2Lh9j1DQyLmKoGg+HnlRFsAX5Usa+W3XnXymSjpgw1N3s7Sx
// G7O4GhDCusUO2eiCOa/Jz4v8p8fG1MxwT3nQAfOq7zqL6K0YO/aQOKj1ruCbFUmR
// rnmBtq1nxwcy+t4tvxgxeVjiDreqRbfwsjGkzetTAfR2XA8GNGzmjDGAoLTgZXi7
// yDbIb5GaoiLhE/DOcIL8KOzZ067pyHk0Q1zMa6NyrJcKeXOF75Z7oYuJZP4Zsjz3
// kN16ef6Pkz3Cpm0XdxM0f0rePyiJAjwEGAEKACYWIQTUXuWDe3Y99Y7azQo42QIR
// 17pOqQUCY75EQwIbDAUJA8JnAAAKCRA42QIR17pOqYAUD/9NRggbD2pSwdN/n9v7
// ZMQIBQIyiNBVotsKca3+roBvdhNcDg473qfHp/BR6CrbodaajmJxLZAN64G19N1H
// cNDi97mphtOpiOJIYC27pQ3mypnvfsppu0JYIsjcJ2jfTnNO++vlr0dAuHsgsaWR
// EhziC7/f+nDFaQY8m0nNj1SyAgaQnh1XMHfAygNxEmgNj2w+9sFVe0Fka1fSrR0/
// qeMGo8FoyTUFORX9KBJbsqdfffxZHa+FhU6PphgtYJLbz1cS31cHEavO5wmEFaB5
// 2iVoAQwcTzgndT98MPs1BP9SYQ2daKBygA2zCLHrYCN/jP3KGpxiq1BLs5XUIttM
// AA5PrvT7zNAZqUf4KZacwWGj5zZfjYGL/yUBIcas/QTcXLYRPKLsE5RVVVEYeTc3
// WABvbsHas1CAD4QJVRleclrE9K+Hx4/v/iZew2In3GUqufzYYOF5yIoomGmZALdT
// PRyebN+gBX/EBe14+n6NMVyEUvXjWr/sAlsBxhHAj5TqCGjh+X6qJMVZEpE3AymO
// 6dUdNufjGJnQ+mLoVSFQH11V178YmMgW65LWc7j04UjNTSKmkl9H1Hkz+93Bfamw
// RFe5avX0gR3QDXz+twOzTItDwLVC7NVCiqD08owEsMXT/U8hrRlM4brbql+9yIaA
// +poJ2VlHUIrGVbjGZ97JOsvNoA==
// =Sd+l
// -----END PGP PRIVATE KEY BLOCK-----`;
// }

//     //console.log("Decryption key :"+decryptionPrivateKeyArmored.cert);

//     console.log('decrypt_TNGD_CIMB_INBOUND::DECRYPTING FILE :' + fileName);
//     this.info('decrypt_TNGD_CIMB_INBOUND::DECRYPTING FILE :' + fileName);

//     const passphrase = 'Kritya@123_';

//     const decryptionKey = await openpgp.decryptKey({
//       privateKey: await openpgp.readPrivateKey({
//         armoredKey: decryptionPrivateKeyArmored,
//       }),
//       passphrase,
//     });

//     try {
//       fs.accessSync(this.getValueFromConfigName('TNGD_CIMB_IN_PROCESSED') + fileName);
//       console.log('decrypt_TNGD_CIMB_INBOUND::duplicate file found :'+fileName);
//       this.info('decrypt_TNGD_CIMB_INBOUND::duplicate file found: '+fileName);

//       let isMoved = this.moveFolder(
//         path + '/' + fileName,
//         this.getValueFromConfigName('TNGD_CIMB_IN_DUPLICATE') + fileName,
//       );

//       if (isMoved) {
//         console.log(
//           'Moved File To Duplicate Folder Path :' +
//             this.getValueFromConfigName('TNGD_CIMB_IN_DUPLICATE') +
//             fileName,
//         );
//         this.info(
//           'Moved File To Duplicate Folder Path :' +
//             this.getValueFromConfigName('TNGD_CIMB_IN_DUPLICATE') +
//             fileName,
//         );
//       } else {
//         console.log(
//           'Failed to move file to duplicate path :' +
//             this.getValueFromConfigName('TNGD_CIMB_IN_DUPLICATE') +
//             fileName,
//         );
//         this.info(
//           'Failed to move file to duplicate path :' +
//             this.getValueFromConfigName('TNGD_CIMB_IN_DUPLICATE') +
//             fileName,
//         );
//         return;
//       }
//       console.log(
//         'skipping the decryption  : ' +
//           this.getValueFromConfigName('TNGD_CIMB_IN_DUPLICATE') +
//           fileName,
//       );
//       this.info(
//         'skipping the decryption  : ' +
//           this.getValueFromConfigName('TNGD_CIMB_IN_DUPLICATE') +
//           fileName,
//       );
//       return;
//     } catch (err) {
//       console.log('No duplicate file found:' + err.message);
//       this.info('No duplicate file found:' + err.message);

//       let isMoved = this.moveFolder(
//         path + '/' + fileName,
//         this.getValueFromConfigName('TNGD_CIMB_IN_PROCESSED') + fileName,
//       );

//       if (isMoved) {
//         console.log(
//           'Moved File To :' +
//             this.getValueFromConfigName('TNGD_CIMB_IN_PROCESSED') +
//             fileName,
//         );
//         this.info(
//           'Moved File To :' +
//             this.getValueFromConfigName('TNGD_CIMB_IN_PROCESSED') +
//             fileName,
//         );

//         let moment = moment_tz().tz('Asia/Kuala_Lumpur');

//         await this.logService.updateLog({
//           file_name: sequenceObject.encrypt_file_name,  
//           from: 'TNGD',
//           to: 'UTMB',
//           status: 'MOVED',
//           description: 'TNGD Input File Moved To TNGD_CIMB_IN_PROCESSED',
//           source_path_with_file_name: path + fileName,
//           target_path_with_file_name:
//             this.getValueFromConfigName('TNGD_CIMB_IN_PROCESSED') + fileName,
//           moved_date: moment.format('YYYY-MM-DD HH:mm:ss'),
//           updated_date: moment.format('YYYY-MM-DD HH:mm:ss'),
//         });
//       } else {
//         console.log(
//           'Failed to move file to :' +
//             this.getValueFromConfigName('TNGD_CIMB_IN_PROCESSED') +
//             fileName,
//         );
//         this.info(
//           'Failed to move file to :' +
//             this.getValueFromConfigName('TNGD_CIMB_IN_PROCESSED') +
//             fileName,
//         );

//         let moment = moment_tz().tz('Asia/Kuala_Lumpur');

//         await this.logService.updateLog({
//          file_name: sequenceObject.encrypt_file_name,  
//           from: 'TNGD',
//           to: 'UTMB',
//           status: 'FAILED',
//           description: 'FAILED: To Move TNGD Input File To TNGD_CIMB_IN_PROCESSED',
//           source_path_with_file_name: path + fileName,
//           target_path_with_file_name:
//             this.getValueFromConfigName('TNGD_CIMB_IN_PROCESSED') + fileName,
//           failed_date: moment.format('YYYY-MM-DD HH:mm:ss'),
//           updated_date: moment.format('YYYY-MM-DD HH:mm:ss'),
//         });
//         return;
//       }
//     }

//     //await new Promise((r) => setTimeout(r, 5000));

//     console.log(
//       'Reading the file to decrypt :' +
//         this.getValueFromConfigName('TNGD_CIMB_IN_PROCESSED') +
//         fileName,
//     );
//     this.info(
//       'Reading the file to decrypt :' +
//         this.getValueFromConfigName('TNGD_CIMB_IN_PROCESSED') +
//         fileName,
//     );

//     // const dataToBeDecryptedInPGPFormat = fs.readFileSync(
//     //   this.getValueFromConfigName('TNGD_CIMB_IN_PROCESSED') + fileName,
//     // );

//     // // console.log(
//     // //   'data to be decrypted in pgp format :' + dataToBeDecryptedInPGPFormat,
//     // // );

//     // const encryptedMessage = await openpgp.readMessage({
//     //   binaryMessage: dataToBeDecryptedInPGPFormat, // parse encrypted bytes
//     // });

//     // //console.log('actual encrypted message :' + encryptedMessage);

//     // const { data: decryptedData } = await openpgp.decrypt({
//     //   message: encryptedMessage,
//     //   decryptionKeys: decryptionKey, // decrypt with password
//     //   config: { allowInsecureDecryptionWithSigningKeys: true },
//     // });

//     //console.log('decrypted message :' + Buffer.from(decryptedData).toString()); // Uint8Array([0x01, 0x01, 0x01])


//     this.direct_decryption_from_terminal(this.getValueFromConfigName('TNGD_CIMB_IN_PROCESSED') + fileName,
//        sequenceObject.current_date_folder + sequenceObject.decrypt_file_name, 
//        sequenceObject
//     );
//     console.log(
//       'File decrypted as :' +
//         sequenceObject.current_date_folder +
//        sequenceObject.decrypt_file_name,
//     );

//     this.info(
//       'File decrypted as :' +
//         sequenceObject.current_date_folder +
//        sequenceObject.decrypt_file_name
//     );

//     // fs.writeFileSync(
//     //    sequenceObject.current_date_folder +
//     //     sequenceObject.decrypt_file_name,
//     //   Buffer.from(decryptedData).toString(),
//     // );

//     let moment = moment_tz().tz('Asia/Kuala_Lumpur');

//     await this.logService.updateLog({
//       file_name: sequenceObject.encrypt_file_name,  
//       from: 'TNGD',
//       to: 'UTMB',
//       status: 'DECRYPTED',
//       description: 'Decrypted The TNGD Input File',
//       source_path_with_file_name: this.getValueFromConfigName('TNGD_CIMB_IN_PROCESSED') + fileName,
//       target_path_with_file_name:
//         sequenceObject.current_date_folder +
//         sequenceObject.decrypt_file_name,
//       decrypted_date: moment.format('YYYY-MM-DD HH:mm:ss'),
//       updated_date: moment.format('YYYY-MM-DD HH:mm:ss'),
//     });

//     // this.modify_TNGD_CIMB_INPUT_fileAndEncrypt(sequenceObject.current_date_folder +
//     //    sequenceObject.decrypt_file_name, sequenceObject);
//     // return Buffer.from(decryptedData).toString();
//     return;
//   }

  ///==============TNGD-CIMB-INBOUND DECRYPT================================================================












  
///=====================TNGD-IN MODIFIED WATCHER ============================================
start_TNGD_IN_MODIFIED_Watcher(path: string) {
  console.log('start_TNGD_IN_MODIFIED_Watcher started...');
  const chokidar = require('chokidar');
  const INTERVAL = 3000;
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
      console.log('New TNGD-CIMB-IN-MODIFIED-INBOUND File  Detected : ' + fileName);
      this.info('New TNGD-CIMB-IN-MODIFIED-INBOUND File  Detected : ' + fileName);


  if(fs.existsSync(this.getValueFromConfigName('TNGD_UTMB_CIMB_IN') + fileName.split('_')[0]+'.PGP')){
    console.log("============================================================================================================================")
    console.log("Current Modified File :"+fileName);
    console.log("File Already Encrypted To :",this.getValueFromConfigName('TNGD_UTMB_CIMB_IN') + fileName.split('_')[0]+'.PGP');
    console.log("============================================================================================================================")

  } 
  else if(fs.existsSync(this.getValueFromConfigName('TNGD_IN_MODIFIED_UPLOADED') + fileName.split('_')[0]+'.PGP')){
    console.log("============================================================================================================================")
    console.log("Current Modified File :"+fileName);
    console.log("File Already Uploaded To CIMB :",this.getValueFromConfigName('TNGD_IN_MODIFIED_UPLOADED') + fileName.split('_')[0]+'.PGP');
    console.log("============================================================================================================================")

  } 
  else{
    await this.encrypt_TNGD_CIMB_INBOUND(fileName);

  }
    });
}


///=====================TNGD-IN MODIFIED WATCHER ============================================















///========================================TNGD-CIMB-INBOUND ENCRYPTION============================================
async encrypt_TNGD_CIMB_INBOUND(tngd_modified_file_name) {

    console.log("inside encrypt_TNGD_CIMB_INBOUND...");




       
let currentDateFolder = this.getValueFromConfigName('TNGD_CIMB_IN_PROCESSED') + this.getTodaysDateYYYYMMDD() + '/';

let sequenceObject = {
  modified_decrypt_file_name: tngd_modified_file_name,
  encrypt_file_name: tngd_modified_file_name.split('_')[0]+'.PGP',
  current_date_folder: this.getValueFromConfigName('TNGD_IN_MODIFIED')
};



let modifiedDecryptFileNameWithPath =  sequenceObject.current_date_folder + sequenceObject.modified_decrypt_file_name;
let encryptFileNameWithPath = sequenceObject.current_date_folder + sequenceObject.encrypt_file_name;

console.log("Modified Decrypt File Name With Path: " + modifiedDecryptFileNameWithPath);
console.log("Encrypted File Name With Path: " + encryptFileNameWithPath);
let moment = moment_tz().tz('Asia/Kuala_Lumpur');



let encryptionPublicKeyArmored = `-----BEGIN PGP PUBLIC KEY BLOCK-----
Version: GnuPG v2.0.22 (GNU/Linux)

mQENBF7rC0UBCADmJhoT5ubiVGhC4t+5agU8FdHshTSkFz7C3L3AuPxy6Iq6GkYp
m3jcVjYbQeN+8+Ijrli+YZxkzlIGpMYjrB7xdMC7IRaVFH/pTMzTFDEWcV2iHnXy
izJEMpRsNb8qYB32WlNVVZibRABNGwbseMyOwt76xBZgWSMYpY2BBNmv4Ld1DmkI
hnuICjVbAazyAOf7UdcnCATQek74+ZR7ESMkPTHHUriZDYRENxIPPBu33p/aivYt
BJl+ZbpEX8Y7qo75yZvL8xDQJ4XjSdQbjnOJU5hqcF2awAwLdHJU9k8bNNQHdaZv
FEGGHkADMhDPox9cZx1XIHet3ZocC5oDlOcVABEBAAG0PmNpbWJzZmdjb21tb24g
KGNpbWJzZmdjb21tb24gcGdwIGtleSkgPGVzYi5teXN1cHBvcnRAY2ltYi5jb20+
iQE5BBMBAgAjBQJe6wtFAhsDBwsJCAcDAgEGFQgCCQoLBBYCAwECHgECF4AACgkQ
i+22Kha4bNBSMQf/STeYBzRZYD+GCYZ5fYrwws5Gkq1Da+EfZof0dkHQg4mp2xgL
8TMsJon0kvV022YVmx+rAPYiRNOZFOTD6C7ttVDdD2J31ju2kKYgtSpN6FsTmE2P
piSY7MskB3LNt5yAstZ+DN3eRfMQeyKeKvzQIyx6Jp7myXpwZJHQBOyvdnbNC+qd
lgPxNloV6aP5y3h2N5HhkGXIYEXNEx0/K5UIDdgjHF4co2nvC++ezn/vaibbZjFc
G/ET8PmRceF+9MhXLvCpE2e0PINvSCJHLE6mXjFPERBnmbmGbTSLeoQafldEPrVB
1plztbR0l5p1aFyI/uNYpdRrkw+tJ2SBnkNfxrkBDQRe6wtFAQgAmx46GtyRRi71
+OXV+Ev7949AgQ6Zxsy7ASyhzJazOuaKjPAamh/vNlbGiy3BHdIBRnhDSDLoe7P8
tczlPFHW1MRCzEEPdw/ysgO/u6faLWnH3mKEL0w/ZQLicnTV4Stv/Yu/bNBvFbzN
V9GT2fVAPFSNN7AZTPjcggY8GW6D8dZIvLoFinQfwpalocmiAR5a2/mast2YFZM5
4yG77eWs+EDRzU6lFqLy88uajelE0i19W1DzKpFVX1+u+efu/D9aqbFpDmvwUB/J
lnOmMmbDOjCm7aC+gsU2iUtB3y6Nht1PToMf0vhrbpSg1dCtStX+Ud4YRU5Yc+z+
gdgJWbP2SwARAQABiQEfBBgBAgAJBQJe6wtFAhsMAAoJEIvttioWuGzQtsEH/jhi
PzaQJgxRShoep1ia2fR4x6t2W5THCK0yX30mIEt+BJqP90WMA0iN6qDL7lil/s8W
wXquDMXmwTBn/CNZCxUnCPcgCS7oGvbbhmDuH/cTJDasCVA+1QZtpi4tDHTvSRkN
j+5BT/Dq4pqwkhT6f89Uo8Ya3mJOL2s9QQ6QbT2hriE1BC5+AaV7mRKyvxoGOjQ8
v7Hsd5xGAcynTrSBh5Jzby3Ykf4ezWwNwlkKmPjQYLwvIZkQ+IqbT1EMlcIkilzB
0wQhoV/UO/VSCYALBLb7EYye/TmEqJcx0fdrf82eX6ez8+2duSjCAjwKKLkAhIkl
XDnp/oiFXH6O/e/eY7w=
=9ZTY
-----END PGP PUBLIC KEY BLOCK-----
`;



if(!isProd){
encryptionPublicKeyArmored = `-----BEGIN PGP PUBLIC KEY BLOCK-----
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
}






    const encryptionKey = await openpgp.readKey({
      armoredKey: encryptionPublicKeyArmored,
    });


    const plainData = fs.readFileSync(
      modifiedDecryptFileNameWithPath,
    );

    //console.log("Data to be encrypted: ", plainData.toString());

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
        // console.log("***************************************************************************");
        // console.log("*                                    WARNING                              *");
        // console.log("* CURRENTLY  INSIDE encrypt_TNGD_CIMB_INBOUND upload_TNGD_INBOUND_TO_CIMB *");
        // console.log("* IS COMMENTED FOR TESTING PURPOSE. UNCOMMENT AFTER TESTING HAS BEEN DONE *");
        // console.log("* FOR NORMAL WORKING CONDITION    (LINE NO - 1270)                        *");
        // console.log("***************************************************************************");
       this.upload_TNGD_INBOUND_TO_CIMB(this.getValueFromConfigName('TNGD_UTMB_CIMB_IN') + sequenceObject.encrypt_file_name, sequenceObject.encrypt_file_name);
       //this.upload_TNGD_DN_INBOUND_TO_PORTAL(this.getValueFromConfigName('TNGD_UTMB_CIMB_IN') + sequenceObject.encrypt_file_name, sequenceObject.encrypt_file_name);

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



//========================================upload encrypted file to portal to test=================================
// async upload_TNGD_DN_INBOUND_TO_PORTAL(
//   localFullPathWithFileName,
//   fileName

// ) {
//  console.log("Called upload_TNGD_DN_INBOUND_TO_PORTAL...");
 
//  let remotePath = '/home/tngd/TNGD_INBOUND/test/'+fileName;

//  console.log('remote file name  :' + fileName);
//  console.log('remotePath :' + remotePath);
//  console.log('localFullPathWithFileName :' + localFullPathWithFileName);


 
//  //const SSH_KEY = '/home/ubuntu/key_certs/SSH.KEY';
//  const SSH_KEY = '/Users/rangaswamy/WORKSPACE/UTMB-PROJECTS/tngd-mail-engine/test/SSH.KEY';

//  const Client = require('ssh2-sftp-client');

//  let config;

//  if (isProd) {
//    config = {
//      // host: 'esbssp.cimb.com',
//      // port: 6039,
//      // username: 'UTMB_TNGD',
//     // privateKey: fs.readFileSync(SSH_KEY),
//    };
//  } else {
//    config = {
//      host: '54.254.75.138',
//      port: 6066,
//      username: 'tngd',
//      privateKey: fs.readFileSync(SSH_KEY),
//    };
//  }

//  // let localFullPathWithFileName = '/Users/rangaswamy/WORKSPACE/UTMB-PROJECTS/tngd-mail-engine/test/TNGD-MAIL-TEMPLATES/20231107/test.hbs';

 
//  const client = new Client();
//  //this.logger.info('New TNGD DN File To Be Uploaded to CIMB Inbound :' + localFullPathWithFileName);
//  console.log('New TNGD DN File To Be Uploaded to PORTAL :' + localFullPathWithFileName);
//  client
//    .connect(config).
//    then(async () => {
//      console.log('PORTAL Uploading Path :' + remotePath );
//      this.info('Portal Uploading Path :' + remotePath );
//       this.info('uploading to path :' + remotePath );

//      return await client
//        .put(
//          fs.readFileSync(localFullPathWithFileName),
//          remotePath,
//        )
//        .then(async (response) => {
//           console.log('SFTP TNGD-CIMB DN Input File Upload To Portal Response :+' + JSON.stringify(response));
//           this.info('SFTP TNGD-CIMB DN Input File Upload To Portal Response :+' + JSON.stringify(response));

//          let moment = moment_tz().tz('Asia/Kuala_Lumpur');
        
//        })
//        .catch(async (err) => {
//          console.log('TNGD-CIMB DN Input File Upload To Portal  SFTP Error :' + JSON.stringify(err));
//          this.info('TNGD-CIMB DN Input File Upload To Portal SFTP Error :' + JSON.stringify(err));

//          let moment = moment_tz().tz('Asia/Kuala_Lumpur');


//          // this.error('SFTP Upload Error :' + JSON.stringify(err));
//        });
//    })
//    .then(() => {
//      ///console.log('upload_TNGD_DN_INBOUND_TO_CIMB::Closing SFTP Connection...');

//      //this.info('Closing SFTP Connection...');

//      client.end();
//    })
//    .catch((err) => {
//      console.log('upload_TNGD_DN_INBOUND_TO_CIMB::Final Catch :'+err.message);
//      this.logger.info('upload_TNGD_DN_INBOUND_TO_CIMB::Final Catch :'+err.message);

//    });
// }
//========================================upload encrypted file to portal to test=================================




///========================================TNGD-CIMB-INBOUND UPLOAD============================================
 async upload_TNGD_INBOUND_TO_CIMB(
    localFullPathWithFileName: string,
    fileName
  ) {
    
    // let fileName = sequenceObject.encrypt_file_name;
    //need to uncomment for production
    let remotePath = '/Inbound/'+fileName;

    //comment for production
    //let remotePath = '/home/tngd/TNGD_INBOUND/test/'+fileName;


    // console.log('SFTP remotePath :' + localFullPathWithFileName);
    // console.log('localFile :' + fileName);
    this.info('localFullPathWithFileName :' + localFullPathWithFileName);
    this.info('localFile :' + fileName);
    this.info('remotePath :' + remotePath);

    
    //need to uncomment for production
    const SSH_KEY = this.getValueFromConfigName('CIMB_SSH_KEY');



    //need to comment for production
/*
const SSH_KEY = `-----BEGIN OPENSSH PRIVATE KEY-----
b3BlbnNzaC1rZXktdjEAAAAABG5vbmUAAAAEbm9uZQAAAAAAAAABAAABlwAAAAdzc2gtcn
NhAAAAAwEAAQAAAYEAqvmyFP//Q/dooMefu1kQEo/PQLH35yGwYEGx9OlYZ1IDIlnSl8X2
RwgeWyVRaF8Po9xEdqSPBxim48wSO4XnFNHtJ1jMQruzVhe5fKs+la1bVY75ALrVcfu1IT
9sd0+SHaJ/vcTxXKXrZ+VPckzBVabJEh+UZsx3FF1EAFFKe/g5vTKX16OZ26uzHWo8ZTJL
xyKtKy47a2ONAawwLp2UNyqDXcdquJp+VRhwoulWNWK6pGGcOI7mbm3L+Bmd53z4bwhk7x
PzD8zNLyFyCa/mlV60nW4EcEtEG9lSf7GvAiSG+6/jtd4WdnfvyBAsAOol5H3oxjOSoZCG
G9hkRMFSBoZ6Gu7oQZJGLHD0NWpDPTwCgHyGk9lyFN8bQiJyrIZFplC/iInaT7OJcLrMJH
gOsXx9hdOPvkExd9zVanFUQnSN5cQpps1TRrLSePfw/r7el4x/vajjMD4XCqaa1sT6Vx3N
NvvsMI7y9tW7ipMFMmPFUa8DCaKpBaVqI5N7ALvjAAAFmCGyop8hsqKfAAAAB3NzaC1yc2
EAAAGBAKr5shT//0P3aKDHn7tZEBKPz0Cx9+chsGBBsfTpWGdSAyJZ0pfF9kcIHlslUWhf
D6PcRHakjwcYpuPMEjuF5xTR7SdYzEK7s1YXuXyrPpWtW1WO+QC61XH7tSE/bHdPkh2if7
3E8Vyl62flT3JMwVWmyRIflGbMdxRdRABRSnv4Ob0yl9ejmdursx1qPGUyS8cirSsuO2tj
jQGsMC6dlDcqg13HariaflUYcKLpVjViuqRhnDiO5m5ty/gZned8+G8IZO8T8w/MzS8hcg
mv5pVetJ1uBHBLRBvZUn+xrwIkhvuv47XeFnZ378gQLADqJeR96MYzkqGQhhvYZETBUgaG
ehru6EGSRixw9DVqQz08AoB8hpPZchTfG0IicqyGRaZQv4iJ2k+ziXC6zCR4DrF8fYXTj7
5BMXfc1WpxVEJ0jeXEKabNU0ay0nj38P6+3peMf72o4zA+FwqmmtbE+lcdzTb77DCO8vbV
u4qTBTJjxVGvAwmiqQWlaiOTewC74wAAAAMBAAEAAAGAQ0TUvRBvpZUdFE0WWobTHQp515
Ft4QFPPL/8PUjl4FjTJNvEULSxjgbyspe/LNph8+2A/lEGeRtI5k1vSv4HChkCPr3gN81T
5OaWsydJC2jWi5YiABiCTENlY3xpt5OWAJTjv41SDUq2kP0WwfjTBFkHuVq1b7C4lUmQrL
NPI/Fo/jh+p3gV2+j1IvieZI5iZCoPifK5rCnR27uchWq4WvAeGXKRWapnVCG2h1JY+c4r
cut4pIQMw5vtaWLizqZLD+/j/QB9QtHDB3BYunLgPCqQeQLv4InhijWRNNvSpz/Crttg0Y
mYiQUybqwz142WOGT5uNWHbVgRLxzVkidwz6nAWGFyU3yujxOlCRar9gLbJQ7VWzqVUibX
2Sn9OguYHiYNcmFTuebmKAv1yf0pJjfwFkrbPUnPcuQjwD+nwIYoTJfBAqjjWf0VEc3JEV
G86d1OTONsCCjKRVf2MEwskCm+XTLzplNDczM82laL6lBPiGRLHNG3oE2a0DGijKaxAAAA
wBxFjmQgJ9dXnXBCugYRT/d9Tx8hOLvwr7HeQxBUhrfRZQV8JMKnFPPHDiSkvd+6KyBKOE
NvJlDOBCAoO342uXVLwmtdGjoU0xXNAzvHENv7uW0Qg7KXUxm/waZw4pDp66IYyy+sjUDa
OZfHHoPGMmrBfFo+uD0u99Xh1KMHyVjytrO8gsaHxKWwKX+toaOwSAtUTAO/ybbbsNhUKe
aLLj8TvFpcj+qeJIeETotnKdtmIWLGhaINCU4l+tqCYYi/NQAAAMEA1jcwolMGoCgGR+Eh
MzP82GZ+Oy7UvAc8indFK7CVdM65wG7iLRWEzAha78IXQA3lg14Opj0XidOcmdvSIRpg9O
g/kp7k5hp+FfGDk0Cyg/Y0reEqCRVXR5TSsQbOnnKmLO6ZYVK0+v2guCPEXCVGzbEg8wW5
O8ObSz4NUP6d/WJgaRlLBF+1kq0xJmCn3I80EwCxTh6YwIw50ZwQoXW0E92qnyXCf5/qGH
iceKV7qTrT13RfAjZiBRI/Y/Qs7XD5AAAAwQDMU1CWI3V5BAUr3JW2T3y8Rs7duG5oAl0C
ceS3pNnw6VOGWcKmS8o9ooJFPc21jsiYX4pnIs7RpkU+N1beImZcNBXqb3+etj1h9d98K3
siBwk5agYdseGCM3+FBuMMphU5zRmmMzQISV9xkm9sjpjgMxGxOYtU4TMLLREly3h285IV
IAv+GMThnj8nN0LJ0RZVJX590d1E9yEZ2COHFcgFiJEBet/DO3wDCrTXiS4Rc+cx2pRzUK
H29keSfnHsZrsAAAAedG5nZEBkZXYudW5pdmVyc2FsLXRydXN0ZWUuY29tAQIDBAU=
-----END OPENSSH PRIVATE KEY-----`;
*/
    const Client = require('ssh2-sftp-client');

    let config;

    //uncomment for production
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

    

    //need to comment this for production
    // config = {
    //   host: '54.254.75.138',
    //   port: 6066,
    //   username: 'tngd',
    //   privateKey: SSH_KEY,
    // };

    
    const client = new Client();
    console.log('New TNGD Inbound Upload File Found to CIMB Inbound :' + localFullPathWithFileName);
    client
      .connect(config).
      //  then(async () => {
      //   return client.mkdir(remotePath, false);
      // })
      then(async () => {
        console.log('CIMB SFTP Inbound Uploading Path :' + remotePath );
        // this.info('uploading to path :' + remotePath + '/' + fileName);

        return await client
          .put(
            fs.readFileSync(localFullPathWithFileName),
            remotePath,
          )
          .then(async (response) => {
             console.log('SFTP Inbound Upload Response :+' + JSON.stringify(response));

             try {
              let currentDateFolder = this.getValueFromConfigName('TNGD_CIMB_IN_PROCESSED') + this.getTodaysDateYYYYMMDD() + '/';
              let inputFileName = currentDateFolder + fileName.split('.')[0]+ '.txt';

              this.info('FILE TO BE UPLOADED TO EMAIL ENGINE ==== :' + inputFileName);
              console.log('FILE TO BE UPLOADED TO EMAIL ENGINE ==== :' + inputFileName);

              this.upload_TNGD_H2H_INBOUND_TO_PORTAL(inputFileName,fileName.split('.')[0]+ '.txt' ); 
              } catch (error) {
                console.log("upload_TNGD_INBOUND_TO_CIMB :: Error while Uploading to Email Engine in PORTAL: "+error);
              }


            let moment = moment_tz().tz('Asia/Kuala_Lumpur');
            await this.logService.updateLog({
              file_name: fileName,
              from: 'UTMB',
              to: 'CIMB',
              status: 'UPLOADED',
              description: 'Uploaded The TNGD Input File To CIMB SFTP Inbound',
              source_path_with_file_name: localFullPathWithFileName,
              target_path_with_file_name: remotePath ,
              uploaded_date: moment.format('YYYY-MM-DD HH:mm:ss'),
              updated_date: moment.format('YYYY-MM-DD HH:mm:ss'),
            });

            this.info('SFTP Upload To CIMB Inbound +' + JSON.stringify(response));
            this.mailService.sendUploadNotification(
              'TNGD-CIMB-H2H Input File : ' + fileName + ' Uploaded',
              fileName,
              moment.format('YYYY-MM-DD HH:mm:ss'),
              'TNGD Input File : ' +
                fileName +
                ' Has Been Uploaded To CIMB',
            );
            try {
              this.moveFolder( localFullPathWithFileName , this.getValueFromConfigName('TNGD_IN_MODIFIED_UPLOADED') + fileName )
              
            } catch (error) {

              console.log("Failed to move folder after upload to CIMB : "+localFullPathWithFileName);
              console.log("move error : "+error);
              
            }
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
              target_path_with_file_name: remotePath ,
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
@Cron('0 */3 * * * *')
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

          console.log("=============Adding new response job to the Que=============: ", fileName);

          const job = await this.processResponseFileQue.add('process-tngd-h2h-response-file',{path, file_name:fileName} );

            //await this.process_TNGD_CIMB_ResponseFile(path, fileName);

        //}
      });
  }

///======================START CIMB TNGD H2H RESPONSE FOLDER WATCHER===========================================


// ////======================PROCESS RESPONSE FILES===============================================================
// async process_TNGD_CIMB_ResponseFile(path: string, fileName: string) {
//     const fileExtension = fileName.substring(fileName.lastIndexOf('.') + 1);
//     console.log('Processing new response path : ' + path);
//     console.log('Processing new response file : ' + fileName);
//     this.info('Processing new response file : ' + fileName);

//     let fileType;
    
//     if (fileName.includes('.txt')) {
//       fileType = 'txt';
//     }
//     if (fileName.includes('.ERR')) {
//       fileType = 'ERR';
//     }

//     if (fileExtension.toUpperCase() === 'pgp'.toUpperCase()) {
//      let decryptedData = await this.decrypt_TNGD_CIMB_RESPONSE_file(
//         this.getValueFromConfigName('CIMB-TNGD-H2H-RESPONSE'),
//         this.getValueFromConfigName('CIMB-TNGD-H2H-RESPONSE-DECRYPTED'), 
//         fileName,);
//       let assets = this.logService.updateDownloadStatusLog(
//         fileName,
//         fileName,
//         fileType,
//         decryptedData,
//       );
//     } else {
//       console.log('Found Non PGP TNGD CIMB Response File :' + fileName);
//       this.info('Found Non PGP TNGD CIMB Response File :' + fileName);
//     }
//   }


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

// //============================DECRYPT TNGD CIMB RESPONSE==================================
// async decrypt_TNGD_CIMB_RESPONSE_file(path: string, decryptPath, fileName: string) {
//     try {
//       console.log('decrypt_TNGD_CIMB_RESPONSE_file  : ' + path + fileName);

//       let certName;

//       if (isProd) {
//       certName = 'PROD-TNGD-CIMB-DECRYPT-KEY';
//     } else {
//       certName = 'UAT-TNGD-CIMB-DECRYPT-KEY';
//     }

//       // const decryptionPrivateKeyArmored = await this.certsService.getCertByName(
//       //   certName,
//       // );

//     let decryptionPrivateKeyArmored=`-----BEGIN PGP PRIVATE KEY BLOCK-----

// lQdGBGO+RrgBEADAvBkuUJTyJuDy+AfKVV7s9Fn4xBuFmqHAeAX/BACwdUC+RuXo
// BwYDvPQc5/0iCBZnvXeWm/Fuxwf32WbrE6gNgDvZTp1qdqHwlnjgHdKaXqhPbYFq
// ICsu+jPeof3DOqT8YKUHEti/uWxDP+DzcVBNcKQUUqxhfLOnAp2Dlu9zRwV8bdHR
// AdgROZhxCe/MTZm/PuNPBGtFS2NUkb4FLp3+N0zVHuvKdIqRnT0Wve9gWrCrWonj
// v6GztybAXDexKj8utwgs1rNIyqyqJZVpiZPQfksePfgVjzXGXGSZF61sCvDA4q3p
// asOGduDKkYpOiw84nVtQRzdTMsKn+fi20Tpp/ulsIat+aqpYXL4JrOvl361m9lb6
// 13qQYAoL3TCg0xovEgBY1AtXfrbeY17572q9GP2LZU25/PyuaPXphW1wdlR+E0VM
// PEVUw8Y6kKix397ZLBrNBI0DsovpHq8cS9+26XHSNI+27n3ijhFfwpFJEc2sdLwn
// STKRtu795npY8qNcBOOUhsNDZPRjOqtBR+iDPfA4oZt5LK7dTjuRCtLfCl/zYq30
// 56Fw81JeZl0R/RnzEQsczkI4979ZoFe3HHdyBEzJ+mpx9fZixSUkmzchrJ4KTDaB
// ICAU2UApj23lmE+wQIZ7Hc5IfFCWMK7E1XkVBHCLLRDwZM8C7yw6sbgtAQARAQAB
// /gcDAjVTQ4mjBJus/00N73kZtsUhmKgA//CFzIsRNPspfOlAx52vLnKv3WYcFnLE
// 0SAp4ScqpCVeNL1BbjgOF3sYPTgoTj7QA52sssPgw/faXpsAe5fycr1eQAahCE4c
// eFpg94N2cf8iwcSbCfH+WJPwxoigUX/2hWlrj2mgQ6tIaLhsiyC6KLF3R2xpRy/a
// JXAmVXfGjlbKb2B7K+sEz0Hv6kBT5iZFDQcZ5PYV61alDcIB4Aw3RyiiHW4dytCn
// U/FzqKm/FoBirLBZL8Uno4FsFSf8Zjs8BDTKmA040jfKm5kPCHpqo4PcT2q29x2o
// 5L1vqm5EzvhiiK6npE2419AfkFbMj3/fq5EnhQ3ThAIUvbZLZ131g8C5LFQk0HIB
// 3PStV96ZaF2n7Lw3VA6VPzk7IPejhlU/nvlV3pGrA168Lh2cm27pZYv3D1ZbooW4
// +gYfg0sTXgOt6b8B0gDLARiK9pdbbTJfQxv3WZ3dppm/jPQZcBx7mB73u/SM/E+g
// doXTOfzSWozwI4qVgwSH9pj35j7quB/bGeupIbBkzZsP2QXM481RPRj/voOjBPDT
// hHyzqohblVYX+komEAHLeobYQpvf66ktqoOS136DA8ON6JZaXhBm5qZyYF9th+5C
// IlGqZv2B6V2zsw1PyfsrduGDnH+QW7ne8APeI/fmsVKmUN/GyxiFdOySaQc91dhu
// UvRGMJlQKhRXrv+1XgQWKZD2Z2f/V7GII+s54kdZDEh0gFdEjesy8SlO8gK+ac75
// MKuAidTgOzIVIdZYfll593PDqLH/wFsJM0rxvrP4gyec8MKOqFULejX8gtjDBLFr
// VoLfKiYkURfnu8OuCaA3pqBfHiyCeiyvBDuL9e7bHFSix7oocn3J1m8lHawQiyo1
// Wei8c5BoK5ad3cTV9ZTWQAL+fc3b+nD4VW8/IClNQCt7rdMwrC1+YLg7u0uIk/kI
// 08AqKDJ5vZS1mOzjhMVqSbXsQypaqN/Bun/4E0nAbzngtby/pM6q6rkgPrz9pFRk
// vbeVfNv15FZi/an8eBLjFi8uAHcOQ4FOIZNc5tKIXKnYQ9xx77UkPlHQrrT/SFf5
// PlbLv55wRI+T8BSLZ+S5D3I9uebieDc2PcZTAnR0paesltq6CSalVD7uPnRC/FKP
// xI4j49dujxn73dVG3HYi5R+/N5SSRIV9nzs5lmrz7z9Nyf5B52MspQfihc1bHgEC
// HwGriq1oNep2G75Vio6Poh+Qjzc5qfq8gVG9HCCVhGP7QvJi1lURCS3zpM8rvccy
// N2U3yLoEvPRj0X8YbOPlMjHYqX8yEDTtdldZDMctXHIT6N682h8u6t/zRPJlOHto
// k/J2RG0l3oylZn5CYq5pGsrLBg+NSje8jNtb99ipvIY4keLGrCg1zt7mrSJ++oMs
// uonV+K1u1spsab5K7KiaIH1lvklKQgjh5P9sGhH52WoJF0eBl81DRnO3BOJZZxYq
// EAMsw7297iXN/wRY1oXLNLPe7gaqrURyd6yE4g9oqD1HNOO0S7+dl5XxWs4c9NXz
// KFZ0X+SIaZMOO0MtURChWCwmVqH4TSqK6E9O/UZv+ivAEUGw1qGLFgPuTTOBWBmS
// 8sAH1BYiNfEFM5uig06A+5Tesh10uiYMlKYxB8TGOUGjDqFfxd5N8br0XV+0VgSd
// BpPwTY8jNRYHJUDhEonIF8bWILU1u5iIy9ebLam6zbGX7K+gtIeZ6d3AH6mt8J8H
// 7bdLnVIakK8g+EYRq0tqMKvsItF9yPPMJvYCJlkJ8qWWntRtbHPZE8S0OUpFUkVU
// IENIUklTVE9QSEVSIChVTklWRVJTQUwgVFJVU1RFRSkgPGplcmV0QHV0bWIuY29t
// Lm15PokCVAQTAQoAPhYhBKKys8ljkZPSdhCvmtzEY55AWJeGBQJjvka4AhsDBQkD
// wmcABQsJCAcCBhUKCQgLAgQWAgMBAh4BAheAAAoJENzEY55AWJeG0VIP/2dRhxVl
// gswhX5L5BQ8OUmPczSpggoQ/ZRSp/Tbji8JCt9oDt1qbJ3KwXRvR2eEtb8bPANsu
// FSBg5nSS8mlMcUOKSnFz6tXO9JPjfsRypn7lagx+ENwb8Lrc4C5hzE7HW4e87ejy
// XQLZco8nt7eIrWXCPU3kL9Edl6rgS8yNLpp3kYdXSKg/5Gv0By63nIaMkMU2Rrpo
// hTMZuC7R2Uw1IRkES/P4UNy7zgLIZCmJ3w3ftqNu+vgxJCUmPmfRCpdkBTj6ZXSO
// 8FJ1hqyBchGGkCupWf4poDslkqgyYaBy3rU/YEptIYvIFmCGqYnr3VxEfydC9j4i
// itvCZh6EWlrgJy75zJxLBmukuehyjF/WBpen9BRBCYAdaWm9JzmcCB78ORB+tlAe
// EMNQFKAJWi28R5NLAhy6M9TQ1yzm7Ofe2WGrSYcH9tpWLY3QWy/n7oIZknJt5mnF
// /AyyNlLVwqlrY2gJALHoeM9qTeTe76o1CUoCVma+9wsrOzdqPBQh3AIDwMUoX/Q+
// U5AnaVGFihcNyNovg38g9othSU8RDFCRFNVlPtQhOvwCi8A631t3yPnGGNy/IKxx
// XK+ydWjzXSI6tOI/NMrYC4PR9997UfBXjkv0EO94vwAYZrZmd9PFIInspJCKwCX9
// dnPB/Yqm6zqQF52jYnqdZOGwskq0Otnn8y5XnQdGBGO+RrgBEADJGPNrd0kZWV6i
// gs13JCOzZB/+FqjyfzytEZkNUEIg5i/vK9OzbTvHbcY3FdImauJI6fMC9y/UE/nX
// 38rz4cvUHAIWZcq3w6p4wuPdW5PKBD8KWx59iGZpZY/UM/VGuyHmCsdD/pIqsqoe
// Cg35XSe1N0BHQxrKikKqk06DyhL24HY44g6Jdl3jWNYMetS18OsQM0m4vXKeRDCZ
// Tc4rzdWTKibqfZFf1qyNbTwdSWRQFdhA0FeJGX/iP4F0s9bv2h0qpRjRGbUZ0fXN
// 3NMy1UXCgUj1z8i1KU5NUAEceCZgXR0wIPUKAgEs3685orPjsH82cCNx1ZE2L2ib
// lBEVnnf/ikAqhBfqit0/VIUxsqLKBPOMReFezqNEJkWHy3yAc9Dv2QB26iplMf1A
// zP0J8wjpcMmBAMLCyx8fTC6XSj9RKZDWgR8M+Gmki2L97JevaD37m3WEY6EJrZdV
// a9p+DEUx90gJqMFM/EZxMEV43RmNTk/WnUPROsaOClHn+qE7/3QSC2Du3OYzmZtQ
// q2Bddmx00br2Nw9f9xJ/PsUQj+h7ya1LHKmVVAuSXlkcfSCy27F1bwS4t+Nk4gN6
// lu2rWJqoxJlkM7jEO0fg3TBNvoflaktfqXL6ER4P3vsc3JXGmPm8vmMTg86okBCJ
// Bsc99DQoBVR67NVL+8Yw6chkPILdNQARAQAB/gcDApdsXyW8Mepl/5BVZdtgbtKc
// BZe8Z++nD3RMI/C57m6+25bm/37FzA9q6891QjNpBHT31V9KdWp3B10LZPpif7nV
// mPSsPsHgIFUdDGrY44OcrY3e0mISwcgzlls0HIUAlQdVmzOkw0VKUMlw12KU/TAi
// m3pYbTA9X+i1Tbgp43YAeYkoyX/5I8FELiBNCDji6ugdReM6CXJtN0dqllII7ogY
// RmTBY05AsS/t0SyuxObvKdmklYgt3SoHYbVva3Tp4l1pnMj9esUR9zBNwfHtO4oh
// khi3RNb1ZGeY45CaL4uwZPGglEayzgfQ86H4EwYYcSUVgNXiVL80yYmHyxa/mewo
// dUwstfokuiWmFqwpB0CbYpaNKEQ49dgNs2LU4I/tXec7mP56hUotnXG8+xDQZng3
// pwfr8ZEs8JJNqLN0ToTa53zk+uTIXlJHDQRZYEFq4HP9gZ96ymI5a7tHS0SHAlDD
// 82lkUaV/341Jl4BfaCybGN421KhAtOKmNX1GXyn6N5F3Sr4LeXjzA/cFi/5hCV8+
// C/8P6f+PYNzPL/Vg6+6eDxpUf1Wp9BTDmyyKOJSLLS2KEdFf1Vx7/fdG6Ep+elrc
// N7pT+JANjwAFaIX4Wi1XY6rY8ZqhkXLwFAf62A34NSd0wVaQ8W0p7AD4HGEtYGbG
// ThC/+Yfsec2bXmPhdbp72q9HQMxZuYppHn7Gugv5Ioa3FJE8C6xOHmtze6062IZi
// JJ6FawOAT1VefxbmSfiEUYVHzrE+KkpYHHIQgg56jmG9Vk9vEsMHlA5RvOxj4Ve3
// WIA2eqQMfIp2NMgSyoPa1mY1yIZ7GzbY0J1zSFkpCq5ClGZ3DZK+LzIetWwBgZCq
// ScFMbXiT2JuPr7r1w/ACkk2f/NY1ACuOedCLtaNaKHD5XwPFDVrc8X32dxi8Pm6o
// hWffqTQSSYQcD7/xYB9F4wBH9MI9olMiTJLJ0d8BGsV03A5nlMzFtC2d0qBwRnJ7
// 2fL9w2yblcZ4S8+pb6j2qpYqXmRO+vKkgXTm5dv+H5lmavvoIhZvYklyci2tzi71
// JJ2HVi2U1ctwOoXLljPxq9ncZ9ZIP9rhncVqKm5BSMFMDVAZnzGV/N5k0jnhArs6
// R4e3Mt4bMOAaOdale4pGAvAKPg7TedVIAFbZVpS7Appd0ktkTReNkaLY1V0eVHjR
// FMv9ytKYyJm6QKMc+CV6NEW7t6cwHz43r/YDWVeeMvOylxIGcAZShCxk3uTs3nmf
// HXHCKRWloZ3sXNd4mP6sIa9yB6tPpumHzU8lpFcrieov8D1Bu4WBBuzsEbnNCMud
// iVb4Tfv5bCMdRGoV0oY67AsSCJTTgfghGmRyohv9z6yswFoUa6Djgv9K+12Ncrqy
// 0jh5uKbiqzKigk/f19BFxnojyIHgFIyWcsFFLLeLBG1HKlLeLNoVh8P8Co/pHdb1
// SMr2L046OUAgIIDSXVNshsv0qS5haQLNMyFOV5DrEHdTuAXVn+CF2SWX+HNBtLEv
// vGvUKVdB970QpyrWE868qHyvpCxLrpt7ElML9oqxDZnxZF9SV/iT4j0kOMk8cu69
// prPOU+cktMVRxhyYQz0HqrNrFREMoYA8zr4rinJfhGRSYgvoik6DbneEUqzcy/Xr
// 7K/SK6wUiLoUujTG9oqGZ+cWMyaxERojo0xKkdvw/UlXL0dATjt8HGKFrrgWjQ7z
// i/vux5+ipw9HydeADBhh1asFVSox9SVDMD7lgf2XpqHSkIYU2WEDLfOaIZ7y1xVE
// DBiYTHU2TpiTRxaK9Ffs1NhZNGSJAjwEGAEKACYWIQSisrPJY5GT0nYQr5rcxGOe
// QFiXhgUCY75GuAIbDAUJA8JnAAAKCRDcxGOeQFiXhlGREACWDuoCwuTTlwxdO1dX
// 8t+D0YTeLWGXZbRhqfDVG9WKxhNCPo2HnnkFc+NHe1+W7lK9wiC4PhuiNzPPyXca
// Ra/dQwcCorne0qCJ9xqfootJjnoD+m4kI2xHEs+JUNCeXrrkK6cBhlaZ4iSn/1v9
// hUUQX22uzP8i1udeSURCh9QBN3Ap6qB62NHgouX1H4MJVVBAWpBof+EH9v5PDtNG
// Vn1/R7yHTVGqCMdupLbyEgwpidw/dlB5xXY+om42c0MKiNCFMmbqHyguMU/BG5Bq
// Tys+xKzoHFcKweyq3V/mBE0Wn3CtXnfZ1mPVGgc03i1YMjmiZQPVxEBNyjJtb83F
// yvJ009VWOdEtaetZpNw6bx7xqNfogIS6RCDFJf3pxl6D6+UavBGlyAqHoxQWuBRh
// yiatNtVzW5UzHly+CpzdIJld4VtYEIJ8N80VSSFpfPlbjw70PcQ+sHsHWsA0TuEp
// HKeUlgG2w8STs+wxMrxbp6ts6zzjo3oa4KllGMW91BZY21V4pcKrXwo7NWMVeLRY
// cRXYjXz22CrYNf+ZCnNkZPd+o+iOu/oaToQK1JJlE9UcXfzB4yQ7tIrjEOqP/gDw
// vJRH0ag6QPniw8g9SR5bO+Q0ZYIECVYh4FYqQMgjuzUW65qeo1RkHKDuusu7MVjA
// ydd9AXXOAUnzPlyi4g+m2tsJpQ==
// =BbWq
// -----END PGP PRIVATE KEY BLOCK-----`;



// if(!isProd){
//   decryptionPrivateKeyArmored = 
//  `-----BEGIN PGP PRIVATE KEY BLOCK-----
 
//  lQdGBGO+REMBEACo0hHhzaU+EEZil4uKDFOcUEJI+84zJu1JqzN/Lgsnf92bveRo
//  Fj7vUB4G4b9LmJ98MPazeFYmZgEGOu3RqFXxSxObTV+X3ElNn1QcB42Ir/aR9l/h
//  Xs1W8WUEBRrN6r/QJpqa6cN+b1pWzjCQX/DehJ3VAf8qRoYZizH5s/PhuFXPhUy7
//  TidxRh2v3CRhhMXXA8h9LXKl6KID4TestPDUILLimEm0mGUc2QeNj61XJDkvcdzc
//  /MjoKsFNn86kVplHsGgDwyEY8yK0+Lg3CRa9VBZeAgwSPNFpHmN7iM5vQeS3pCVD
//  gR8WgzXLbBSGAHIvj++TPzZfBLIW1Px/97pbju+GtPJszB1hix2zAfl00SP2eDuj
//  Wug8sQXZaJ/SrmAgbBUWE1Uhv5MDHQIpWIdsM55l5dMCcyFj+TYDKjU3Q5A+Vecp
//  HZVLenP2gV3lbwL/JB0HfraUU+gRRI6iTocUbgVu/rsifpluMIR+hR2J+QjgNm0u
//  E8S0nGSHQtrD7tafSl04x/imw3j071n7fNndpWKRgNXRBnR0gwpcGk5xPX6gAjL9
//  42iA9iAoQcsmQNUTawFlgvtceRmtbLs6OU/Jv1mTGTycF6nK2eKBvED0HIbZT2Cy
//  bWgBj9Bg0v7ZOBI3LdeBDlq+S7+n051ohjE3OVp7SGSAxSFV26JJLri0kwARAQAB
//  /gcDAj62Ob89qA/U/wrkWK7Lq5sXoM/owzXLLvO0Wsb+un9gl2NzbYzYiI4Vg4/K
//  ZOCIBZYmL6NvrPzaBMUmAXZ+aIs3+6VVbhe+TIC5lrxQza/3obm9TikCwGlf0gV1
//  CYUpWOE6/zOnB+UJZ2jADo34ITCHRUH6bYpnnAp3OMsTzbE65Ff4xhev2fGHZdue
//  PN3tkMamiUcCSBS/YWILFPCsqN9MdDd+x98N+kfYZ90z+rdPb1H41xhVhknSRIXq
//  mKm46LgS3sWDEs4OmatWFNR8uiidUTSMn3rIj988a3FCOEP6Txjn3pUmCCg97UIO
//  vMFf0abQjv91h/FRwKndAklX28oqf9MC8YfC8EP0V3C1LnlojIrXhiwWYimjBcbr
//  0Jv3sZjbkp9gsoeedPhwCeO+wnfuBdKpkQx9EqIKzE7pA3ySv3sTaENqZR2iLwZ8
//  bfVj3U+WFogfK2aQZ824B4zf9hxcKc6JQA+7hcVeBd+d0jFZQ+apA69c0oMynjsD
//  pyT0EYj9RotS+JpY54xI0Ni1ESVk/LBkw9PZBoG/FkQIwp79j6IZujeVNQIlni3D
//  bR5EAjDNn01/uNKZd2JZmbxHozMN8XRMj63Rf1/w+6CsIRNjD9i/K1MNCD+sZAW+
//  XP91Vcfd4YZhwu78+7Jo0Yvgo2zJSAJb2FTLkdq6sDfNRny+OrJYgWQfgt8UayUa
//  z4thbUX9KLCTfV0Ii5EM8hU10/U2yGxygd19CEcbLLRlRWIuJFLVH0Cc2WyCafD0
//  8R3A46XghIBoB45aGzBITlcVOwg2k99i8eVpJp2uC+ial4XHnagkXJQnBz2cuybu
//  r/uUl7B4BFvSs7Y+J1Zw+sFlwM/P4IgnqeleaPYIhAhvkfyCeNYNVGHz5yssgDAo
//  zwACJuUp7Al5qhTnWQxdRYC6Ge07b3Nxg/1UFcAYesS6KKu8BPqsts4JpuIHJ7aT
//  690/wPtm/rPdnmtNYxpc/JEp1iEODp1bz1Ke1rEVKPqPxE370NPAv6WZsIBQ2jIw
//  JNOPjflpTMqEtxDIT+s+EVtTsqUai0aORh0XjENlhIHLUoYONWMMuoOjJAw3g5Gz
//  iZU4BuvC9V8eiDZLbQYj+iKCCfijF7DhgvSMLpU1dgFfOBaN7XWdaFrAbV7wId8p
//  UukudqD3rmqJHTt7sDu7cFwBFaSLNSbGASPnpbCpJFZrgMyyna3jfund1AVlqLQe
//  KFoCMBAwlZrfm8ChNN42l4Whm/67WOuMzjieGXpVZPbEVfuixlWWkV322EIsweqM
//  brTNn0DJqwgclY0KRyqXoeUmvV1o4fhA807YascQ25WwQGUvZ8AQ2TWRDiJFA61F
//  Q3/7B4UkbQ7OCl15kz0fjZWOYkUPXimTUQ0rvMMOEQ7NWMldJu1czvS/nCB4JLIH
//  CN4cYy8bHpLB+TiUNJoD1kCgR8FH9fuGoeqbrREzn316yC+4SB1DLFrrjkQ/RUnW
//  Jsx4Z7LTCZiIQdg93GS3AGDcpbqkfe8dVF6ksth1Prwd6R2FSJglIKiMUkFamoW5
//  L7+DIAOO4pKjO87gsOfH19FZhojGjz+6GjS3BurUhFkpty3iGNG47uHdGDh7y64T
//  A+Whljm49gUxhEiF+MpGHyGokcC0RWp05wILgW1eKIcuoutTdwWoPYHEUeaoXhL+
//  R0+KKB99XWRx9fudhk2leweljjCg2umWtKZrMnEWi47JQm1OLAdZbAgmfAdN71T4
//  e72YLkbzEajVNWzB1bCVv7RfrGQ5HBExaQ+ZYPx4W0N1HJ2zYMgcfJq0OUpFUkVU
//  IENIUklTVE9QSEVSIChVTklWRVJTQUwgVFJVU1RFRSkgPGplcmV0QHV0bWIuY29t
//  Lm15PokCVAQTAQoAPhYhBNRe5YN7dj31jtrNCjjZAhHXuk6pBQJjvkRDAhsDBQkD
//  wmcABQsJCAcCBhUKCQgLAgQWAgMBAh4BAheAAAoJEDjZAhHXuk6p/JcQAKGPMy2p
//  PH29v9FZEyKOUfaT5L7gw74XuQoFF3KNzyn7ezUzJh9x5xBOZp1slG5dobxAVUNS
//  jbbz6qt1T9CfLnAe1pxCVPI8hO/NeoU27y0Ytkk+aQQ1a9hBEdmtEpiAWctoMOSv
//  dO7LhSRJseSvID8DYK/30l9gBpodBo+yR05FNDCqM+3fYZlDxBeESDdtG5ZlT8A9
//  JbP1TLZ3mEOoKjSNbKcEkHY9q5404lbhoD5irFbp262uhVvqXUr0MCLLg3BD3ysP
//  hvh9hcTsjDgIA8WCR9wmW/ZxECuRUo7rFYSLgdV8lGlIARtoU50OvHw5mgyswAgy
//  a5S5ZzzhnVh4rzGgx5l7O0M0FPHSSGD4Pw8DMJ9mRqjVlIdgmU3Rd7Ehkdutevtu
//  lT2IyNYnFRwz6l688OD4JlmtxVHAyQi9IU/piDTeVUTyrUziN/ED/LiBRcE8WjWr
//  RJgnYbng7lr57omFSROo1mMqzCEmN2NyKOhzdLKhbNqcWWEasK2KhbwpqnypOBAZ
//  CCf49bzJpVTAdCcd2syBKqekyCknPecPr482MYsNEnXRLPqa04Pbqgsl+L28m55E
//  h0X6UGjIqvrVF3sFN26qFcMbFJ7Tjxp2hfg6FnfGUIzSkLul6uRv4G6livUcnGb0
//  K8GrDiG8eoS9uHmsd0CEFmj/62ONPe/Xw7x0nQdGBGO+REMBEADQFVIdCOa1W0gV
//  JtrBcENLZYVzRT+I+GEMyBFIU+G2Ojj8emYGOm8/SX+SbYv00cE9+3IhLPUUNiUp
//  obIQnL1zyPw6uS72dWniOpuGy57IUbqARUQCrV0SucWQ5DYUo3ZepbT3SArrEAcy
//  X7UED7F0hFhJ+TR47TYXRkRyVipA9oa7qaYM5VQTncSG2VQgp2UtwdGsehsuwEOG
//  4N1QBBzQfnvOawk9kUdb7w1JU6bGxFZYIZNoRA9pFK6gOiRyMn0wFM8AsycdLOCk
//  SpZ7WTf/T6IXGL5HZcmwq7vNXkcIcJ3gXVZ9mWiaP3CRSBUmpi0di36JRWViW+rr
//  WQXs/sF1MbWwUp4QkeeIOrmzG8HHy1+ZjSEnAP5foqy+Sm+8RwcZflKTetBPHtrS
//  Vg9I3HIMz6cHNC/jVn6LtAWTOUAW48akF8v4PEhuUAhXynqp0M7rS7FadhUrOleF
//  HQxA5NOBCbd2nPv+yH7DyFByDNaj2uBYTPhFRAzOdFvIsAMvcT7AxMH1aytai28e
//  km8WrlNkPRCuWqTrVVhgDZBfjpfhH82xG3zClCE5sRHBzLqL7xewo/R+8ysXgKZ5
//  DXcXIr+Ri1rMztEoCEcVCHj/jTyYOX0oK7QYsL1lsE0qzYd2wm+H1L4Fw0+YcGbF
//  AeP7WTeuSKLq/x6AUEZ1uj0ziumUEQARAQAB/gcDArYUFfcSbabI/8DW5UzdQbqR
//  P/x8/OwQziodfhAINIMcpWdeGkwymnBCgr5RXAeAiDfNe/ZLAvgcuGw7h1Yk1/0f
//  uASFUGGdCGrHPewOx4ulllVD1J/PWXtsyBOGIKviU2WNgQ5dGjnIDeSh7gRW4S/K
//  zz9CGS4G9E7ihVe953WVJEdztep/94fZSjJEeSVTL6smzRt9Mr2XhAE7Ft+hSd17
//  9x5j2VDKIHU5/dH3ppea5/QfKOn2ceEyNZiExKZ4ZErJ9FztH+iHi3EpiO64wZ+c
//  rsD1DZW4U/MYLCYnfpjg3d5Yjxt29RiFGUp6+wJX51tpo0zAiZyaY4Wo6nRdOO1b
//  ZQ//L8BmjGAhmhiXH1JzEcU/re8GI8bILbxF1JiBCiKlSKOnyoAS4b8NKxmNVL6Z
//  0H9RgtqR2lvc8+k4wuDziiadv1YeGL8WosqwuHAZa7c/rsEB9Z4fsr0uPHFc0k1d
//  MWK/N70OFi9RbgRTVlKqGy6uGa8zwtCWnOB0IAWTP9PGIGXJe1H2kK83NAufoczG
//  1z04dClz5LOSQ7+uCWD4Rh2lqrwzoDfp3lqg9yykoGvrlTtKzSIrLhEo8XouD1Iv
//  7MKONuuEMfaKUF6xK26uhGIzbaWZAIJNfDLprw124CdvaSKHobQv5vT7GKgk5AQi
//  57VHDTi7kWvcNXQzlwFatxdQSWQGKZ8qX/PPAqzrgjeoMBP6CRXKCrtf3zUJIhvi
//  mMhIP0gxLvzGXtG0h1aAKpER2xwNobzd6qtutogdmTf4SFKZuRJbd2hWhe2v9vcH
//  G2QcvkXAhxiJ7didLvTyVh6YRJtRwdez25tUahRSWUa5Ek74lJIGtuL7mpNjN1Rn
//  4uLGV9DbDrZlGX2Zc6OHFc8TO6HsB3d9ZFDPMrgv2cYxZQ9HkvaJtA4U/A5bJVMC
//  c5raBX++80du0QDA/D09/4SMzBfAamN3cnhBRVR927h2LTTCVKUDSbs+m2fIpK1L
//  sZsjLH34c4QYACiDO3FcguYNrks2cuoyxR1q6rKQwvXY4wqjYHOqpFxrf8sjK5Pu
//  WGR4QuXrN+qUE7zY7M1ICoi0yZtvJTJfGefaoUhXk0Or69DkPaKLevHqRa4+VCH+
//  sZgfNLgO6Li+ymG1UDHfF0g3lDpTU0bp8FvIdOm8Ze1r886h2i+p+e0dI2KUT76W
//  nXbjUwVQsozMnllI17E1yKMmQYjDmqPm6oR/3mVkyO5kkVL/JYQvK8A+g8QwoDDA
//  xJDHlgvWCsjQFxoVfxsykuneh7DohQOXCkSM/2Si7nBlh1ohF0ufQwsZnpUu4Qz+
//  wamKsDbO/ED/75kXIbwNVauW4nTMN+ocu6OTpngfZrwnQ1NvCQJkbU2QCWxe6mOH
//  oSFxh2/3XPwEnlhzMsFt8at2IWqJDZ0aUgWPWBAWtU9zwblGjp4kxTmDJfUJay+L
//  WDDglpxNCINBOO8sc6oN8lf9R48ZM354zjeRbRmIhT2fo+Kvk0AFQHKSqAmiVxP4
//  yHxZNqvTgQpu82OI2Lh9j1DQyLmKoGg+HnlRFsAX5Usa+W3XnXymSjpgw1N3s7Sx
//  G7O4GhDCusUO2eiCOa/Jz4v8p8fG1MxwT3nQAfOq7zqL6K0YO/aQOKj1ruCbFUmR
//  rnmBtq1nxwcy+t4tvxgxeVjiDreqRbfwsjGkzetTAfR2XA8GNGzmjDGAoLTgZXi7
//  yDbIb5GaoiLhE/DOcIL8KOzZ067pyHk0Q1zMa6NyrJcKeXOF75Z7oYuJZP4Zsjz3
//  kN16ef6Pkz3Cpm0XdxM0f0rePyiJAjwEGAEKACYWIQTUXuWDe3Y99Y7azQo42QIR
//  17pOqQUCY75EQwIbDAUJA8JnAAAKCRA42QIR17pOqYAUD/9NRggbD2pSwdN/n9v7
//  ZMQIBQIyiNBVotsKca3+roBvdhNcDg473qfHp/BR6CrbodaajmJxLZAN64G19N1H
//  cNDi97mphtOpiOJIYC27pQ3mypnvfsppu0JYIsjcJ2jfTnNO++vlr0dAuHsgsaWR
//  EhziC7/f+nDFaQY8m0nNj1SyAgaQnh1XMHfAygNxEmgNj2w+9sFVe0Fka1fSrR0/
//  qeMGo8FoyTUFORX9KBJbsqdfffxZHa+FhU6PphgtYJLbz1cS31cHEavO5wmEFaB5
//  2iVoAQwcTzgndT98MPs1BP9SYQ2daKBygA2zCLHrYCN/jP3KGpxiq1BLs5XUIttM
//  AA5PrvT7zNAZqUf4KZacwWGj5zZfjYGL/yUBIcas/QTcXLYRPKLsE5RVVVEYeTc3
//  WABvbsHas1CAD4QJVRleclrE9K+Hx4/v/iZew2In3GUqufzYYOF5yIoomGmZALdT
//  PRyebN+gBX/EBe14+n6NMVyEUvXjWr/sAlsBxhHAj5TqCGjh+X6qJMVZEpE3AymO
//  6dUdNufjGJnQ+mLoVSFQH11V178YmMgW65LWc7j04UjNTSKmkl9H1Hkz+93Bfamw
//  RFe5avX0gR3QDXz+twOzTItDwLVC7NVCiqD08owEsMXT/U8hrRlM4brbql+9yIaA
//  +poJ2VlHUIrGVbjGZ97JOsvNoA==
//  =Sd+l
//  -----END PGP PRIVATE KEY BLOCK-----`;
//  }
//       const passphrase = 'Kritya@123_';

//       const decryptionKey = await openpgp.decryptKey({
//         privateKey: await openpgp.readPrivateKey({
//           armoredKey: decryptionPrivateKeyArmored,
//         }),
//         passphrase,
//       });

//       console.log('Reading Response PGP file to :' + path + fileName);
//       this.info('Reading Response PGP file to :' + path + fileName);

//       const dataToBeDecryptedInPGPFormat = fs.readFileSync(path + fileName);

//       // console.log(
//       //   'data to be decrypted in pgp format :' + dataToBeDecryptedInPGPFormat,
//       // );

//       const encryptedMessage = await openpgp.readMessage({
//         armoredMessage: dataToBeDecryptedInPGPFormat.toString(), // parse encrypted bytes
//       });

//       //console.log('actual encrypted message :' + encryptedMessage);

//       const { data: decryptedData } = await openpgp.decrypt({
//         message: encryptedMessage,
//         decryptionKeys: decryptionKey, // decrypt with password
//         config: { allowInsecureDecryptionWithSigningKeys: true },
//       });
//       //console.log('decrypted message :' + Buffer.from(decryptedData).toString()); // Uint8Array([0x01, 0x01, 0x01])


//       let log = await this.logService.get_TNGD_CIMB_log(fileName.split('.')[0]);

//       let originalFileNameWithoutExtension = log.original_file_name.split('.')[0];

//       let decryptedFileName =  originalFileNameWithoutExtension + "." +  fileName.split('.')[1];

//       let fullFileName = log.file_name;

//       fs.writeFileSync(
//        decryptPath  + decryptedFileName,
//         Buffer.from(decryptedData).toString(), 
//       );

//       console.log(
//         'Decrypted the response file : ' +
//           path +
//           fileName +
//           ' to : ' +
//           decryptPath  + decryptedFileName
//       );
//       this.info(
//         'Decrypted the response file : ' +
//           path +
//           fileName +
//           ' to : ' +
//           decryptPath + decryptedFileName
//       );


//       this.encrypt_TNGD_CIMB_Response(decryptPath, decryptedFileName, fullFileName)

//       return Buffer.from(decryptedData).toString();
//     } catch (error) {
//       console.log('Error in decrypt_TNGD_CIMB_RESPONSE_file : ' + error);
//     }
//   }



// //===========================DECRYPT TNGD CIMB RESPONSE====================================




///========================================TNGD-CIMB-RESPONSE ENCRYPTION============================================
 /* async encrypt_TNGD_CIMB_Response(path, fileName: string, fullFileName) {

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
*/
///========================================TNGD-CIMB-TNGD RESPONSE ENCRYPTION============================================



///========================================UPLOAD CIMB-TNGD RESPONSE ============================================
/*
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
  }*/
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
// async modify_TNGD_CIMB_INPUT_fileAndEncrypt(fileNameWithPath, sequenceObject:any){


//   //fileNameWithPath = '/Users/rangaswamy/workspace/kritya-projects/UTMB/TNGD-CIMB/test/TNGD_CIMB/TNGD_CIMB_IN_PROCESSED/20220808/H2HAPS3257720220808012.txt'
//   console.log("inside modify_TNGD_CIMB_INPUT_fileAndEncrypt");  
//   const fs = require('fs');
//   const readline = require('readline');
  
// try {
//     if (!fs.existsSync(fileNameWithPath)) {
//         console.log("Decrypted file does not exist: " + fileNameWithPath)
//         throw new Error('File not found');
//     }

//     const fileStream = fs.createReadStream(fileNameWithPath);

//     const rl = readline.createInterface({
//         input: fileStream,
//         crlfDelay: Infinity
//     });    

//     rl.on('line', (line) => {

//         let todaysDate = this.getTodaysDate();


//         if(!line.startsWith('00')){
//           if(line.startsWith('01')){
//             console.log("todays date :"+this.getTodaysDate());
//             line = line.replace(line.substring(47,55), this.getTodaysDate());
//             line = line.replace(line.substring(2,7), '32577');
//           }

//             fs.appendFileSync(sequenceObject.current_date_folder + sequenceObject.modified_decrypt_file_name, line + '\n', 'utf-8', err => {
//             if (err) {
//                 console.log("Error while writing to file :: modify_TNGD_CIMB_INPUT_file : " + err)
//          }  });//appendFile end
//         }
        
        
//     });//on line end

//     rl.on('close', async () => {
//         let moment = moment_tz().tz('Asia/Kuala_Lumpur');
//         console.log('Finished reading the file :: modify_TNGD_CIMB_INPUT_file');
//         await this.logService.updateLog({
//           file_name: sequenceObject.encrypt_file_name,
//           from: 'TNGD',
//           to: 'UTMB',
//           status: 'MODIFIED',
//           description:
//             'Modified The TNGD Input File Content',
//           source_path_with_file_name: sequenceObject.current_date_folder + sequenceObject.decrypt_file_name ,
//           target_path_with_file_name: sequenceObject.current_date_folder + sequenceObject.modified_decrypt_file_name,
//           modified_date: moment.format('YYYY-MM-DD HH:mm:ss'),
//           updated_date: moment.format('YYYY-MM-DD HH:mm:ss'),
//         });
//         await this.encrypt_TNGD_CIMB_INBOUND(sequenceObject);
//     });

//     rl.on('error', async (err) => {
//       let moment = moment_tz().tz('Asia/Kuala_Lumpur');
//       await this.logService.updateLog({
//           file_name: sequenceObject.encrypt_file_name,
//           from: 'TNGD',
//           to: 'UTMB',
//           status: 'FAILED',
//           description:
//             'Failed To Modify The TNGD Input File Content',
//           source_path_with_file_name: sequenceObject.current_date_folder + sequenceObject.decrypt_file_name ,
//           target_path_with_file_name: sequenceObject.current_date_folder + sequenceObject.modified_decrypt_file_name,
//           failed_date: moment.format('YYYY-MM-DD HH:mm:ss'),
//           updated_date: moment.format('YYYY-MM-DD HH:mm:ss'),
//         });
//         console.log(`modify_TNGD_CIMB_INPUT_file::Error reading the file: ${err.message}`);
//     });
// } catch (err) {
//     console.log(`modify_TNGD_CIMB_INPUT_file::Error: ${err.message}`);
// }


// }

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


if(!isProd){
  folderName = this.getCurrent_UAT_DATE_OBJECT([year,month,day].join('')).uatDateDDMMYYYY;
}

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

if(!isProd){
  folderName = this.getCurrent_UAT_DATE_OBJECT([year,month,day].join('')).uatDateYYYYMMDD;
}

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



  //DNW000005253520230825011.xml.pgp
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

//@Cron('0 */30 * * * *')
watch_missed_reponses_to_upload_to_TNGD()
{

  try {

console.log(".........................watch_missed_reponses_to_upload_to_TNGD................");
const fs = require('fs');
const path = require('path');

// Directory to search
const directoryPath = this.getValueFromConfigName('CIMB-TNGD-H2H-RESPONSE');;
const failed_response = this.getValueFromConfigName('FAILED-RESPONSE');

// Get the current time
const now = new Date();
const thirtyMinutesAgo:any = new Date(now.getTime()-30 * 60 * 1000);

// Read the directory
fs.readdir(directoryPath, (err, files) => {
    if (err) {
        return console.log('Unable to scan directory: ' + err);
    }

    files.forEach(file => {
        const filePath = path.join(directoryPath, file);

        // Get file stats
        fs.stat(filePath, async (err, stats) => {
            
            
            if (err) {
                return console.log(`Unable to get stats for file: ${filePath}, error: ${err}`);
            }

            const creationTime:any = new Date(stats.birthtime );

            // Check if the file was created within the last 30 minutes
            if (thirtyMinutesAgo>= creationTime ) {
                console.log(`File: ${file}, Created: ${creationTime}, 30 minutes ago : ${thirtyMinutesAgo}`);

                console.log("difference :" + (thirtyMinutesAgo-creationTime));


                try {
                let log = await this.logService.get_TNGD_CIMB_log(file);

                let originalFileName = log.original_file_name;
                console.log("ORIGINAL FILE NAME : "+originalFileName);

                if(fs.existsSync(this.getValueFromConfigName('CIMB-TNGD-H2H-RESPONSE-UPLOADED')+originalFileName)){
                  console.log("STNGD H2H  Response File Already Downloaded, Decrypted And Uploaded :"+originalFileName);
                }
                else{
                  console.log("---------------------------------------------------------------------------------------------");
                  console.log("New Failed Response File Found : "+file);
                  console.log("Original File Name : "+originalFileName);
                  console.log("---------------------------------------------------------------------------------------------");
                  this.move_failed_response_files(filePath, failed_response);
                }
                  
                } catch (error) {
                  console.log("Error : watch_missed_reponses_to_upload_to_TNGD : "+error);
                  
                }
              
            }
        });
    });
});


    
  } catch (error) {

    console.log("Error while watching filed responses......"+error);
    
  }

  
  

}

 move_failed_response_files(sourceFilePath, destinationDir) {
  const fs = require('fs');
  const path = require('path');

  // if (!fs.existsSync(destinationDir)) {
  //     console.log("File Already exists in destination path : "+destinationDir);
  //     return;
  // }
  
  // Destination file path
  const destinationFilePath = path.join(destinationDir, path.basename(sourceFilePath));
  
  // Move the file
  fs.rename(sourceFilePath, destinationFilePath, (err) => {
      if (err) {
          console.log('Error moving file:', err);
          return console.error('Error moving file:', err);
      }
      console.log(`File moved to ${destinationFilePath}`);
  });
  }

}


/* eslint-disable prettier/prettier */
import { Schema, Document } from 'mongoose';

export class LogsEntity extends Document {
  readonly file_name: string;
  readonly original_file_name: string;

  readonly from: string;
  readonly to: string;
  readonly status: string; //NEW, MOVED, DECRYPTED, VERIFIED, ENCRYPTED, UPLOADED, PROCESSED, ARCHIVED, FAILED
  readonly progress: number;
  readonly description: string;

  readonly created_date: string;
  readonly updated_date: string;
  readonly moved_date: string;
  readonly decrypted_date: string;
  readonly verified_date: string;
  readonly processed_date: string;
  readonly encrypted_date: string;
  readonly uploaded_date: string;
  readonly archived_date: string;
  readonly failed_date: string;
  readonly modified_date: string;


  readonly RCVD_file_downloaded_date: string;
  readonly ACSP_file_downloaded_date: string;
  readonly RJCT_file_downloaded_date: string;
  readonly ACTC_file_downloaded_date: string;
  readonly ERROR_file_downloaded_date: string;

  readonly H2H_response_file_downloaded_date: string;



  readonly RCVD_file_name: string;
  readonly ACSP_file_name: string;
  readonly RJCT_file_name: string;
  readonly ACTC_file_name: string;
  readonly ERROR_file_name: string;

  readonly H2H_response_file_name: string;


  readonly RCVD_file_downloaded: boolean;
  readonly ACSP_file_downloaded: boolean;
  readonly RJCT_file_downloaded: boolean;
  readonly ACTC_file_downloaded: boolean;
  readonly ERROR_file_downloaded: boolean;

  readonly H2H_response_file_downloaded: boolean;


  readonly source_path_with_file_name: string;
  readonly target_path_with_file_name: string;
  readonly total_transactions: number;
  readonly total_amount: number;
  readonly last_record: number;

  readonly active: string;
}


export const LogsSchema = new Schema({
  file_name: { type: String, unique: true, required: true },
  original_file_name:  { type: String, unique: true, required: true },
  from: { type: String },
  to: { type: String },
  status: { type: String },
  progress: { type: Number },
  description: { type: String },

  created_date: { type: String },
  updated_date: { type: String },
  moved_date: { type: String },
  decrypted_date: { type: String },
  verified_date: { type: String },
  processed_date: { type: String },
  encrypted_date: { type: String },
  uploaded_date: { type: String },
  archived_date: { type: String },
  failed_date: { type: String },
  modified_date: { type: String },


  RCVD_file_downloaded_date: { type: String },
  ACSP_file_downloaded_date: { type: String },
  RJCT_file_downloaded_date: { type: String },
  ACTC_file_downloaded_date: { type: String },
  ERROR_file_downloaded_date: { type: String },
  
  H2H_response_file_downloaded_date: { type: String },


  RCVD_file_name: { type: String },
  ACSP_file_name: { type: String },
  RJCT_file_name: { type: String },
  ACTC_file_name: { type: String },
  ERROR_file_name: { type: String },

  H2H_response_file_name: { type: String },


  RCVD_file_downloaded: { type: Boolean, default: false },
  ACSP_file_downloaded: { type: Boolean, default: false },
  RJCT_file_downloaded: { type: Boolean, default: false },
  ACTC_file_downloaded: { type: Boolean, default: false },
  ERROR_file_downloaded: { type: Boolean, default: false },
    
  H2H_response_file_downloaded: { type: Boolean, default: false },


  source_path_with_file_name: { type: String },
  target_path_with_file_name: { type: String },

  total_transactions: { type: Number },
  total_amount: { type: Number },
  last_record: { type: String },

  active: { type: Boolean },
});

import { Schema, Document } from 'mongoose';

export class CertsEntity extends Document {
  readonly cert_name: string;
  readonly cert: string;
  readonly issued_date: string;
  readonly updated_date: string;
  readonly active: boolean;
}

export const CertsSchema = new Schema({
  cert_name: { type: String, unique: true, required: true },
  cert: { type: String },
  issued_date: { type: String },
  updated_date: { type: String },
  active: { type: Boolean },
});

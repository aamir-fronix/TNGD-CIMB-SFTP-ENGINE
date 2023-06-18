import { Module } from '@nestjs/common';
import { MongooseModule } from '@nestjs/mongoose';
import { CertsController } from './certs.controller';
import { CertsService } from './certs.service';
import { CertsSchema } from './schemas/certs.schemas';

@Module({
  controllers: [CertsController],
  providers: [CertsService],
  imports: [
    MongooseModule.forFeature([{ name: 'certs', schema: CertsSchema }]),
  ],
})
export class CertsModule {}

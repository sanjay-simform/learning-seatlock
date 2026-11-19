import { BadRequestException, Injectable, type PipeTransform } from '@nestjs/common';

// No `::` (seatKey separator), no slashes/whitespace. Applies to performance and order ids (uuidv7 = 36 chars).
export const SAFE_ID = /^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$/;

@Injectable()
export class ParseSafeIdPipe implements PipeTransform<string, string> {
  transform(value: string): string {
    if (typeof value !== 'string' || !SAFE_ID.test(value)) throw new BadRequestException('invalid id');
    return value;
  }
}

import { ApiProperty } from '@nestjs/swagger';
import { ArrayMinSize, ArrayUnique, IsArray, IsString } from 'class-validator';

export class HoldSeatsDto {
  @ApiProperty({ example: ['A-1', 'A-2'], description: 'Seats to hold, all-or-nothing' })
  @IsArray()
  @ArrayMinSize(1)
  @ArrayUnique()
  @IsString({ each: true })
  seatIds!: string[];
}

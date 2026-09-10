import { ApiProperty } from '@nestjs/swagger';
import { ArrayMinSize, ArrayUnique, IsArray, IsString, MaxLength } from 'class-validator';

export class HoldSeatsDto {
  @ApiProperty({ example: ['A-1', 'A-2'], description: 'Seats to hold, all-or-nothing' })
  @IsArray()
  @ArrayMinSize(1)
  @ArrayUnique()
  @IsString({ each: true })
  seatIds!: string[];

  @ApiProperty({ example: 'hold-abc123', description: 'Client-supplied id for this hold attempt' })
  @IsString()
  @MaxLength(200)
  holdId!: string;
}

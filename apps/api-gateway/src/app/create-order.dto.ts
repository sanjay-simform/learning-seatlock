import { ApiProperty } from '@nestjs/swagger';
import { IsInt, IsString, Matches, Max, MaxLength, Min, MinLength } from 'class-validator';

export class CreateOrderDto {
  @ApiProperty({ description: 'holdId returned by the hold request' })
  @IsString()
  @MinLength(1)
  @MaxLength(200)
  holdId!: string;

  @ApiProperty({ example: 'tok_ok', description: 'Mock PSP payment token' })
  @IsString()
  @MaxLength(100)
  @Matches(/^[A-Za-z0-9_]+$/)
  paymentToken!: string;

  @ApiProperty({ example: 5000, description: 'Amount in cents' })
  @IsInt()
  @Min(1)
  @Max(100_000_000)
  amountCents!: number;
}

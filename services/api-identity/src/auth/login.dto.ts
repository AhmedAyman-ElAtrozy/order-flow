import { IsString, Length } from 'class-validator';

// LoginDto: exactly these two fields. Any other field is a 400
// (forbidNonWhitelisted). The 256-char cap bounds the argon2 input.
export class LoginDto {
  @IsString()
  @Length(1, 64)
  username!: string;

  @IsString()
  @Length(1, 256)
  password!: string;
}

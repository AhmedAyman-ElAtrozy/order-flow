import { Body, Controller, HttpCode, Post } from '@nestjs/common';
import { Public } from '../guards/public.decorator';
import { AuthService } from './auth.service';
import { LoginDto } from './login.dto';
import type { IssuedToken } from './token.service';

@Controller('auth')
export class AuthController {
  constructor(private readonly auth: AuthService) {}

  @Public()
  @Post('login')
  @HttpCode(200)
  login(@Body() body: LoginDto): Promise<IssuedToken> {
    return this.auth.login(body.username, body.password);
  }
}

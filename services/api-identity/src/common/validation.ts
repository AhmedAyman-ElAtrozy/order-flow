import { ArgumentMetadata, Injectable, ValidationError, ValidationPipe } from '@nestjs/common';
import { Errors } from './api-error';

// StrictValidationPipe: class-validator DTOs with whitelist and
// forbidNonWhitelisted, so an unknown or misspelled field is a 400, never
// silently dropped. A body that is not a JSON object (array, string, null)
// is rejected before class-transformer sees it.
@Injectable()
export class StrictValidationPipe extends ValidationPipe {
  constructor() {
    super({
      whitelist: true,
      forbidNonWhitelisted: true,
      forbidUnknownValues: true,
      transform: true,
      stopAtFirstError: true,
      validationError: { target: false, value: false },
      exceptionFactory: (errors: ValidationError[]) => Errors.validation(firstMessage(errors)),
    });
  }

  override async transform(value: unknown, metadata: ArgumentMetadata): Promise<unknown> {
    if (metadata.type === 'body' && metadata.metatype && metadata.metatype !== Object && !isPlainObject(value)) {
      throw Errors.validation('request body must be a JSON object');
    }
    return super.transform(value, metadata);
  }
}

function isPlainObject(v: unknown): v is Record<string, unknown> {
  return typeof v === 'object' && v !== null && !Array.isArray(v);
}

// firstMessage walks nested errors (items[0].quantity) and returns the first
// constraint message with its full property path.
export function firstMessage(errors: ValidationError[], prefix = ''): string {
  for (const e of errors) {
    const path = prefix ? (/^\d+$/.test(e.property) ? `${prefix}[${e.property}]` : `${prefix}.${e.property}`) : e.property;
    if (e.constraints) {
      const msg = Object.values(e.constraints)[0];
      if (msg) return msg.startsWith(e.property) ? path + msg.slice(e.property.length) : `${path}: ${msg}`;
    }
    if (e.children && e.children.length > 0) {
      const nested = firstMessage(e.children, path);
      if (nested) return nested;
    }
  }
  return 'invalid request';
}

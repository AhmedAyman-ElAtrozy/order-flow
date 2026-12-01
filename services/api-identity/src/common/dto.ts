import { Type } from 'class-transformer';
import {
  ArrayMaxSize,
  ArrayMinSize,
  IsArray,
  IsInt,
  IsOptional,
  IsString,
  Matches,
  Max,
  Min,
  registerDecorator,
  ValidateNested,
  ValidationOptions,
} from 'class-validator';

// Rules from contracts/http.md (POST /orders) and ADR-010.
export const SKU_RE = /^[A-Z0-9][A-Z0-9-]{1,63}$/;
export const CURRENCY_RE = /^[A-Z]{3}$/;

export class OrderItemDto {
  @IsString()
  @Matches(SKU_RE, { message: 'sku must match ^[A-Z0-9][A-Z0-9-]{1,63}$' })
  sku!: string;

  @IsInt({ message: 'quantity must be an integer between 1 and 1000' })
  @Min(1, { message: 'quantity must be an integer between 1 and 1000' })
  @Max(1000, { message: 'quantity must be an integer between 1 and 1000' })
  quantity!: number;

  // Money in integer minor units, up to 2^53-1 so it stays exact in JS (ADR-009).
  @IsInt({ message: 'unitPriceMinor must be a positive integer' })
  @Min(1, { message: 'unitPriceMinor must be a positive integer' })
  @Max(Number.MAX_SAFE_INTEGER, { message: 'unitPriceMinor is too large' })
  unitPriceMinor!: number;
}

export class CreateOrderDto {
  @IsArray()
  @ArrayMinSize(1, { message: 'items must have 1 to 50 lines' })
  @ArrayMaxSize(50, { message: 'items must have 1 to 50 lines' })
  @UniqueSkus()
  @ValidateNested({ each: true })
  @Type(() => OrderItemDto)
  items!: OrderItemDto[];

  @IsString()
  @Matches(CURRENCY_RE, { message: 'currency must be an ISO-4217 code like EGP' })
  currency!: string;
}

export class ExceptionsQueryDto {
  @IsOptional()
  @Type(() => Number)
  @IsInt({ message: 'limit must be an integer between 1 and 100' })
  @Min(1, { message: 'limit must be an integer between 1 and 100' })
  @Max(100, { message: 'limit must be an integer between 1 and 100' })
  limit?: number;
}

// UniqueSkus: JSON Schema cannot express "unique by property", so the
// gateway enforces it (ADR-010). A duplicate SKU is a 400, never forwarded.
export function UniqueSkus(options?: ValidationOptions) {
  return (target: object, propertyName: string) =>
    registerDecorator({
      name: 'uniqueSkus',
      target: target.constructor,
      propertyName,
      options: { message: 'items must not contain the same sku twice', ...options },
      validator: {
        validate(value: unknown): boolean {
          if (!Array.isArray(value)) return true; // IsArray reports it
          const skus = value.map((v: unknown) => (typeof v === 'object' && v !== null ? (v as { sku?: unknown }).sku : undefined));
          return new Set(skus).size === skus.length;
        },
      },
    });
}

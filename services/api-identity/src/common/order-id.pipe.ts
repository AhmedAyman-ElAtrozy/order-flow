import { Injectable, PipeTransform } from '@nestjs/common';
import { Errors } from './api-error';
import { setOrderId } from './request-context';

const UUID_RE = /^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$/;

// OrderIdPipe: a path id that is not a UUID cannot name an order, so the
// answer is 404 NOT_FOUND (the read endpoints have no 400 in the contract),
// without calling the Orchestrator. A valid id is recorded for log lines.
@Injectable()
export class OrderIdPipe implements PipeTransform<string, string> {
  transform(value: string): string {
    if (!UUID_RE.test(value)) throw Errors.notFound();
    setOrderId(value.toLowerCase());
    return value;
  }
}

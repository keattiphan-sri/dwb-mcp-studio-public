import { createHash, randomUUID } from 'node:crypto';
import type { CoreStore } from './core-store.js';

type StoredReceipt = {
  operation_id: string;
  fingerprint: string;
  state: 'running' | 'completed' | 'unknown';
  owner_id: string;
  claimed_at: string;
  completed_at: string | null;
  result_sha256: string | null;
  result_is_error: number | null;
};

export type OperationReceipt = {
  operationId: string;
  fingerprint: string;
  claimedAt: string;
  completedAt: string | null;
  resultSha256: string | null;
  resultIsError: boolean | null;
};

export type OperationClaim =
  | { disposition: 'claimed' }
  | { disposition: 'pending' }
  | { disposition: 'conflict'; receipt: OperationReceipt }
  | { disposition: 'unknown'; receipt: OperationReceipt }
  | { disposition: 'completed'; receipt: OperationReceipt };

export function suppressedOperationResult(
  operationId: string,
  claim: Exclude<OperationClaim, { disposition: 'claimed' }>,
) {
  const text =
    claim.disposition === 'pending'
      ? `DWB_OUTCOME_PENDING: operation ${operationId} is already claimed; wait or inspect the target. It was not dispatched again.`
      : claim.disposition === 'completed'
        ? `DWB_DUPLICATE_SUPPRESSED: operation ${operationId} already completed with receipt ${claim.receipt.resultSha256 ?? 'unavailable'}; inspect the target. It was not dispatched again.`
        : claim.disposition === 'unknown'
          ? `DWB_OUTCOME_UNKNOWN: operation ${operationId} was running when the broker restarted; inspect the target before continuing. It was not dispatched again.`
          : `DWB_OPERATION_ID_CONFLICT: operation ${operationId} was already used with different input; it was not dispatched.`;
  return { content: [{ type: 'text' as const, text }], isError: true };
}

function receiptFrom(row: StoredReceipt): OperationReceipt {
  return {
    operationId: row.operation_id,
    fingerprint: row.fingerprint,
    claimedAt: row.claimed_at,
    completedAt: row.completed_at,
    resultSha256: row.result_sha256,
    resultIsError: row.result_is_error === null ? null : row.result_is_error === 1,
  };
}

export function operationFingerprint(value: unknown): string {
  const canonical = (input: unknown): string => {
    if (input === null || typeof input !== 'object') return JSON.stringify(input) ?? 'null';
    if (Array.isArray(input)) return `[${input.map(canonical).join(',')}]`;
    const object = input as Record<string, unknown>;
    const entries = Object.keys(object)
      .filter((key) => object[key] !== undefined)
      .sort()
      .map((key) => `${JSON.stringify(key)}:${canonical(object[key])}`);
    return `{${entries.join(',')}}`;
  };
  return createHash('sha256').update(canonical(value)).digest('hex');
}

export class OperationLedger {
  constructor(
    private readonly store: CoreStore,
    private readonly ownerId: string = randomUUID(),
  ) {}

  claim(operationId: string, fingerprint: string): OperationClaim {
    return this.store.transaction(() => {
      const existing = this.store.one<StoredReceipt>(
        'SELECT * FROM operation_receipts WHERE operation_id=?',
        [operationId],
      );
      if (!existing) {
        const now = new Date().toISOString();
        this.store.run(
          `INSERT INTO operation_receipts
            (operation_id,fingerprint,state,owner_id,claimed_at,updated_at)
           VALUES (?,?, 'running', ?, ?, ?)`,
          [operationId, fingerprint, this.ownerId, now, now],
        );
        return { disposition: 'claimed' };
      }
      if (existing.fingerprint !== fingerprint)
        return { disposition: 'conflict', receipt: receiptFrom(existing) };
      if (existing.state === 'completed')
        return { disposition: 'completed', receipt: receiptFrom(existing) };
      if (existing.state === 'unknown')
        return { disposition: 'unknown', receipt: receiptFrom(existing) };
      return { disposition: 'pending' };
    });
  }

  complete(operationId: string, fingerprint: string, result: unknown): OperationReceipt {
    const encoded = JSON.stringify(result) ?? 'null';
    const resultSha256 = createHash('sha256').update(encoded).digest('hex');
    const resultIsError = (result as { isError?: unknown } | null)?.isError === true;
    return this.store.transaction(() => {
      const completedAt = new Date().toISOString();
      const update = this.store.run(
        `UPDATE operation_receipts
         SET state='completed', completed_at=?, updated_at=?, result_sha256=?, result_is_error=?
         WHERE operation_id=? AND fingerprint=? AND owner_id=? AND state='running'`,
        [
          completedAt,
          completedAt,
          resultSha256,
          resultIsError ? 1 : 0,
          operationId,
          fingerprint,
          this.ownerId,
        ],
      );
      if (Number(update.changes) !== 1)
        throw new Error('DWB_OPERATION_CLAIM_LOST: completed work has no active durable claim.');
      const row = this.store.one<StoredReceipt>(
        'SELECT * FROM operation_receipts WHERE operation_id=?',
        [operationId],
      );
      if (!row)
        throw new Error('DWB_OPERATION_RECEIPT_MISSING: completed receipt was not persisted.');
      return receiptFrom(row);
    });
  }

  abandonBeforeDispatch(operationId: string, fingerprint: string): void {
    this.store.transaction(() => {
      this.store.run(
        `DELETE FROM operation_receipts
         WHERE operation_id=? AND fingerprint=? AND owner_id=? AND state='running'`,
        [operationId, fingerprint, this.ownerId],
      );
    });
  }

  markUnknown(operationId: string, fingerprint: string): void {
    const updatedAt = new Date().toISOString();
    this.store.run(
      `UPDATE operation_receipts SET state='unknown', updated_at=?
       WHERE operation_id=? AND fingerprint=? AND owner_id=? AND state='running'`,
      [updatedAt, operationId, fingerprint, this.ownerId],
    );
  }

  recoverInterrupted(): number {
    const updatedAt = new Date().toISOString();
    const update = this.store.run(
      `UPDATE operation_receipts SET state='unknown', updated_at=? WHERE state='running'`,
      [updatedAt],
    );
    return Number(update.changes);
  }
}

import * as grpc from '@grpc/grpc-js';
import { loadSync } from '@grpc/proto-loader';
import { resolve } from 'node:path';
import type { AccessKey } from '../records';

export type Entry = { value: Buffer; revision: string; expiresAtUnixMs: string };
export type Head = { revision: string; oldestAvailableRevision: string; cursor: string; supportsExpiration: boolean };
export type Certificates = { ca?: Buffer; cert?: Buffer; key?: Buffer };
type Frame = Entry & {
  checkpoint: boolean; key: string; deleted: boolean;
  keyRevisions?: { key: string; revision: string }[];
};
type Replies = {
  GetSession: { key: AccessKey };
  ListNamespaces: { namespaces: string[] };
  ListAccessKeys: { keys: AccessKey[] };
  CreateAccessKey: { secret: string };
  RevokeAccessKey: object;
  Get: Entry & { found: boolean };
  Transact: { committed: boolean };
  Head: Head;
  BatchWrite: { results: { revision: string; deleted: boolean; grpcCode: number }[] };
  Delete: { deleted: boolean };
  Set: { revision: string };
};

const definitions = loadSync(['kvstore', 'console'].map(name =>
  resolve('../api/proto/kvstore/v1', name + '.proto')
), { defaults: true, longs: String });

// Both services use the same authenticated channel. The method descriptors
// retain their original fully qualified service paths.
const methods = {
  ...definitions['kvstore.v1.KVStore'] as grpc.ServiceDefinition,
  ...definitions['kvstore.v1.Console'] as grpc.ServiceDefinition
};

export class Client extends grpc.Client {
  private metadata = new grpc.Metadata();

  constructor(server: string, tls: boolean, apiKey: string, files: Certificates) {
    const ca = process.env.KVSTORE_TLS_CA;
    const trust = files.ca ?? (ca ? Buffer.from(ca) : undefined);
    super('dns:///' + server, tls ? grpc.credentials.createSsl(trust, files.key, files.cert)
      : grpc.credentials.createInsecure(), { 'grpc.enable_retries': 0 });
    this.metadata.set('authorization', 'Bearer ' + apiKey);
  }

  call<T extends keyof Replies>(name: T, request: object = {}): Promise<Replies[T]> {
    const rpc = methods[name];
    return new Promise((resolve, reject) => {
      this.makeUnaryRequest(rpc.path, rpc.requestSerialize, rpc.responseDeserialize,
        request, this.metadata, { deadline: Date.now() + 8000 },
        (error, reply) => error ? reject(error) : resolve(reply));
    });
  }

  stream(name: 'Scan' | 'Watch', request: object, deadline: number): grpc.ClientReadableStream<Frame> {
    const rpc = methods[name];
    return this.makeServerStreamRequest(rpc.path, rpc.requestSerialize, rpc.responseDeserialize,
      { ...request, useVectorCursor: true }, this.metadata, { deadline });
  }
}

export function code(error: unknown) {
  return (error as grpc.ServiceError)?.code;
}

export { status } from '@grpc/grpc-js';

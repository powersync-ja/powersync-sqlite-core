## Sync interface

The core extension implements the state machine and necessary SQL handling to decode and apply
sync line sent from a PowerSync service instance.

After registering the PowerSync extension, this client is available through the `powersync_control`
function, which takes two arguments: A command (text), and a payload (text, blob, or null).
The function should always be called in a transaction.

The following commands are supported:

1. `start`: Payload is a JSON-encoded object. This requests the client to start a sync iteration.
   The payload can either be `null` or a JSON object with:
    - An optional `parameters: Record<string, any>` entry, specifying parameters to include in the request
      to the sync service.
    - A `schema: { tables: Table[], raw_tables: RawTable[] }` entry specifying the schema of the database to
      use. Regular tables are also inferred from the database itself, but raw tables need to be specified.
      If no raw tables are used, the `schema` entry can be omitted.
    - `active_streams`: An array of `{name: string, params: Record<string, any>}` entries representing streams that
      have an active subscription object in the application at the time the stream was opened.
    - `checkpoint_mode`: Either `"legacy"` (the default when omitted) or `"requests"`.
      In request mode, `EstablishSyncStream.checkpoint_request` contains the initial payload to
      affirm with the service.
2. `stop`: No payload, requests the current sync iteration (if any) to be shut down.
3. `line_text`: Payload is a serialized JSON object received from the sync service.
4. `line_binary`: Payload is a BSON-encoded object received from the sync service.
5. `refreshed_token`: Notify the sync client that the JWT used to authenticate to the PowerSync service has
   changed.
   - The client will emit an instruction to stop the current stream, clients should restart by sending another `start`
     command.
6. `completed_upload`: Notify the sync implementation that all local changes have been uploaded.
7. `update_subscriptions`: Payload is a JSON-encoded array of
   `{name: string, params: Record<string, any>}`. Notify the sync implementation that subscriptions
   which are currently active in the app have changed. Depending on the TTL of caches, this may
   cause it to request a reconnect.
8. `connection`: Notify the sync implementation about the connection being opened (second parameter should be `established`)
   or the HTTP stream closing (second parameter should be `end`).
   This is used to set `connected` to true in the sync status without waiting for the first sync line.
9. `subscriptions`: Store a new sync stream subscription in the database or remove it.
   This command can run outside of a sync iteration and does not affect it.
10. `next_checkpoint_request_id`: No payload. During an active sync iteration after checkpoint
    request state exists locally, allocates and returns the next checkpoint request id as an
    integer result.
11. `current_checkpoint_request_id`: No payload. Returns the current checkpoint request sequence
    value as an integer result, or SQL `NULL` if absent. This command does not allocate a new id and
    can run outside a sync iteration.
12. `target_checkpoint_request_id`: Payload is `null`, an integer, or an integer string. Probes, updates or
    clears the target checkpoint request id and returns the previously-observed value as an integer result, or
    SQL `NULL` if there was no target. This command can run outside of a sync iteration and does not
    affect it.
13. `seed_checkpoint_request_id`: Payload is a positive integer or integer string. During an active
    sync iteration, after receiving `EstablishSyncStream`, SDKs should reconcile the local hint with
    service-side checkpoint-request state, then seed core with the accepted positive id. Returns the
    seeded id as an integer result.

## Checkpoint Request Expectations

Checkpoint request state exists to protect local writes and to support explicit "wait until synced"
requests. The state model, the per-connection reconciliation and seeding flow, and how SDKs resolve
checkpoint waiters (through `DidCompleteSync.applied_checkpoint_request_id` or the equivalent
sync-status field) are documented in `write-checkpoint-requests.md`.

Most `powersync_control` commands return a JSON-encoded array of instructions for the client.
`seed_checkpoint_request_id`, `next_checkpoint_request_id`, `current_checkpoint_request_id` and
`target_checkpoint_request_id` return values directly.

```typescript
type Instruction = { LogLine: LogLine }
   | { UpdateSyncStatus: UpdateSyncStatus }
   | { EstablishSyncStream: EstablishSyncStream }
   | { FetchCredentials: FetchCredentials }
   // Close a connection previously started after EstablishSyncStream
   | { CloseSyncStream: { hide_disconnect: boolean } }
   // Notify clients that a checkpoint was completed. Clients can clear the
   // download error state in response to this. If a full checkpoint with a
   // write_checkpoint was applied, applied_checkpoint_request_id is set.
   | { DidCompleteSync: DidCompleteSync }

interface LogLine {
  severity: 'DEBUG' | 'INFO' | 'WARNING',
  line: String,
}

// Instructs client SDKs to open a connection to the sync service.
// checkpoint_request is included when checkpoint_mode is "requests" in the start call. SDKs should
// post this payload to their checkpoint request endpoint and seed the accepted response with
// powersync_control('seed_checkpoint_request_id', response).
interface EstablishSyncStream {
  request: any // The JSON-encoded StreamingSyncRequest to send to the sync service
  checkpoint_request?: {
    client_id: string,
    // Decimal string so the full signed 64-bit range is preserved across SDKs.
    checkpoint_request_id: string
  }
}

// Instructs SDKS to update the downloading state of their SyncStatus.
interface UpdateSyncStatus {
  connected: boolean,
  connecting: boolean,
  priority_status: [],
  downloading: null | DownloadProgress,
  streams: [],
  internal_last_applied_checkpoint_request_id?: number,
}

interface DidCompleteSync {
  applied_checkpoint_request_id?: number,
}

// Instructs SDKs to refresh credentials from the backend connector.
// They don't necessary have to close the connection, a CloseSyncStream instruction
// will be sent when the token has already expired.
interface FetchCredentials {
  // Set as an option in case fetching and prefetching should be handled differently.
  did_expire: boolean
}

interface SyncPriorityStatus {
  priority: int,
  last_synced_at: null | int,
  has_synced: null | boolean,
}

interface DownloadProgress {
  buckets: Record<string, BucketProgress>
}

interface BucketProgress {
  priority: int,
  at_last: int,
  since_last: int,
  target_count: int
}
```

## Compressed row data

Core includes `data_compression: true` in `EstablishSyncStream.request`, advertising Zstd
row decompression support. The SDK sends this request when opening the connection.
WebSockets use BSON; for HTTP, the SDK must select BSON with
`Accept: application/vnd.powersync.bson-stream`. The request flag does not select the
transport encoding. On JSON connections it has no effect. HTTP `Accept-Encoding` and
WebSocket transport compression are negotiated independently by the SDK.

Compression also requires server support and configuration. The server may send a mixture
of plaintext and compressed rows, or leave all rows uncompressed. The service also accepts
an object (including `{}`) instead of `true` for future negotiation extensions; core currently
uses the boolean capability.

On BSON connections, the service may send `dictionary` lines with a globally unique UUID
`id` (native BSON binary subtype 4) and binary `dictionary` contents.
Data chunks may set a default `dict`, and individual operations may override it with their
own `dict`, both using the same BSON UUID encoding. A compressed PUT uses binary `c`
instead of plaintext `data`. It contains one or more Zstd frames whose combined output is
the UTF-8 JSON row; checksums and operation metadata are unchanged. Without
a dictionary reference, the frames use no dictionary. Each referenced dictionary
must have been announced on the current connection, including after reconnecting.

Compressed bytes are stored unchanged in `ps_oplog`. Dictionaries are persisted on first
use in `ps_dictionaries`, separately for each bucket, with reference counts updated once
per chunk. Unreferenced dictionaries are cleaned up before starting a new connection.
Checkpoint application decompresses rows using the explicitly referenced dictionary;
a corrupt frame or missing dictionary discards that bucket and closes the stream so it
can be downloaded again. A failed apply is rolled back before recovery.

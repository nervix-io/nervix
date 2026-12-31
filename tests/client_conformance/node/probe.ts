// The TypeScript probe: an independent implementation of the session protocol over the binary
// WebSocket, run unchanged by Node.js and by Bun.
//
// It shares no code with the Rust client. It writes ClientMessage frames and reads ServerMessage
// frames with the code flatc generates for TypeScript from the session schema, sends each frame as
// exactly one binary message, correlates replies by request identity, follows leader redirects
// with the same execution reference, and prints the same conformance report as every other probe.
// Every 64-bit value is read as a BigInt, so values past Number.MAX_SAFE_INTEGER stay exact. The
// TypeScript FlatBuffers runtime has no verifier, so the probe checks each frame's identifier and
// every union discriminant and required value it reads.

import { readdirSync, readFileSync } from 'node:fs';
import { join } from 'node:path';

import * as flatbuffers from 'flatbuffers';

import * as wire from './generated/nervix/session.js';

type Build = (builder: flatbuffers.Builder) => flatbuffers.Offset;

const environment = (name: string): string => {
  const value = process.env[name];
  if (value === undefined) {
    throw new Error(`${name} is not set`);
  }
  return value;
};

const corpusMode = process.argv[2] === 'corpus';

const target = corpusMode
  ? { websocketUri: '', domain: '', relay: '', subscription: '', rows: 0 }
  : {
      websocketUri: environment('NERVIX_PROBE_WEBSOCKET_URI'),
      domain: environment('NERVIX_PROBE_DOMAIN'),
      relay: environment('NERVIX_PROBE_RELAY'),
      subscription: environment('NERVIX_PROBE_SUBSCRIPTION'),
      rows: Number.parseInt(environment('NERVIX_PROBE_ROWS'), 10),
    };

const report = (line: string): void => {
  process.stdout.write(`${line}\n`);
};

const hex = (bytes: Uint8Array): string =>
  Array.from(bytes, (byte) => byte.toString(16).padStart(2, '0')).join('');

/** The leader endpoint carried by a typed redirect, absent while no leader is known. */
class LeaderRedirect extends Error {
  constructor(readonly consoleUri: string | null) {
    super('the server redirected the session to its leader');
  }
}

/** One session: a WebSocket carrying one frame per binary message. */
class Exchange {
  private nextId = 0n;
  private frameBytes = 1024;
  private readonly frames: Uint8Array[] = [];
  private readonly waiters: Array<(frame: Uint8Array | Error) => void> = [];
  private failure: Error | null = null;
  // Unsolicited messages that arrived while a reply was awaited, kept in arrival order.
  private readonly pending: wire.ServerMessage[] = [];

  private constructor(private readonly socket: WebSocket) {
    socket.addEventListener('message', (event: MessageEvent) => {
      if (!(event.data instanceof ArrayBuffer)) {
        this.fail(new Error('the server sent a text message'));
        return;
      }
      this.deliver(new Uint8Array(event.data));
    });
    socket.addEventListener('close', (event: CloseEvent) => {
      this.fail(new Error(`the session closed with code ${event.code}: ${event.reason}`));
    });
    socket.addEventListener('error', () => this.fail(new Error('the WebSocket failed')));
  }

  static async open(uri: string): Promise<Exchange> {
    const exchange: Exchange = await new Promise<Exchange>((resolve, reject) => {
      const socket = new WebSocket(uri);
      socket.binaryType = 'arraybuffer';
      socket.addEventListener('open', () => resolve(new Exchange(socket)), { once: true });
      socket.addEventListener('error', () => reject(new Error(`failed to open ${uri}`)), {
        once: true,
      });
    });
    const message = await exchange.receive();
    if (message.bodyType() !== wire.ServerBody.SessionOpened) {
      throw new Error('a session starts with its limit announcement');
    }
    const opened = member(message.body(new wire.SessionOpened()) as wire.SessionOpened | null);
    const values = [
      opened.frameBytes(),
      opened.transferBytes(),
      opened.nestingDepth(),
      opened.collectionEntries(),
      opened.stringBytes(),
      opened.snapshotIntervalNanos(),
      opened.webConsoleRequestTimeoutNanos(),
      opened.webConsoleConnectTimeoutNanos(),
      opened.webConsoleRetryBackoffNanos(),
      opened.webConsoleRetryMaxBackoffNanos(),
      opened.webConsoleRestorationBackoffNanos(),
      opened.webConsoleRestoreFrameCapacity(),
    ];
    if (values.some((value) => value === null || value <= 0n)) {
      throw new Error('the announcement requires five positive limits and its positive pacing');
    }
    const validity = opened.commandRetryValidityNanos();
    if (validity !== null && validity <= 0n) {
      throw new Error('an announced command retry validity is positive');
    }
    exchange.frameBytes = Number(opened.frameBytes());
    return exchange;
  }

  close(): void {
    this.socket.close(1000);
  }

  private deliver(frame: Uint8Array): void {
    const waiter = this.waiters.shift();
    if (waiter === undefined) {
      this.frames.push(frame);
    } else {
      waiter(frame);
    }
  }

  private fail(error: Error): void {
    if (this.failure !== null) {
      return;
    }
    this.failure = error;
    for (const waiter of this.waiters.splice(0)) {
      waiter(error);
    }
  }

  /** Reads and checks one ServerMessage frame. */
  private async receive(): Promise<wire.ServerMessage> {
    const queued = this.frames.shift();
    const frame =
      queued ??
      (await new Promise<Uint8Array | Error>((resolve) => {
        if (this.failure !== null) {
          resolve(this.failure);
          return;
        }
        this.waiters.push(resolve);
      }));
    if (frame instanceof Error) {
      throw frame;
    }
    if (frame.length > this.frameBytes) {
      throw new Error('a received frame exceeds this session limit');
    }
    const buffer = new flatbuffers.ByteBuffer(frame);
    if (!buffer.__has_identifier('NXEL')) {
      throw new Error('a server frame lacks the NXEL identifier');
    }
    const message = wire.ServerMessage.getRootAsServerMessage(buffer);
    if (message.bodyType() === wire.ServerBody.SessionEnding) {
      const ending = member(message.body(new wire.SessionEnding()) as wire.SessionEnding | null);
      if (ending.reasonType() === wire.SessionEndReason.LeaderRedirect) {
        const redirect = member(ending.reason(new wire.LeaderRedirect()) as wire.LeaderRedirect | null);
        throw new LeaderRedirect(redirect.leader()?.webConsoleUri() ?? null);
      }
      throw new Error(`the session ended with ${wire.SessionEndReason[ending.reasonType()]}`);
    }
    return message;
  }

  /** Sends one ClientMessage and returns the reply that carries its request identity. */
  async request(kind: wire.ClientRequest, build: Build): Promise<wire.Reply> {
    this.nextId += 1n;
    const id = this.nextId;
    const builder = new flatbuffers.Builder(256);
    const body = build(builder);
    wire.ClientMessage.startClientMessage(builder);
    wire.ClientMessage.addRequestId(builder, id);
    wire.ClientMessage.addRequestType(builder, kind);
    wire.ClientMessage.addRequest(builder, body);
    builder.finish(wire.ClientMessage.endClientMessage(builder), 'NXCM');
    // A closing socket may already have queued its typed ending. Read that frame to learn why it
    // ended before the close event becomes a transport failure.
    if (this.socket.readyState === WebSocket.OPEN) {
      const frame = builder.asUint8Array();
      if (frame.length > this.frameBytes) {
        throw new Error('the request exceeds this session limit');
      }
      this.socket.send(frame);
    }
    for (;;) {
      const message = await this.receive();
      if (message.bodyType() !== wire.ServerBody.Reply) {
        this.pending.push(message);
        continue;
      }
      const reply = member(message.body(new wire.Reply()) as wire.Reply | null);
      if (reply.requestId() !== id) {
        throw new Error(`a reply names request ${reply.requestId()} while ${id} is in flight`);
      }
      if (reply.bodyType() === wire.ReplyBody.TransferPart) {
        throw new Error("the probe's replies are small and never arrive in parts");
      }
      return reply;
    }
  }

  /** The next unsolicited server message. */
  async event(): Promise<wire.ServerMessage> {
    const pending = this.pending.shift();
    if (pending !== undefined) {
      return pending;
    }
    const message = await this.receive();
    if (message.bodyType() === wire.ServerBody.Reply) {
      throw new Error('a reply arrived while no request was in flight');
    }
    return message;
  }
}

/** A union member or required table, failing when the frame lacks it. */
function member<T>(value: T | null): T {
  if (value === null) {
    throw new Error('a required table or union value is missing');
  }
  return value;
}

const DISPOSITIONS = new Map<wire.CommandDisposition, string>([
  [wire.CommandDisposition.CommandCompleted, 'completed'],
  [wire.CommandDisposition.CommandUnchanged, 'unchanged'],
  [wire.CommandDisposition.RequestFailed, 'failed'],
  [wire.CommandDisposition.UserNotFound, 'user_not_found'],
  [wire.CommandDisposition.PasswordProfileRefused, 'password_profile_refused'],
  [wire.CommandDisposition.UserAccessSelfTarget, 'user_access_self_target'],
  [wire.CommandDisposition.LastEnabledUser, 'last_enabled_user'],
  [wire.CommandDisposition.LeaderRedirect, 'not_leader'],
  [wire.CommandDisposition.TransactionDetached, 'transaction_detached'],
  [wire.CommandDisposition.TransactionTakenOver, 'transaction_taken_over'],
  [wire.CommandDisposition.OutcomeUnknown, 'outcome_unknown'],
  [wire.CommandDisposition.ExecutionReferenceConflict, 'execution_reference_conflict'],
  [wire.CommandDisposition.ExecutionReferenceExpired, 'execution_reference_expired'],
  [wire.CommandDisposition.PreviewStale, 'preview_stale'],
]);

/** The console session URI of a leader a redirect names, carrying this probe's credentials. */
function leaderWebsocketUri(webConsoleUri: string): string {
  const current = new URL(target.websocketUri);
  const leader = new URL(webConsoleUri);
  leader.protocol = leader.protocol === 'https:' ? 'wss:' : 'ws:';
  leader.pathname = '/console/ws';
  leader.search = current.search;
  return leader.toString();
}

class Probe {
  constructor(public exchange: Exchange) {}

  /**
   * Runs one statement, following leader redirects with the same execution reference. An outcome
   * the server could not settle is a failure of the probe, never a success.
   */
  async command(query: string, reference = crypto.randomUUID()): Promise<wire.CommandOutcome> {
    const attempts: string[] = [];
    for (let attempt = 0; attempt < 50; attempt += 1) {
      attempts.push(reference);
      try {
        const reply = await this.exchange.request(wire.ClientRequest.CommandRequest, (builder) => {
          const queryOffset = builder.createString(query);
          const domain = builder.createString(target.domain);
          const referenceOffset = builder.createString(reference);
          wire.CommandRequest.startCommandRequest(builder);
          wire.CommandRequest.addQuery(builder, queryOffset);
          wire.CommandRequest.addDomain(builder, domain);
          wire.CommandRequest.addExecutionReference(builder, referenceOffset);
          return wire.CommandRequest.endCommandRequest(builder);
        });
        if (reply.bodyType() !== wire.ReplyBody.CommandOutcome) {
          throw new Error(`a command was answered with ${wire.ReplyBody[reply.bodyType()]}`);
        }
        const outcome = member(reply.body(new wire.CommandOutcome()) as wire.CommandOutcome | null);
        if (outcome.executionReference() !== reference) {
          throw new Error('an outcome names another execution reference');
        }
        if (outcome.dispositionType() === wire.CommandDisposition.LeaderRedirect) {
          const redirect = member(
            outcome.disposition(new wire.LeaderRedirect()) as wire.LeaderRedirect | null,
          );
          throw new LeaderRedirect(redirect.leader()?.webConsoleUri() ?? null);
        }
        if (outcome.dispositionType() === wire.CommandDisposition.OutcomeUnknown) {
          throw new Error("a command's outcome is unknown; the probe never reports it as settled");
        }
        if (!DISPOSITIONS.has(outcome.dispositionType())) {
          throw new Error(`undeclared command disposition ${outcome.dispositionType()}`);
        }
        if (attempts.length > 1) {
          report(`REDIRECT original=${attempts[0]} repeated=${attempts.at(-1)} outcome=${outcome.executionReference()}`);
        }
        return outcome;
      } catch (error) {
        if (!(error instanceof LeaderRedirect)) {
          throw error;
        }
        let uri = target.websocketUri;
        if (error.consoleUri === null) {
          // A session ending has no reply; open another session after the election back-off.
          await new Promise((resolve) => setTimeout(resolve, 200));
        } else {
          uri = leaderWebsocketUri(error.consoleUri);
        }
        const next = await Exchange.open(uri);
        this.exchange.close();
        this.exchange = next;
      }
    }
    throw new Error('no leader accepted the command');
  }
}

interface Field {
  name: string;
  kind: string;
  nullable: boolean;
  sensitive: boolean;
}

const fieldLine = (prefix: string, field: Field): string =>
  `${prefix} ${field.name} ${field.kind} ${field.nullable ? 'nullable' : 'required'} ${
    field.sensitive ? 'sensitive' : 'public'
  }`;

/** Names a field type as the report does, lists with their element type and length. */
function typeName(fieldType: wire.FieldType | null): string {
  const type = member(fieldType);
  switch (type.shapeType()) {
    case wire.FieldTypeShape.ScalarFieldType: {
      const scalar = member(type.shape(new wire.ScalarFieldType()) as wire.ScalarFieldType | null);
      const value = scalar.scalar();
      if (value === null || wire.ScalarType[value] === undefined) {
        throw new Error('a scalar field type has no declared scalar');
      }
      return wire.ScalarType[value].toUpperCase();
    }
    case wire.FieldTypeShape.FixedListFieldType: {
      const list = member(type.shape(new wire.FixedListFieldType()) as wire.FixedListFieldType | null);
      if (list.length() === 0) {
        throw new Error('a fixed list has no length');
      }
      return `FIXED_LIST<${typeName(list.element())},${list.length()}>`;
    }
    case wire.FieldTypeShape.ListFieldType: {
      const list = member(type.shape(new wire.ListFieldType()) as wire.ListFieldType | null);
      return `LIST<${typeName(list.element())}>`;
    }
    case wire.FieldTypeShape.DecimalFieldType: {
      const decimal = member(type.shape(new wire.DecimalFieldType()) as wire.DecimalFieldType | null);
      return `DECIMAL<${decimal.precision()},${decimal.scale()}>`;
    }
    default:
      throw new Error(`undeclared field type shape ${type.shapeType()}`);
  }
}

function readField(row: wire.RowField): Field {
  return {
    name: member(row.name()),
    kind: typeName(row.fieldType()),
    nullable: row.nullable(),
    sensitive: row.sensitive(),
  };
}

/**
 * The exact bits of a float cell, read as an unsigned integer of the float's width.
 *
 * The generated `value()` returns a Number, and a JavaScript engine may canonicalize a NaN it
 * materializes: JavaScriptCore, which Bun runs on, rewrites a NaN payload that V8 keeps. Reading
 * the bits never builds a Number, so every engine reports the bits the frame carries.
 */
function floatBits(cell: { bb: flatbuffers.ByteBuffer | null; bb_pos: number }, width: 4 | 8): string {
  const buffer = member(cell.bb);
  const offset = buffer.__offset(cell.bb_pos, 4);
  if (offset === 0) {
    throw new Error('a float cell has no value');
  }
  if (width === 4) {
    return buffer.readUint32(cell.bb_pos + offset).toString(16).padStart(8, '0');
  }
  return buffer.readUint64(cell.bb_pos + offset).toString(16).padStart(16, '0');
}

/** 64-bit values read so far, each checked to be a BigInt. */
const wideValues: bigint[] = [];

function wide(value: bigint): bigint {
  if (typeof value !== 'bigint') {
    throw new Error('a 64-bit value was not read as a BigInt');
  }
  wideValues.push(value);
  return value;
}

/** Prints one cell as the report does: integers in decimal, floats as bits, text as hex. */
function render(cell: wire.Cell, field: Field): string {
  const kind = cell.valueType();
  if (field.sensitive !== (kind === wire.CellValue.RedactedCell)) {
    throw new Error(`field ${field.name} is sensitive=${field.sensitive} but holds ${wire.CellValue[kind]}`);
  }
  switch (kind) {
    case wire.CellValue.NullCell:
      if (!field.nullable) {
        throw new Error(`required field ${field.name} holds a null`);
      }
      return 'null';
    case wire.CellValue.RedactedCell:
      return 'redacted';
    default:
      return renderValue(cell);
  }
}

/** Prints a cell that holds a value, recursing through list elements. */
function renderValue(cell: wire.Cell): string {
  const kind = cell.valueType();
  const value = <T>(table: T): T => member(cell.value(table) as T | null);
  switch (kind) {
    case wire.CellValue.U8Cell:
      return `u8:${value(new wire.U8Cell()).value()}`;
    case wire.CellValue.I8Cell:
      return `i8:${value(new wire.I8Cell()).value()}`;
    case wire.CellValue.U16Cell:
      return `u16:${value(new wire.U16Cell()).value()}`;
    case wire.CellValue.I16Cell:
      return `i16:${value(new wire.I16Cell()).value()}`;
    case wire.CellValue.U32Cell:
      return `u32:${value(new wire.U32Cell()).value()}`;
    case wire.CellValue.I32Cell:
      return `i32:${value(new wire.I32Cell()).value()}`;
    case wire.CellValue.U64Cell:
      return `u64:${wide(value(new wire.U64Cell()).value())}`;
    case wire.CellValue.I64Cell:
      return `i64:${wide(value(new wire.I64Cell()).value())}`;
    case wire.CellValue.F32Cell:
      return `f32:${floatBits(value(new wire.F32Cell()), 4)}`;
    case wire.CellValue.F64Cell:
      return `f64:${floatBits(value(new wire.F64Cell()), 8)}`;
    case wire.CellValue.BoolCell:
      return `bool:${value(new wire.BoolCell()).value()}`;
    case wire.CellValue.StringCell: {
      // The exact UTF-8 bytes, borrowed from the frame, including an embedded NUL.
      const text = value(new wire.StringCell()).value(flatbuffers.Encoding.UTF8_BYTES);
      return `str:${hex(member(text) as Uint8Array)}`;
    }
    case wire.CellValue.BytesCell:
      return `bytes:${hex(member(value(new wire.BytesCell()).valueArray()))}`;
    case wire.CellValue.DatetimeCell:
      return `datetime:${wide(value(new wire.DatetimeCell()).unixNanos())}`;
    case wire.CellValue.DurationCell:
      return `duration:${wide(value(new wire.DurationCell()).nanoseconds())}`;
    case wire.CellValue.DecimalCell:
      return `decimal:${hex(member(value(new wire.DecimalCell()).unscaledArray()))}`;
    case wire.CellValue.ListCell: {
      const list = value(new wire.ListCell());
      const elements: string[] = [];
      for (let index = 0; index < list.elementsLength(); index += 1) {
        const element = member(list.elements(index));
        const elementKind = element.valueType();
        if (elementKind === wire.CellValue.NullCell || elementKind === wire.CellValue.RedactedCell) {
          throw new Error('a list element is null or redacted');
        }
        elements.push(renderValue(element));
      }
      return `list[${elements.join(',')}]`;
    }
    default:
      throw new Error(`undeclared cell kind ${kind}`);
  }
}

function renderCells(
  length: number,
  cellAt: (index: number, obj: wire.Cell) => wire.Cell | null,
  fields: Field[],
): string {
  if (length !== fields.length) {
    throw new Error(`${length} cells for ${fields.length} fields`);
  }
  return fields
    .map((field, index) => `${field.name}=${render(member(cellAt(index, new wire.Cell())), field)}`)
    .join(' ');
}

async function main(): Promise<void> {
  const probe = new Probe(await Exchange.open(target.websocketUri));

  const proof = await probe.command(
    'CREATE SCHEMA redirect_proof (value U8);',
    environment('NERVIX_PROBE_EXECUTION_REFERENCE'),
  );
  if (proof.dispositionType() !== wire.CommandDisposition.CommandCompleted) {
    throw new Error(`the leader-only redirect proof failed: ${proof.message()}`);
  }
  const operation = await probe.command(`SHOW CREATE RELAY ${target.relay};`);
  report(`OPERATION ${DISPOSITIONS.get(operation.dispositionType())}`);

  const failed = await probe.command('CREATE RELAY;');
  let span = 'none';
  if (failed.diagnosticsLength() > 0) {
    const location = member(failed.diagnostics(0)).span();
    if (location !== null) {
      span = `${location.start()}..${location.end()}`;
    }
  }
  report(
    `ERROR ${DISPOSITIONS.get(failed.dispositionType())} diagnostics=${failed.diagnosticsLength()} span=${span}`,
  );

  const home = probe.exchange;
  const subscribe = (withType: boolean): Promise<wire.Reply> =>
    home.request(wire.ClientRequest.SubscribeRequest, (builder) => {
      const domain = builder.createString(target.domain);
      const statement = builder.createString(
        `CREATE SUBSCRIPTION ${target.subscription} TO ${target.relay};`,
      );
      wire.SubscribeRequest.startSubscribeRequest(builder);
      wire.SubscribeRequest.addDomain(builder, domain);
      wire.SubscribeRequest.addStatement(builder, statement);
      if (withType) {
        wire.SubscribeRequest.addSubscriptionType(builder, wire.SubscriptionType.Row);
      }
      return wire.SubscribeRequest.endSubscribeRequest(builder);
    });
  const reply = await subscribe(true);
  if (reply.bodyType() !== wire.ReplyBody.SubscribeOutcome) {
    throw new Error(`a subscribe request was answered with ${wire.ReplyBody[reply.bodyType()]}`);
  }
  const subscribed = member(reply.body(new wire.SubscribeOutcome()) as wire.SubscribeOutcome | null);
  if (subscribed.dispositionType() !== wire.SubscribeDisposition.SubscriptionOpened) {
    throw new Error(`the subscription did not open: ${subscribed.message()}`);
  }
  const opened = member(
    subscribed.disposition(new wire.SubscriptionOpened()) as wire.SubscriptionOpened | null,
  );
  if (opened.subscriptionType() !== wire.SubscriptionType.Row) {
    throw new Error('the opened subscription does not confirm the Row type');
  }
  const handle = member(opened.subscription());
  const generation = wide(handle.generation());
  if (generation === 0n || handle.name() !== target.subscription) {
    throw new Error('the opened subscription has no valid handle');
  }
  const schema = member(opened.schema());
  const fields: Field[] = [];
  for (let index = 0; index < schema.fieldsLength(); index += 1) {
    const field = readField(member(schema.fields(index)));
    fields.push(field);
    report(fieldLine('FIELD', field));
  }
  const keyFields: Field[] = [];
  const parametrization = schema.parametrization();
  if (parametrization !== null) {
    report(`PARAMETRIZER ${member(parametrization.parametrizer())}`);
    for (let index = 0; index < parametrization.fieldsLength(); index += 1) {
      const field = readField(member(parametrization.fields(index)));
      keyFields.push(field);
      report(fieldLine('KEY', field));
    }
  }
  report('SUBSCRIBED');

  const observations = new Set([
    wire.ServerBody.LeadershipObserved,
    wire.ServerBody.DomainsObserved,
    wire.ServerBody.DomainSnapshotObserved,
    wire.ServerBody.ClusterObserved,
    wire.ServerBody.ServerNotice,
  ]);
  let seen = 0;
  while (seen < target.rows) {
    const message = await home.event();
    if (message.bodyType() !== wire.ServerBody.SubscriptionRows) {
      if (observations.has(message.bodyType())) {
        continue;
      }
      throw new Error(`the subscription reported ${wire.ServerBody[message.bodyType()]} first`);
    }
    const rows = member(message.body(new wire.SubscriptionRows()) as wire.SubscriptionRows | null);
    const rowsHandle = member(rows.subscription());
    if (rowsHandle.name() !== target.subscription || rowsHandle.generation() !== generation) {
      throw new Error('rows arrived for another subscription');
    }
    const batch = member(rows.batch());
    if (batch.rowsLength() === 0) {
      throw new Error('a row batch is empty');
    }
    const branchKey = batch.branchKey();
    if ((branchKey === null) !== (keyFields.length === 0)) {
      throw new Error('a batch carries a branch key exactly when its relay is parametrized');
    }
    const key =
      branchKey === null
        ? ''
        : renderCells(branchKey.cellsLength(), (index, obj) => branchKey.cells(index, obj), keyFields);
    for (let index = 0; index < batch.rowsLength(); index += 1) {
      const row = member(batch.rows(index));
      report(`ROW [${key}] ${renderCells(row.cellsLength(), (cell, obj) => row.cells(cell, obj), fields)}`);
      seen += 1;
    }
  }

  // Protocol checks only a native client can make: every 64-bit value stayed a BigInt, including
  // values past the safe-integer boundary a Number would round; a request that omits a required
  // optional scalar is refused rather than defaulted; and cancelling an identity that is not in
  // flight says so.
  if (!wideValues.some((value) => value > BigInt(Number.MAX_SAFE_INTEGER))) {
    throw new Error('no 64-bit value past the safe-integer boundary was read');
  }
  if (wideValues.some((value) => typeof value !== 'bigint')) {
    throw new Error('a 64-bit value was not read as a BigInt');
  }
  const refused = await subscribe(false);
  if (refused.bodyType() !== wire.ReplyBody.RequestRejected) {
    throw new Error(`a subscribe request without a type was answered with ${wire.ReplyBody[refused.bodyType()]}`);
  }
  const maximum = 0xffff_ffff_ffff_ffffn;
  const cancelReply = await home.request(wire.ClientRequest.CancelRequest, (builder) => {
    wire.CancelRequest.startCancelRequest(builder);
    wire.CancelRequest.addTargetRequestId(builder, maximum);
    return wire.CancelRequest.endCancelRequest(builder);
  });
  if (cancelReply.bodyType() !== wire.ReplyBody.CancelOutcome) {
    throw new Error('a cancel request was not answered with its outcome');
  }
  const cancelled = member(cancelReply.body(new wire.CancelOutcome()) as wire.CancelOutcome | null);
  if (cancelled.state() !== wire.CancelState.NotInFlight || cancelled.targetRequestId() !== maximum) {
    throw new Error('cancelling an identity that is not in flight did not say so');
  }
  report('CHECKS ok');

  const unsubscribed = await home.request(wire.ClientRequest.UnsubscribeRequest, (builder) => {
    const name = builder.createString(target.subscription);
    wire.UnsubscribeRequest.startUnsubscribeRequest(builder);
    wire.UnsubscribeRequest.addSubscription(builder, name);
    return wire.UnsubscribeRequest.endUnsubscribeRequest(builder);
  });
  if (unsubscribed.bodyType() !== wire.ReplyBody.UnsubscribeOutcome) {
    throw new Error('an unsubscribe request was not answered with its outcome');
  }
  const closed = member(unsubscribed.body(new wire.UnsubscribeOutcome()) as wire.UnsubscribeOutcome | null);
  switch (closed.dispositionType()) {
    case wire.UnsubscribeDisposition.SubscriptionDeleted:
      report('CLOSED completed');
      break;
    case wire.UnsubscribeDisposition.RequestFailed:
      report('CLOSED failed');
      break;
    default:
      throw new Error(`undeclared unsubscribe disposition ${closed.dispositionType()}`);
  }
  home.close();
  report('PASS');
}

const deadline = setTimeout(() => {
  process.stderr.write('probe failed: the probe did not finish within its deadline\n');
  process.exit(1);
}, 170_000);

const text = (value: Uint8Array | string | null): string => {
  if (value === null) {
    return 'str:';
  }
  return `str:${hex(typeof value === 'string' ? new TextEncoder().encode(value) : value)}`;
};

const bytesOf = (read: (encoding: flatbuffers.Encoding) => string | Uint8Array | null): Uint8Array =>
  member(read(flatbuffers.Encoding.UTF8_BYTES)) as Uint8Array;

const optionalText = (
  read: (encoding: flatbuffers.Encoding) => string | Uint8Array | null,
): string => {
  const value = read(flatbuffers.Encoding.UTF8_BYTES);
  return value === null ? 'none' : text(value);
};

function choiceValue(source: wire.Choice | wire.ChoiceSelection): string {
  switch (source.valueType()) {
    case wire.ChoiceValue.DomainPaceVariant: {
      const value = member(
        source.value(new wire.DomainPaceVariant()) as wire.DomainPaceVariant | null,
      );
      return `pace:${wire.DomainPaceChoice[member(value.value())]}`;
    }
    case wire.ChoiceValue.PlacementPolicyVariant: {
      const value = member(
        source.value(new wire.PlacementPolicyVariant()) as wire.PlacementPolicyVariant | null,
      );
      return `placement:${wire.PlacementPolicyChoice[member(value.value())]}`;
    }
    case wire.ChoiceValue.DomainChoiceReference: {
      const value = member(
        source.value(new wire.DomainChoiceReference()) as wire.DomainChoiceReference | null,
      );
      return `domain:${value.domain()}`;
    }
    case wire.ChoiceValue.ResourceChoiceReference: {
      const value = member(
        source.value(new wire.ResourceChoiceReference()) as wire.ResourceChoiceReference | null,
      );
      return `resource:${value.resource()}`;
    }
    case wire.ChoiceValue.ResourceVersionNumber: {
      const value = member(
        source.value(new wire.ResourceVersionNumber()) as wire.ResourceVersionNumber | null,
      );
      return `resource-version:${value.version().toString()}`;
    }
    case wire.ChoiceValue.LatestResourceVersion:
      return 'resource-version:LATEST';
    case wire.ChoiceValue.ModelChoiceReference: {
      const value = member(
        source.value(new wire.ModelChoiceReference()) as wire.ModelChoiceReference | null,
      );
      const node = member(value.node());
      return `model:${wire.ModelKind[member(node.kind())].toLowerCase()}/${node.name()}`;
    }
    case wire.ChoiceValue.FieldChoiceReference: {
      const value = member(
        source.value(new wire.FieldChoiceReference()) as wire.FieldChoiceReference | null,
      );
      return `field:${value.field()}`;
    }
    default:
      throw new Error(`undeclared choice value ${source.valueType()}`);
  }
}

function frameBuffer(frame: Uint8Array, identifier: string): flatbuffers.ByteBuffer {
  const buffer = new flatbuffers.ByteBuffer(frame);
  if (frame.length < 8 || !buffer.__has_identifier(identifier)) {
    throw new Error(`the frame lacks the ${identifier} identifier`);
  }
  return buffer;
}

interface OpenedSchema {
  opened: wire.SubscriptionOpened;
  fields: Field[];
  keys: Field[];
  lines: string[];
}

function openedSchema(reply: wire.Reply): OpenedSchema {
  const outcome = member(reply.body(new wire.SubscribeOutcome()) as wire.SubscribeOutcome | null);
  if (outcome.dispositionType() !== wire.SubscribeDisposition.SubscriptionOpened) {
    throw new Error('the subscription did not open');
  }
  const opened = member(outcome.disposition(new wire.SubscriptionOpened()) as wire.SubscriptionOpened | null);
  return { opened, ...rowSchema(member(opened.schema())) };
}

interface RowSchemaLines {
  fields: Field[];
  keys: Field[];
  lines: string[];
}

/** Renders a row schema: a FIELD line per field, then the branch and a KEY line per key field. */
function rowSchema(schema: wire.RowSchema): RowSchemaLines {
  const fields: Field[] = [];
  const keys: Field[] = [];
  const lines: string[] = [];
  for (let index = 0; index < schema.fieldsLength(); index += 1) {
    const field = readField(member(schema.fields(index)));
    fields.push(field);
    lines.push(fieldLine('FIELD', field));
  }
  const parametrization = schema.parametrization();
  if (parametrization !== null) {
    lines.push(`PARAMETRIZER ${member(parametrization.parametrizer())}`);
    for (let index = 0; index < parametrization.fieldsLength(); index += 1) {
      const field = readField(member(parametrization.fields(index)));
      keys.push(field);
      lines.push(fieldLine('KEY', field));
    }
  }
  return { fields, keys, lines };
}

/** Renders one diagnostic and its span, or `none` when it names no position. */
function diagnosticLine(diagnostic: wire.Diagnostic): string {
  const span = diagnostic.span();
  const location = span === null ? 'none' : `${span.start()}..${span.end()}`;
  return `DIAGNOSTIC span=${location} message=${text(bytesOf((encoding) => diagnostic.message(encoding)))}`;
}

/** Renders one command outcome, its first line after `head`. */
function commandLines(head: string, outcome: wire.CommandOutcome): string[] {
  const name = DISPOSITIONS.get(outcome.dispositionType());
  const origin = outcome.origin();
  if (name === undefined || origin === null) {
    throw new Error('a command outcome lacks a declared disposition or its origin');
  }
  const lines = [
    `${head} ${name} reference=${outcome.executionReference()} origin=${wire.OutcomeOrigin[origin]} message=${text(bytesOf((encoding) => outcome.message(encoding)))}`,
  ];
  for (let index = 0; index < outcome.diagnosticsLength(); index += 1) {
    lines.push(diagnosticLine(member(outcome.diagnostics(index))));
  }
  if (outcome.dispositionType() === wire.CommandDisposition.LeaderRedirect) {
    const redirect = member(outcome.disposition(new wire.LeaderRedirect()) as wire.LeaderRedirect | null);
    const leader = redirect.leader();
    lines.push(
      leader === null
        ? 'LEADER none'
        : `LEADER node=${leader.node()} grpc=${leader.grpcUri() ?? 'none'} console=${leader.webConsoleUri() ?? 'none'}`,
    );
  }
  if (outcome.dispositionType() === wire.CommandDisposition.OutcomeUnknown) {
    const unknown = member(outcome.disposition(new wire.OutcomeUnknown()) as wire.OutcomeUnknown | null);
    lines.push(`UNKNOWN cause=${wire.UnknownOutcomeCause[member(unknown.cause())]}`);
  }
  if (outcome.dispositionType() === wire.CommandDisposition.UserNotFound) {
    const refused = member(outcome.disposition(new wire.UserNotFound()) as wire.UserNotFound | null);
    lines.push(`USER_NOT_FOUND name=${member(refused.name())}`);
  }
  if (outcome.dispositionType() === wire.CommandDisposition.PasswordProfileRefused) {
    const refused = member(outcome.disposition(new wire.PasswordProfileRefused()) as wire.PasswordProfileRefused | null);
    lines.push(`PASSWORD_PROFILE_REFUSED reason=${wire.PasswordProfileRefusal[member(refused.reason())]}`);
  }
  if (outcome.dispositionType() === wire.CommandDisposition.UserAccessSelfTarget) {
    const refused = member(outcome.disposition(new wire.UserAccessSelfTarget()) as wire.UserAccessSelfTarget | null);
    lines.push(`USER_ACCESS_SELF_TARGET name=${member(refused.name())}`);
  }
  if (outcome.dispositionType() === wire.CommandDisposition.LastEnabledUser) {
    lines.push('LAST_ENABLED_USER');
  }
  const archive = outcome.backup();
  if (archive !== null) {
    lines.push(...backupLines(archive));
  }
  const restore = outcome.restore();
  if (restore !== null) {
    lines.push(...restoreReportLines(restore));
  }
  const dropped = outcome.dropReport();
  if (dropped !== null) lines.push(...dropReportLines(dropped));
  const stopped = outcome.stopReport();
  if (stopped !== null) lines.push(...stopReportLines(stopped));
  const changed = outcome.stateChange();
  if (changed !== null) lines.push(...stateChangeLines(changed));
  const warnings = outcome.memoryWarnings();
  if (warnings !== null) lines.push(...memoryWarningLines(warnings));
  const memory = outcome.domainMemory();
  if (memory !== null) lines.push(...domainMemoryLines(memory));
  const status = outcome.clusterStatus();
  if (status !== null) lines.push(...clusterStatusLines(status));
  const synced = outcome.syncReport();
  if (synced !== null) lines.push(...syncReportLines(synced));
  const state = outcome.state();
  if (state !== null) lines.push(...stateInspectionLines(state));
  const labels = outcome.entityLabels();
  if (labels !== null) lines.push(...entityLabelLines(labels));
  const users = outcome.userInspection();
  if (users !== null) lines.push(...userInspectionLines(users));
  const nodes = outcome.nodeInspection();
  if (nodes !== null) lines.push(...nodeInspectionLines(nodes));
  return lines;
}

/** Renders what a restore applied, or for a dry run would apply. */
function restoreReportLines(report: wire.RestoreReport): string[] {
  const mode = report.mode();
  const digest = member(report.digest()).bytesArray();
  if (mode === null || report.totalBytes() === 0n || digest === null || digest.length !== 32) {
    throw new Error('a restore report lacks its mode, size or digest');
  }
  const restored = report.users();
  const users =
    restored === null
      ? 'none'
      : `created:${restored.created()},skipped:${restored.skipped()},replaced:${restored.replaced()}`;
  const lines = [
    `RESTORE mode=${wire.RestoreMode[mode]} total_bytes=${report.totalBytes()} digest=${hex(digest)} captured_at=${report.capturedAt()} users=${users}`,
  ];
  for (let index = 0; index < report.domainsLength(); index += 1) {
    const domain = member(report.domains(index));
    const planned = domain.plannedModels() === null ? 'none' : 'present';
    lines.push(
      `RESTORE_DOMAIN source=${domain.source()} domain=${domain.domain()} resource_versions=${domain.resourceVersions()} models=${domain.models()} planned_models=${planned}`,
    );
    const warnings = domain.appliedMemoryWarnings();
    if (warnings !== null) lines.push(...memoryWarningLines(warnings));
  }
  for (let index = 0; index < report.stepsLength(); index += 1) {
    const step = member(report.steps(index));
    const kind = step.kind();
    const outcome = step.outcome();
    if (kind === null || outcome === null) {
      throw new Error('a restore step lacks its kind or outcome');
    }
    const domain = step.domain();
    if ((kind === wire.RestoreStepKind.Users) !== (domain === null)) {
      throw new Error('a restore step names a domain exactly when it changes one');
    }
    lines.push(
      `RESTORE_STEP kind=${wire.RestoreStepKind[kind]} domain=${domain ?? 'none'} outcome=${wire.RestoreStepOutcome[outcome]}`,
    );
  }
  return lines;
}

/** Renders a reference to one entity as its kind and its name. */
function entityText(entity: wire.NodeRef): string {
  return `${wire.ModelKind[member(entity.kind())]}/${entity.name()}`;
}

/** Renders the node that answered a cluster status, the graphs it loaded, and any under-replicated stateful units. */
function clusterStatusLines(status: wire.ClusterStatus): string[] {
  const graphs = member(status.graphs());
  const lines = [`CLUSTER_STATUS node=${status.node()} loaded_revision=${graphs.loadedRevision() ?? 'none'}`];
  const refused = graphs.refused();
  if (refused !== null) {
    const reason = text(bytesOf((encoding) => refused.reason(encoding)));
    lines.push(`REFUSED_GRAPHS revision=${member(refused.revision())} domain=${refused.domain()} reason=${reason}`);
  }
  for (let index = 0; index < status.underReplicatedUnitsLength(); index += 1) {
    const entry = member(status.underReplicatedUnits(index));
    const entity = entityText(member(entry.node()));
    const placement = statePlacement(entry);
    if (entry.replicas() >= entry.requestedReplicas()) {
      throw new Error('an under-replicated unit must have replicas < requestedReplicas');
    }
    lines.push(
      `UNDER_REPLICATED domain=${entry.domain()} entity=${entity} placement=${placement} replicas=${entry.replicas()} requested_replicas=${entry.requestedReplicas()}`,
    );
  }
  return lines;
}

/** Renders what dropping entities discarded, by entity and kind. */
function dropReportLines(report: wire.DropReport): string[] {
  const unreported: string[] = [];
  for (let index = 0; index < report.unreportedLength(); index += 1) {
    unreported.push(member(report.unreported(index)));
  }
  const lines = [`DROP unreported=${unreported.length === 0 ? 'none' : unreported.join(',')}`];
  for (let index = 0; index < report.entitiesLength(); index += 1) {
    const dropped = member(report.entities(index));
    lines.push(`DROPPED entity=${entityText(member(dropped.entity()))}`);
    for (let work = 0; work < dropped.discardedLength(); work += 1) {
      const discarded = member(dropped.discarded(work));
      lines.push(`DISCARDED kind=${wire.DiscardedWorkKind[member(discarded.kind())]} items=${discarded.items()}`);
    }
  }
  return lines;
}

/** Renders how a stop ended and the request that enforced it. */
function stopEndingText(report: wire.StopReport): string {
  switch (report.endingType()) {
    case wire.StopEnding.StopCompleted:
      return 'completed';
    case wire.StopEnding.StopEnforced: {
      const enforced = member(report.ending(new wire.StopEnforced()) as wire.StopEnforced | null);
      switch (enforced.byType()) {
        case wire.StopRequest.LicensingStopRequest:
          return 'enforced by=licensing';
        case wire.StopRequest.OperatorStopRequest: {
          const operator = member(enforced.by(new wire.OperatorStopRequest()) as wire.OperatorStopRequest | null);
          return `enforced by=operator:${operator.executionReference()}`;
        }
        default:
          throw new Error(`undeclared stop request ${enforced.byType()}`);
      }
    }
    default:
      throw new Error(`undeclared stop ending ${report.endingType()}`);
  }
}

/** Renders how a stop ended and what each node's teardown cut. */
function stopReportLines(report: wire.StopReport): string[] {
  const lines = [`STOP domain=${report.domain()} ending=${stopEndingText(report)}`];
  for (let index = 0; index < report.nodesLength(); index += 1) {
    const node = member(report.nodes(index));
    if (node.cutsType() === wire.NodeStopCuts.UnreportedStopCuts) {
      lines.push(`STOP_NODE name=${node.node()} cuts=unreported`);
      continue;
    }
    if (node.cutsType() !== wire.NodeStopCuts.ReportedStopCuts) {
      throw new Error(`undeclared stop cuts ${node.cutsType()}`);
    }
    const reported = member(node.cuts(new wire.ReportedStopCuts()) as wire.ReportedStopCuts | null);
    lines.push(`STOP_NODE name=${node.node()} cuts=${reported.cutsLength()}`);
    for (let position = 0; position < reported.cutsLength(); position += 1) {
      const cut = member(reported.cuts(position));
      lines.push(
        `STOP_CUT entity=${entityText(member(cut.entity()))} kind=${wire.StopCutKind[member(cut.kind())]} items=${cut.items()}`,
      );
    }
  }
  return lines;
}

/** Renders how a statement's change of one partition ended. */
function partitionChangeText(change: wire.PartitionStateChange): string {
  switch (change.outcomeType()) {
    case wire.PartitionChangeOutcome.PartitionChangeApplied:
      return 'applied';
    case wire.PartitionChangeOutcome.PartitionChangeCancelled: {
      const cancelled = member(change.outcome(new wire.PartitionChangeCancelled()) as wire.PartitionChangeCancelled | null);
      return `cancelled cause=${wire.StateChangeCancellation[member(cancelled.cause())]}`;
    }
    case wire.PartitionChangeOutcome.PartitionChangeFailed: {
      const failed = member(change.outcome(new wire.PartitionChangeFailed()) as wire.PartitionChangeFailed | null);
      return `failed failure=${wire.StateChangeFailure[member(failed.failure())]}`;
    }
    default:
      throw new Error(`undeclared partition change outcome ${change.outcomeType()}`);
  }
}

/** Renders what a statement changed in a state table, by unit, and the branches it failed on. */
function stateChangeLines(report: wire.StateChangeReport): string[] {
  const lines = [
    `STATE_CHANGE entity=${entityText(member(report.entity()))} table=${report.stateTable()} operation=${wire.StateChangeOperation[member(report.operation())]}`,
  ];
  for (let index = 0; index < report.partitionsLength(); index += 1) {
    const change = member(report.partitions(index));
    lines.push(
      `STATE_CHANGE_UNIT placement=${statePlacement(change)} branches_examined=${change.branchesExamined()} branches_changed=${change.branchesChanged()} rows_changed=${change.rowsChanged()} rows_in_flight=${change.rowsInFlight()} outcome=${partitionChangeText(change)}`,
    );
  }
  for (let index = 0; index < report.failedBranchesLength(); index += 1) {
    const failed = member(report.failedBranches(index));
    const fingerprint = failed.branch();
    const branch = fingerprint === null ? 'unparametrized' : branchFingerprint(fingerprint);
    lines.push(
      `STATE_CHANGE_FAILED placement=${statePlacement(failed)} branch=${branch} failure=${wire.StateChangeFailure[member(failed.failure())]}`,
    );
  }
  lines.push(`STATE_CHANGE_NOT_SHOWN branches=${report.failedBranchesNotShown()}`);
  return lines;
}

/** Renders how many replicas of each partition a SYNC asked for. */
function syncReplicasText(level: wire.SyncDurableToReplicas | wire.SyncInMemoryToReplicas): string {
  switch (level.replicasType()) {
    case wire.SyncReplicas.CountedReplicas: {
      const counted = member(level.replicas(new wire.CountedReplicas()) as wire.CountedReplicas | null);
      return `replicas:${counted.count()}`;
    }
    case wire.SyncReplicas.AllReplicas:
      return 'replicas:all';
    default:
      throw new Error(`undeclared sync replicas ${level.replicasType()}`);
  }
}

/** Renders where a SYNC asked the state of every partition to be, and on what. */
function syncLevelText(report: wire.SyncReport): string {
  switch (report.levelType()) {
    case wire.SyncLevel.SyncDurableToOwner:
      return 'durable:owner';
    case wire.SyncLevel.SyncDurableToReplicas: {
      const level = member(report.level(new wire.SyncDurableToReplicas()) as wire.SyncDurableToReplicas | null);
      return `durable:${syncReplicasText(level)}`;
    }
    case wire.SyncLevel.SyncInMemoryToReplicas: {
      const level = member(report.level(new wire.SyncInMemoryToReplicas()) as wire.SyncInMemoryToReplicas | null);
      return `memory:${syncReplicasText(level)}`;
    }
    default:
      throw new Error(`undeclared sync level ${report.levelType()}`);
  }
}

/** Renders what called a SYNC off. */
function syncCancellationText(cancelled: wire.SyncCancelled): string {
  switch (cancelled.byType()) {
    case wire.SyncCancellation.SyncCancelRequested:
      return 'request';
    case wire.SyncCancellation.SyncLimitPassed: {
      const limit = member(cancelled.by(new wire.SyncLimitPassed()) as wire.SyncLimitPassed | null);
      return `limit:${limit.afterNanos()}`;
    }
    case wire.SyncCancellation.SyncDomainStopped:
      return 'stop';
    case wire.SyncCancellation.SyncLeadershipLost:
      return 'leadership';
    default:
      throw new Error(`undeclared sync cancellation ${cancelled.byType()}`);
  }
}

/** Renders how a SYNC ended. */
function syncEndingText(report: wire.SyncReport): string {
  switch (report.endingType()) {
    case wire.SyncEnding.SyncReached:
      return 'reached';
    case wire.SyncEnding.SyncFailed:
      return 'failed';
    case wire.SyncEnding.SyncCancelled: {
      const cancelled = member(report.ending(new wire.SyncCancelled()) as wire.SyncCancelled | null);
      return `cancelled by=${syncCancellationText(cancelled)}`;
    }
    default:
      throw new Error(`undeclared sync ending ${report.endingType()}`);
  }
}

/** Renders a non-empty set of states in the order the frame lists them. */
function ownershipStatesText(holder: wire.SyncWaitSave | wire.SyncWaitCapacity | wire.UnsavedStates): string {
  const names: string[] = [];
  for (let index = 0; index < holder.statesLength(); index += 1) {
    names.push(member(wire.OwnershipStateComponent[member(holder.states(index))] ?? null));
  }
  if (names.length === 0) throw new Error('a sync report names no state');
  return names.join(',');
}

/** Renders what an unfinished partition was still waiting for. */
function syncWaitText(cancelled: wire.PartitionCancelled): string {
  switch (cancelled.waitingForType()) {
    case wire.SyncWait.SyncWaitNoOwner:
      return 'no-owner';
    case wire.SyncWait.SyncWaitOwner:
      return 'owner';
    case wire.SyncWait.SyncWaitSave: {
      const save = member(cancelled.waitingFor(new wire.SyncWaitSave()) as wire.SyncWaitSave | null);
      return `save:${ownershipStatesText(save)}`;
    }
    case wire.SyncWait.SyncWaitCapacity: {
      const capacity = member(cancelled.waitingFor(new wire.SyncWaitCapacity()) as wire.SyncWaitCapacity | null);
      return `capacity:${ownershipStatesText(capacity)}`;
    }
    case wire.SyncWait.SyncWaitServers: {
      const servers = member(cancelled.waitingFor(new wire.SyncWaitServers()) as wire.SyncWaitServers | null);
      return `servers:${servers.assigned()}`;
    }
    case wire.SyncWait.SyncWaitReplicas: {
      const replicas = member(cancelled.waitingFor(new wire.SyncWaitReplicas()) as wire.SyncWaitReplicas | null);
      const nodes: string[] = [];
      for (let index = 0; index < replicas.nodesLength(); index += 1) nodes.push(member(replicas.nodes(index)));
      if (nodes.length === 0) throw new Error('a sync report names no server it waited for');
      return `replicas:${nodes.join(',')}`;
    }
    default:
      throw new Error(`undeclared sync wait ${cancelled.waitingForType()}`);
  }
}

/** Renders whether one partition reached the level, and why not. */
function partitionOutcomeText(partition: wire.PartitionSync): string {
  switch (partition.outcomeType()) {
    case wire.PartitionSyncOutcome.PartitionReached:
      return 'reached';
    case wire.PartitionSyncOutcome.PartitionFailed: {
      const failed = member(partition.outcome(new wire.PartitionFailed()) as wire.PartitionFailed | null);
      return `failed reason=${wire.SyncFailure[member(failed.reason())]}`;
    }
    case wire.PartitionSyncOutcome.PartitionCancelled: {
      const cancelled = member(partition.outcome(new wire.PartitionCancelled()) as wire.PartitionCancelled | null);
      return `cancelled waiting_for=${syncWaitText(cancelled)}`;
    }
    default:
      throw new Error(`undeclared partition outcome ${partition.outcomeType()}`);
  }
}

/** Renders how a SYNC ended, how far each partition came and what no save covers. */
function syncReportLines(report: wire.SyncReport): string[] {
  const lines = [`SYNC domain=${report.domain()} level=${syncLevelText(report)} ending=${syncEndingText(report)}`];
  for (let index = 0; index < report.partitionsLength(); index += 1) {
    const partition = member(report.partitions(index));
    lines.push(
      `SYNC_PARTITION entity=${entityText(member(partition.entity()))} unit=${statePlacement(partition)} owner=${partition.owner() ?? 'none'} confirmed=${partition.confirmed()} asked=${partition.asked()} outcome=${partitionOutcomeText(partition)}`,
    );
  }
  for (let index = 0; index < report.unsavedLength(); index += 1) {
    const unsaved = member(report.unsaved(index));
    lines.push(`UNSAVED entity=${entityText(member(unsaved.entity()))} states=${ownershipStatesText(unsaved)}`);
  }
  return lines;
}

/** Renders one control group as its hierarchy and its path. */
function controlGroupText(group: wire.ControlGroup): string {
  return `${wire.NodeControlGroupHierarchy[member(group.hierarchy())]}:${text(bytesOf((encoding) => group.path(encoding)))}`;
}

/** Renders what bounds the room of a server. */
function memoryRoomBoundText(room: wire.MemoryRoom): string {
  switch (room.boundType()) {
    case wire.MemoryRoomBound.DataRoom:
      return 'data';
    case wire.MemoryRoomBound.AvailableRamRoom:
      return 'available_ram';
    case wire.MemoryRoomBound.ControlGroupRoom: {
      const bound = member(room.bound(new wire.ControlGroupRoom()) as wire.ControlGroupRoom | null);
      return controlGroupText(member(bound.group()));
    }
    default:
      throw new Error(`undeclared bound of a memory room ${room.boundType()}`);
  }
}

/** Renders a figure that a server could not read. */
function memoryFigureText(missing: wire.MissingMemoryFigure): string {
  switch (missing.figureType()) {
    case wire.MemoryFigure.AvailableRamFigure:
      return 'available_ram';
    case wire.MemoryFigure.ControlGroupsFigure:
      return 'control_groups';
    case wire.MemoryFigure.ControlGroupFigure: {
      const figure = member(missing.figure(new wire.ControlGroupFigure()) as wire.ControlGroupFigure | null);
      return `${wire.ControlGroupFigureKind[member(figure.kind())]}:${controlGroupText(member(figure.group()))}`;
    }
    default:
      throw new Error(`undeclared memory figure ${missing.figureType()}`);
  }
}

/** Renders a figure of a plan: its bytes, and whether more can be needed. */
function plannedMemoryText(planned: wire.PlannedMemory | null): string {
  const figure = member(planned);
  return `planned=${figure.knownBytes()} at_least=${figure.atLeast()}`;
}

/** Renders what a change is planned to need that its servers lack, and what is not known yet. */
function memoryWarningLines(warnings: wire.MemoryWarnings): string[] {
  const lines: string[] = [];
  for (let index = 0; index < warnings.shortfallsLength(); index += 1) {
    const shortfall = member(warnings.shortfalls(index));
    const room = member(shortfall.room());
    lines.push(`MEMORY_SHORT server=${shortfall.server()} room=${room.bytes()} bound=${memoryRoomBoundText(room)}`);
    for (let position = 0; position < room.missingLength(); position += 1) {
      const missing = member(room.missing(position));
      lines.push(
        `MEMORY_ROOM_MISSING figure=${memoryFigureText(missing)} reason=${wire.NodeUnmeasuredReason[member(missing.reason())]}`,
      );
    }
    for (let position = 0; position < shortfall.nodesLength(); position += 1) {
      const node = member(shortfall.nodes(position));
      lines.push(
        `MEMORY_SHORT_NODE entity=${entityText(member(node.node()))} units=${node.units()} ${plannedMemoryText(node.planned())} basis=${wire.PlanBasis[member(node.basis())]} elsewhere=${node.elsewhere() ?? 'none'}`,
      );
    }
  }
  for (let index = 0; index < warnings.awaitingLength(); index += 1) {
    const awaiting = member(warnings.awaiting(index));
    lines.push(
      `MEMORY_AWAITING entity=${entityText(member(awaiting.node()))} ${plannedMemoryText(awaiting.planned())} basis=${wire.PlanBasis[member(awaiting.basis())]}`,
    );
  }
  for (let index = 0; index < warnings.crowdedLength(); index += 1) {
    lines.push(crowdedParametrizerLine(member(warnings.crowded(index))));
  }
  return lines;
}

function crowdedParametrizerLine(crowded: wire.CrowdedParametrizer): string {
  return `MEMORY_CROWDED parametrizer=${crowded.parametrizer()} partitions=${crowded.partitions()} max_branches=${crowded.maxBranches()}`;
}

/** Renders what is planned for a domain's graph and what each of its servers holds for it. */
function domainMemoryLines(memory: wire.DomainMemory): string[] {
  const lines = [
    `DOMAIN_MEMORY plans=${memory.plansLength()} crowded=${memory.crowdedLength()} branches=${memory.branchesLength()} servers=${memory.serversLength()}`,
  ];
  for (let index = 0; index < memory.plansLength(); index += 1) {
    lines.push(memoryPlanLine(member(memory.plans(index))));
  }
  for (let index = 0; index < memory.crowdedLength(); index += 1) {
    lines.push(crowdedParametrizerLine(member(memory.crowded(index))));
  }
  for (let index = 0; index < memory.branchesLength(); index += 1) {
    lines.push(...liveBranchesLines(member(memory.branches(index))));
  }
  for (let index = 0; index < memory.serversLength(); index += 1) {
    lines.push(...domainMemoryOnServerLines(member(memory.servers(index))));
  }
  return lines;
}

/** Renders what a graph node asks for, and in how many parts its plan comes. */
function memoryPlanLine(plan: wire.NodeMemoryPlan): string {
  const parametrizers: string[] = [];
  for (let index = 0; index < plan.copiesForBranchesOfLength(); index += 1) {
    parametrizers.push(member(plan.copiesForBranchesOf(index)));
  }
  return `MEMORY_PLAN entity=${entityText(member(plan.node()))} request=${plan.request() ?? 'none'} copies_for_branches_of=[${parametrizers.join(',')}] outside_branches=${plan.copyOutsideBranches()} holdings=${plan.holdingsLength()}`;
}

function liveBranchesLines(branches: wire.LiveBranches): string[] {
  const head = `LIVE_BRANCHES parametrizer=${branches.parametrizer()} max_branches=${branches.maxBranches()}`;
  switch (branches.countType()) {
    case wire.LiveBranchCount.NoBranchRuns: return [`${head} stopped`];
    case wire.LiveBranchCount.CountedBranches: {
      const counted = member(branches.count(new wire.CountedBranches()) as wire.CountedBranches | null);
      const lines = [`${head} counted=${counted.counted()}`];
      for (let index = 0; index < counted.uncountedLength(); index += 1) {
        const uncounted = member(counted.uncounted(index));
        lines.push(`UNCOUNTED_PARTITIONS partitions=${uncounted.partitions()} ${uncountedReason(uncounted)}`);
      }
      return lines;
    }
    default: throw new Error(`undeclared branch count ${branches.countType()}`);
  }
}

/** Why nobody counted the branches of a partition. */
function uncountedReason(uncounted: wire.UncountedPartitions): string {
  switch (uncounted.becauseType()) {
    case wire.UncountedReason.PartitionWithoutServer: return 'without_server';
    case wire.UncountedReason.PartitionUnanswered: {
      const unanswered = member(uncounted.because(new wire.PartitionUnanswered()) as wire.PartitionUnanswered | null);
      return `unanswered server=${unanswered.server()} reason=${text(bytesOf((encoding) => unanswered.reason(encoding)))}`;
    }
    case wire.UncountedReason.PartitionNotInstalled: {
      const waiting = member(uncounted.because(new wire.PartitionNotInstalled()) as wire.PartitionNotInstalled | null);
      return `not_installed server=${waiting.server()}`;
    }
    default: throw new Error(`undeclared reason of uncounted partitions ${uncounted.becauseType()}`);
  }
}

function domainMemoryOnServerLines(server: wire.DomainMemoryOnServer): string[] {
  const head = `DOMAIN_ON_SERVER server=${server.server()}`;
  switch (server.memoryType()) {
    case wire.ServerDomainMemory.DomainHoldingsUnavailable: {
      const unavailable = member(server.memory(new wire.DomainHoldingsUnavailable()) as wire.DomainHoldingsUnavailable | null);
      const replicas: string[] = [];
      for (let index = 0; index < unavailable.replicasLength(); index += 1) {
        replicas.push(entityText(member(unavailable.replicas(index))));
      }
      return [
        `${head} unavailable=${text(bytesOf((encoding) => unavailable.reason(encoding)))} replicas=[${replicas.join(',')}]`,
      ];
    }
    case wire.ServerDomainMemory.DomainHoldings: {
      const holdings = member(server.memory(new wire.DomainHoldings()) as wire.DomainHoldings | null);
      return [head, ...nodeMemoryReadingLines(member(holdings.node())), ...domainHoldingsLines(holdings)];
    }
    default: throw new Error(`undeclared answer of a server ${server.memoryType()}`);
  }
}

function domainHoldingsLines(holdings: wire.DomainHoldings): string[] {
  const lines: string[] = [];
  for (let index = 0; index < holdings.memoriesLength(); index += 1) {
    const held = member(holdings.memories(index));
    const memory = physicalMemoryText(held.memoryType(), (table) => held.memory(table));
    const measured = member(held.measured());
    lines.push(`DOMAIN_HOLDS memory=${memory} known=${measured.knownBytes()} at_least=${measured.atLeast()}`);
  }
  for (let index = 0; index < holdings.nodesLength(); index += 1) {
    lines.push(...graphNodeHoldingsLines(member(holdings.nodes(index))));
  }
  return lines;
}

function graphNodeHoldingsLines(held: wire.GraphNodeHoldings): string[] {
  const memory = physicalMemoryText(held.memoryType(), (table) => held.memory(table));
  const lines = [
    `GRAPH_NODE_HOLDS entity=${entityText(member(held.node()))} memory=${memory} own=${held.ownBytes()} shared=${held.sharedBytes()}`,
  ];
  for (let index = 0; index < held.limitedLength(); index += 1) {
    const limited = member(held.limited(index));
    lines.push(
      `LIMITED_USE resource=${wire.LimitedResource[member(limited.resource())]} limit=${limited.limitBytes()} copies=${limited.copies()} used=${limited.usedBytes()} fullest=${limited.fullestBytes()}`,
    );
  }
  for (let index = 0; index < held.buffersLength(); index += 1) {
    lines.push(...connectorBufferLines(member(held.buffers(index))));
  }
  return lines;
}

function connectorBufferLines(buffer: wire.ConnectorBuffer): string[] {
  const connector = text(bytesOf((encoding) => buffer.connector(encoding)));
  const entity = text(bytesOf((encoding) => buffer.entity(encoding)));
  const name = text(bytesOf((encoding) => buffer.buffer(encoding)));
  const head = `CONNECTOR_BUFFER connector=${connector} entity=${entity} buffer=${name}`;
  let accounting: string;
  switch (buffer.measurementType()) {
    case wire.BufferMeasurement.MeasuredBuffer: {
      const measured = member(buffer.measurement(new wire.MeasuredBuffer()) as wire.MeasuredBuffer | null);
      accounting = `Measured bytes=${measured.bytes()}`;
      break;
    }
    case wire.BufferMeasurement.UnmeasuredBuffer: {
      const unmeasured = member(buffer.measurement(new wire.UnmeasuredBuffer()) as wire.UnmeasuredBuffer | null);
      accounting = wire.UnmeasuredBufferKind[member(unmeasured.kind())];
      break;
    }
    default: throw new Error(`undeclared measurement of a buffer ${buffer.measurementType()}`);
  }
  const bound = text(bytesOf((encoding) => buffer.bound(encoding)));
  const owner = wire.BufferOwner[member(buffer.owner())];
  const count = buffer.ownerCount() ?? "none";
  const shared = buffer.sharedClient();
  const client = shared === null ? "none" : text(bytesOf((encoding) => buffer.sharedClient(encoding)));
  const lines = [`${head} accounting=${accounting} bound=${bound} owner=${owner} count=${count} client=${client}`];
  for (let index = 0; index < buffer.limitsLength(); index += 1) {
    const limit = member(buffer.limits(index));
    lines.push(`BUFFER_LIMIT amount=${limit.amount()} unit=${wire.BufferLimitUnit[member(limit.unit())]} scope=${wire.BufferLimitScope[member(limit.scope())]}`);
  }
  return lines;
}

function physicalMemoryText(
  kind: wire.PhysicalMemory,
  read: (table: wire.WholeGpuMemory | wire.GpuInstanceMemory) => unknown,
): string {
  switch (kind) {
    case wire.PhysicalMemory.ServerRam: return 'server_ram';
    case wire.PhysicalMemory.WholeGpuMemory: {
      const gpu = member(read(new wire.WholeGpuMemory()) as wire.WholeGpuMemory | null);
      return `gpu:${gpu.gpu()}`;
    }
    case wire.PhysicalMemory.GpuInstanceMemory: {
      const instance = member(read(new wire.GpuInstanceMemory()) as wire.GpuInstanceMemory | null);
      return `gpu_instance:${instance.gpu()}:${instance.instance()}`;
    }
    default: throw new Error(`undeclared physical memory ${kind}`);
  }
}

/** Renders one frame of a resource upload stream. */
function uploadLines(frame: Uint8Array): string[] {
  const message = wire.UploadMessage.getRootAsUploadMessage(frameBuffer(frame, 'NXUM'));
  switch (message.partType()) {
    case wire.UploadPart.UploadStart: {
      const start = member(message.part(new wire.UploadStart()) as wire.UploadStart | null);
      return [`UPLOAD_START request=${start.requestId()} domain=${start.domain()} resource=${start.resource()} identity=${start.uploadIdentity()} total_bytes=${start.totalBytes()}`];
    }
    case wire.UploadPart.UploadChunk: {
      const chunk = member(message.part(new wire.UploadChunk()) as wire.UploadChunk | null);
      return [`UPLOAD_CHUNK bytes=${hex(member(chunk.bytesArray()))}`];
    }
    default:
      throw new Error(`undeclared upload part ${message.partType()}`);
  }
}

/** Renders the typed outcome and all diagnostics of a resource upload. */
function uploadReplyLines(frame: Uint8Array): string[] {
  const reply = wire.UploadReply.getRootAsUploadReply(frameBuffer(frame, 'NXUR'));
  const prefix = `UPLOAD_REPLY ${reply.requestId() ?? 'none'}`;
  let line: string;
  switch (reply.dispositionType()) {
    case wire.UploadDisposition.ResourceInstalled: {
      const installed = member(reply.disposition(new wire.ResourceInstalled()) as wire.ResourceInstalled | null);
      line = `${prefix} INSTALLED identity=${installed.uploadIdentity()} version=${installed.version()} origin=${wire.OutcomeOrigin[member(installed.origin())]}`;
      break;
    }
    case wire.UploadDisposition.UploadFailed: {
      const failed = member(reply.disposition(new wire.UploadFailed()) as wire.UploadFailed | null);
      line = `${prefix} FAILED identity=${failed.uploadIdentity() ?? 'none'} failure=${wire.UploadFailure[member(failed.failure())]} version=${failed.assignedVersion() ?? 'none'}`;
      break;
    }
    case wire.UploadDisposition.LeaderRedirect: {
      const redirect = member(reply.disposition(new wire.LeaderRedirect()) as wire.LeaderRedirect | null);
      const leader = redirect.leader();
      line = leader === null ? `${prefix} NOT_LEADER leader=none`
        : `${prefix} NOT_LEADER leader=${leader.node()} grpc=${leader.grpcUri() ?? 'none'} console=${leader.webConsoleUri() ?? 'none'}`;
      break;
    }
    default:
      throw new Error(`undeclared upload disposition ${reply.dispositionType()}`);
  }
  const lines = [`${line} message=${text(bytesOf((encoding) => reply.message(encoding)))}`];
  for (let index = 0; index < reply.diagnosticsLength(); index += 1) {
    const diagnostic = member(reply.diagnostics(index));
    const span = diagnostic.span();
    const location = span === null ? 'none' : `${span.start()}..${span.end()}`;
    lines.push(`DIAGNOSTIC span=${location} message=${text(bytesOf((encoding) => diagnostic.message(encoding)))}`);
  }
  return lines;
}

/** Renders one frame of a restore stream. */
function restoreLines(frame: Uint8Array): string[] {
  const message = wire.RestoreMessage.getRootAsRestoreMessage(frameBuffer(frame, 'NXRM'));
  switch (message.partType()) {
    case wire.RestorePart.RestoreStart: {
      const start = member(message.part(new wire.RestoreStart()) as wire.RestoreStart | null);
      const digest = member(start.digest()).bytesArray();
      if (start.requestId() === 0n || start.totalBytes() === 0n || digest === null || digest.length !== 32) {
        throw new Error('a restore start lacks its request, size or digest');
      }
      return [
        `RESTORE_START request=${start.requestId()} reference=${start.executionReference()} statement=${text(bytesOf((encoding) => start.statement(encoding)))} total_bytes=${start.totalBytes()} digest=${hex(digest)}`,
      ];
    }
    case wire.RestorePart.RestoreChunk: {
      const chunk = member(message.part(new wire.RestoreChunk()) as wire.RestoreChunk | null);
      const bytes = chunk.bytesArray();
      if (bytes === null || bytes.length === 0) {
        throw new Error('a restore chunk is empty');
      }
      return [`RESTORE_CHUNK bytes=${hex(bytes)}`];
    }
    default:
      throw new Error(`undeclared restore part ${message.partType()}`);
  }
}

/** Renders the frame that answers a restore stream. */
function restoreReplyLines(frame: Uint8Array): string[] {
  const reply = wire.RestoreReply.getRootAsRestoreReply(frameBuffer(frame, 'NXRR'));
  const request = reply.requestId() ?? 'none';
  switch (reply.dispositionType()) {
    case wire.RestoreDisposition.CommandOutcome:
      return commandLines(
        `RESTORE_REPLY ${request} COMMAND`,
        member(reply.disposition(new wire.CommandOutcome()) as wire.CommandOutcome | null),
      );
    case wire.RestoreDisposition.RestoreUploadFailed: {
      const failed = member(reply.disposition(new wire.RestoreUploadFailed()) as wire.RestoreUploadFailed | null);
      return [
        `RESTORE_REPLY ${request} FAILED failure=${wire.RestoreUploadFailure[member(failed.failure())]} message=${text(bytesOf((encoding) => failed.message(encoding)))}`,
      ];
    }
    default:
      throw new Error(`undeclared restore disposition ${reply.dispositionType()}`);
  }
}

/** Renders the archive a completed backup reports. */
function backupLines(archive: wire.BackupArchiveSummary): string[] {
  const digest = member(archive.digest()).bytesArray();
  const resources = archive.resources();
  if (archive.totalBytes() === 0n || digest === null || digest.length !== 32 || resources === null) {
    throw new Error('a backup archive lacks its size, digest or resources');
  }
  const users = archive.users();
  const lines = [
    `BACKUP total_bytes=${archive.totalBytes()} digest=${hex(digest)} captured_at=${archive.capturedAt()} retained_until=${archive.retainedUntil()} resources=${wire.BackupResources[resources]} users=${users ?? 'none'}`,
  ];
  for (let index = 0; index < archive.domainsLength(); index += 1) {
    const domain = member(archive.domains(index));
    lines.push(
      `BACKUP_DOMAIN domain=${domain.domain()} revision=${domain.revision()} sections=${domain.sections()} section_bytes=${domain.sectionBytes()}`,
    );
  }
  return lines;
}

/** Renders the request of a backup download. */
function downloadRequestLines(frame: Uint8Array): string[] {
  const request = wire.BackupDownloadRequest.getRootAsBackupDownloadRequest(frameBuffer(frame, 'NXBQ'));
  return [`REQUEST DOWNLOAD_BACKUP reference=${request.executionReference()}`];
}

/** Renders one frame of a backup download stream. */
function downloadLines(frame: Uint8Array): string[] {
  const message = wire.BackupDownloadMessage.getRootAsBackupDownloadMessage(frameBuffer(frame, 'NXBD'));
  switch (message.partType()) {
    case wire.BackupDownloadPart.BackupArchiveStart: {
      const start = member(message.part(new wire.BackupArchiveStart()) as wire.BackupArchiveStart | null);
      const digest = member(start.digest()).bytesArray();
      if (start.totalBytes() === 0n || digest === null || digest.length !== 32) {
        throw new Error('a download start lacks its size or digest');
      }
      return [`DOWNLOAD START total_bytes=${start.totalBytes()} digest=${hex(digest)}`];
    }
    case wire.BackupDownloadPart.BackupArchiveChunk: {
      const chunk = member(message.part(new wire.BackupArchiveChunk()) as wire.BackupArchiveChunk | null);
      const bytes = chunk.bytesArray();
      if (bytes === null || bytes.length === 0) {
        throw new Error('a download chunk is empty');
      }
      return [`DOWNLOAD CHUNK bytes=${hex(bytes)}`];
    }
    case wire.BackupDownloadPart.BackupArchiveComplete:
      return ['DOWNLOAD COMPLETE'];
    case wire.BackupDownloadPart.BackupDownloadFailed: {
      const failed = member(message.part(new wire.BackupDownloadFailed()) as wire.BackupDownloadFailed | null);
      return [
        `DOWNLOAD FAILED failure=${wire.BackupDownloadFailure[member(failed.failure())]} message=${text(bytesOf((encoding) => failed.message(encoding)))}`,
      ];
    }
    case wire.BackupDownloadPart.LeaderRedirect: {
      const redirect = member(message.part(new wire.LeaderRedirect()) as wire.LeaderRedirect | null);
      const leader = redirect.leader();
      return [
        leader === null
          ? 'DOWNLOAD LEADER none'
          : `DOWNLOAD LEADER node=${leader.node()} grpc=${leader.grpcUri() ?? 'none'} console=${leader.webConsoleUri() ?? 'none'}`,
      ];
    }
    case wire.BackupDownloadPart.BackupArchiveHolder: {
      const answer = member(message.part(new wire.BackupArchiveHolder()) as wire.BackupArchiveHolder | null);
      const holder = member(answer.holder());
      return [
        `DOWNLOAD HOLDER node=${holder.node()} grpc=${holder.grpcUri() ?? 'none'} console=${holder.webConsoleUri() ?? 'none'}`,
      ];
    }
    default:
      throw new Error(`undeclared download part ${message.partType()}`);
  }
}

/** Renders a domain clock as the serving node has it installed. */
function clockLine(clock: wire.DomainClockObservation): string {
  const generation = clock.generation();
  switch (clock.stateType()) {
    case wire.DomainClockObservedState.StoppedDomainClock:
      return `CLOCK generation=${generation} state=stopped`;
    case wire.DomainClockObservedState.UninstalledDomainClock:
      return `CLOCK generation=${generation} state=uninstalled`;
    case wire.DomainClockObservedState.UnpacedDomainClock:
      return `CLOCK generation=${generation} state=unpaced`;
    case wire.DomainClockObservedState.PacedDomainClock: {
      const paced = member(clock.state(new wire.PacedDomainClock()) as wire.PacedDomainClock | null);
      // A rate is positive and finite, so no engine rewrites its bits when it becomes a Number.
      const bits = new DataView(new ArrayBuffer(8));
      bits.setFloat64(0, member(paced.timeRate()));
      const rate = bits.getBigUint64(0).toString(16).padStart(16, '0');
      return `CLOCK generation=${generation} state=paced period=${paced.periodNanos()} skew=${paced.skewNanos()} origin=${paced.logicalOriginUnixNanos()} anchor=${paced.utcAnchorUnixNanos()} rate=f64:${rate}`;
    }
    default:
      throw new Error(`undeclared domain clock state ${clock.stateType()}`);
  }
}

/** Renders an opened producer and the input schema its batches carry. */
function producerLines(id: bigint, opened: wire.ProducerOpened, message: string): string[] {
  const contract = member(opened.contract()).bytesArray();
  if (contract === null || contract.length !== 32) {
    throw new Error("an opened producer's contract is not a 32-byte fingerprint");
  }
  const attachment = opened.attachmentArray();
  if (attachment === null || attachment.length !== 16) {
    throw new Error("an opened producer's attachment is not 16 bytes");
  }
  let window: string;
  switch (opened.windowType()) {
    case wire.ProducerWindow.SequentialProducerWindow:
      window = 'sequential';
      break;
    case wire.ProducerWindow.ParallelProducerWindow: {
      const parallel = member(
        opened.window(new wire.ParallelProducerWindow()) as wire.ParallelProducerWindow | null,
      );
      window = `parallel:${parallel.max()}`;
      break;
    }
    default:
      throw new Error(`undeclared producer window ${opened.windowType()}`);
  }
  const lines = [
    `REPLY ${id} INGESTOR_OPENED domain=${opened.domain()} ingestor=${opened.ingestor()} generation=${opened.generation()} contract=${hex(contract)} attachment=${hex(attachment)} window=${window} ack_timeout=${opened.ackTimeoutNanos()} retry=${opened.retryBackoffNanos()}/${opened.retryMaxBackoffNanos()} granted=${opened.grantedBatches()}/${opened.grantedBytes()} max_batch=${opened.maxBatchBytes()}/${opened.maxBatchRows()} admission=${wire.ProducerAdmission[member(opened.admission())]} message=${message}`,
  ];
  for (let index = 0; index < opened.fieldsLength(); index += 1) {
    lines.push(fieldLine('FIELD', readField(member(opened.fields(index)))));
  }
  return lines;
}

/** Renders the terminal outcome of one submitted batch. */
function submissionLine(id: bigint, outcome: wire.SubmissionOutcome): string {
  const message = text(bytesOf((encoding) => outcome.message(encoding)));
  switch (outcome.dispositionType()) {
    case wire.SubmissionDisposition.SubmissionCompleted:
      return `REPLY ${id} SUBMISSION completed message=${message}`;
    case wire.SubmissionDisposition.SubmissionNotAdmitted: {
      const notAdmitted = member(
        outcome.disposition(new wire.SubmissionNotAdmitted()) as wire.SubmissionNotAdmitted | null,
      );
      return `REPLY ${id} SUBMISSION not_admitted refusal=${wire.SubmissionRefusal[member(notAdmitted.refusal())]} message=${message}`;
    }
    case wire.SubmissionDisposition.SubmissionOutcomeUnknown: {
      const unknown = member(
        outcome.disposition(new wire.SubmissionOutcomeUnknown()) as wire.SubmissionOutcomeUnknown | null,
      );
      return `REPLY ${id} SUBMISSION unknown cause=${wire.OutcomeUncertainty[member(unknown.cause())]} message=${message}`;
    }
    default:
      throw new Error(`undeclared submission disposition ${outcome.dispositionType()}`);
  }
}

function submissionRowsLines(id: bigint, part: wire.SubmissionRowsPart): string[] {
  if (part.totalResults() === 0 || part.totalResults() > part.rowCount()
      || part.incompleteLength() === 0 || part.offset() + part.incompleteLength() > part.totalResults()) {
    throw new Error('invalid submission row part counts');
  }
  const lines = [`REPLY ${id} SUBMISSION_ROWS rows=${part.rowCount()} total=${part.totalResults()} offset=${part.offset()}`];
  let previous = -1;
  for (let index = 0; index < part.incompleteLength(); index += 1) {
    const entry = member(part.incomplete(index));
    const result = member(entry.result());
    const message = bytesOf((encoding) => entry.message(encoding));
    const retryAfter = entry.retryAfterNanos();
    const causes = ['ack_timed_out', 'rejected', 'interrupted', 'throttled', 'not_taken'];
    const emptyMessageRequired = result === wire.SubmissionRowResult.Interrupted
      || result === wire.SubmissionRowResult.Throttled
      || result === wire.SubmissionRowResult.NotTaken;
    const isThrottled = result === wire.SubmissionRowResult.Throttled;
    if (entry.row() <= previous || entry.row() >= part.rowCount() || causes[result] === undefined
        || message.length > 256 || (emptyMessageRequired && message.length !== 0)
        || (isThrottled ? (retryAfter === null || retryAfter < 0n) : retryAfter !== null)) {
      throw new Error('invalid submission row entry');
    }
    previous = entry.row();
    if (retryAfter !== null) {
      lines.push(`ROW ${entry.row()} ${causes[result]} retry_after_nanos=${retryAfter} message=${text(message)}`);
    } else {
      lines.push(`ROW ${entry.row()} ${causes[result]} message=${text(message)}`);
    }
  }
  return lines;
}

function serverLines(frame: Uint8Array, schema: OpenedSchema): string[] {
  const message = wire.ServerMessage.getRootAsServerMessage(frameBuffer(frame, 'NXEL'));
  switch (message.bodyType()) {
    case wire.ServerBody.SessionOpened: {
      const opened = member(message.body(new wire.SessionOpened()) as wire.SessionOpened | null);
      const validity = opened.commandRetryValidityNanos() ?? 'absent';
      return [
        `EVENT SESSION_OPENED frame=${opened.frameBytes()} transfer=${opened.transferBytes()} depth=${opened.nestingDepth()} entries=${opened.collectionEntries()} string=${opened.stringBytes()} credential_revision=${member(opened.credentialRevision())} snapshot_interval_nanos=${opened.snapshotIntervalNanos()} command_retry_validity_nanos=${validity} web_console_request_timeout_nanos=${opened.webConsoleRequestTimeoutNanos()} web_console_connect_timeout_nanos=${opened.webConsoleConnectTimeoutNanos()} web_console_retry_backoff_nanos=${opened.webConsoleRetryBackoffNanos()} web_console_retry_max_backoff_nanos=${opened.webConsoleRetryMaxBackoffNanos()} web_console_restoration_backoff_nanos=${opened.webConsoleRestorationBackoffNanos()} web_console_restore_frame_capacity=${opened.webConsoleRestoreFrameCapacity()}`,
      ];
    }
    case wire.ServerBody.SessionEnding: {
      const ending = member(message.body(new wire.SessionEnding()) as wire.SessionEnding | null);
      if (ending.reasonType() !== wire.SessionEndReason.AuthenticationRevoked) {
        throw new Error('the corpus session must end with revoked authentication');
      }
      member(ending.reason(new wire.AuthenticationRevoked()));
      return ['EVENT SESSION_ENDING reason=AuthenticationRevoked'];
    }
    case wire.ServerBody.Reply: {
      const reply = member(message.body(new wire.Reply()) as wire.Reply | null);
      const id = reply.requestId();
      switch (reply.bodyType()) {
        case wire.ReplyBody.CommandOutcome:
          return commandLines(`REPLY ${id} COMMAND`, member(reply.body(new wire.CommandOutcome()) as wire.CommandOutcome | null));
        case wire.ReplyBody.WasmStateRecord:
          return wasmStateRecordLines(id, member(reply.body(new wire.WasmStateRecord()) as wire.WasmStateRecord | null));
        case wire.ReplyBody.DescribeRecord:
          return describeRecordLines(id, member(reply.body(new wire.DescribeRecord()) as wire.DescribeRecord | null));
        case wire.ReplyBody.RequestRejected: {
          const rejected = member(reply.body(new wire.RequestRejected()) as wire.RequestRejected | null);
          return [
            `REPLY ${id} REJECTED ${wire.RequestRejection[member(rejected.rejection())]} field=${rejected.field() ?? 'none'} message=${text(bytesOf((encoding) => rejected.message(encoding)))}`,
          ];
        }
        case wire.ReplyBody.SubscribeOutcome: {
          const outcome = member(reply.body(new wire.SubscribeOutcome()) as wire.SubscribeOutcome | null);
          if (outcome.dispositionType() === wire.SubscribeDisposition.SubscriptionRefused) {
            const refused = member(
              outcome.disposition(new wire.SubscriptionRefused()) as wire.SubscriptionRefused | null,
            );
            const lines = [
              `REPLY ${id} SUBSCRIBE_REFUSED refusal=${wire.SubscriptionRefusal[member(refused.refusal())]} recovery=${wire.RefusalRecovery[member(refused.recovery())]} message=${text(bytesOf((encoding) => outcome.message(encoding)))}`,
            ];
            for (let index = 0; index < outcome.diagnosticsLength(); index += 1) {
              lines.push(diagnosticLine(member(outcome.diagnostics(index))));
            }
            return lines;
          }
          const read = openedSchema(reply);
          const handle = member(read.opened.subscription());
          return [
            `REPLY ${id} SUBSCRIBED name=${handle.name()} generation=${handle.generation()} domain=${read.opened.domain()} relay=${read.opened.relay()} type=${wire.SubscriptionType[member(read.opened.subscriptionType())]}`,
            ...read.lines,
          ];
        }
        case wire.ReplyBody.SuggestOutcome: {
          const outcome = member(reply.body(new wire.SuggestOutcome()) as wire.SuggestOutcome | null);
          const lines = [
            `REPLY ${id} SUGGEST status=${wire.SuggestionStatus[member(outcome.status())]} continuation=${outcome.continuation() ?? 'none'}`,
          ];
          for (let index = 0; index < outcome.suggestionsLength(); index += 1) {
            const suggestion = member(outcome.suggestions(index));
            const edit = member(suggestion.edit());
            lines.push(
              `SUGGESTION kind=${wire.SuggestionKind[member(suggestion.kind())]} value=${text(bytesOf((encoding) => suggestion.value(encoding)))} edit=${edit.start()}..${edit.end()} replacement=${text(bytesOf((encoding) => edit.replacement(encoding)))}`,
            );
          }
          return lines;
        }
        case wire.ReplyBody.ChoiceOutcome: {
          const outcome = member(reply.body(new wire.ChoiceOutcome()) as wire.ChoiceOutcome | null);
          const lines = [
            `REPLY ${id} CHOICE status=${wire.ChoiceStatus[member(outcome.status())]} cursor=${outcome.pageCursor() ?? 'none'}`,
          ];
          for (let index = 0; index < outcome.choicesLength(); index += 1) {
            const choice = member(outcome.choices(index));
            const presentation = member(choice.presentation());
            lines.push(
              `CHOICE value=${choiceValue(choice)} label=${text(bytesOf((encoding) => presentation.label(encoding)))} detail=${optionalText((encoding) => presentation.detail(encoding))} group=${optionalText((encoding) => presentation.group(encoding))}`,
            );
          }
          return lines;
        }
        case wire.ReplyBody.DomainClockAttachOutcome: {
          const outcome = member(
            reply.body(new wire.DomainClockAttachOutcome()) as wire.DomainClockAttachOutcome | null,
          );
          const message = text(bytesOf((encoding) => outcome.message(encoding)));
          switch (outcome.dispositionType()) {
            case wire.DomainClockAttachDisposition.DomainClockAttached: {
              const attached = member(
                outcome.disposition(new wire.DomainClockAttached()) as wire.DomainClockAttached | null,
              );
              return [
                `REPLY ${id} DOMAIN_CLOCK_ATTACH attached domain=${attached.domain()} message=${message}`,
                clockLine(member(attached.clock())),
              ];
            }
            case wire.DomainClockAttachDisposition.DomainClockAlreadyAttached: {
              const already = member(
                outcome.disposition(new wire.DomainClockAlreadyAttached()) as wire.DomainClockAlreadyAttached | null,
              );
              return [`REPLY ${id} DOMAIN_CLOCK_ATTACH already_attached domain=${already.domain()} message=${message}`];
            }
            case wire.DomainClockAttachDisposition.DomainNotFound: {
              const notFound = member(outcome.disposition(new wire.DomainNotFound()) as wire.DomainNotFound | null);
              return [`REPLY ${id} DOMAIN_CLOCK_ATTACH domain_not_found domain=${notFound.domain()} message=${message}`];
            }
            case wire.DomainClockAttachDisposition.DomainClockAttachRefused: {
              const refused = member(
                outcome.disposition(new wire.DomainClockAttachRefused()) as wire.DomainClockAttachRefused | null,
              );
              return [
                `REPLY ${id} DOMAIN_CLOCK_ATTACH refused refusal=${wire.DomainClockAttachRefusal[member(refused.refusal())]} message=${message}`,
              ];
            }
            default:
              throw new Error(`undeclared attach disposition ${outcome.dispositionType()}`);
          }
        }
        case wire.ReplyBody.DomainClockDetachOutcome: {
          const outcome = member(
            reply.body(new wire.DomainClockDetachOutcome()) as wire.DomainClockDetachOutcome | null,
          );
          const message = text(bytesOf((encoding) => outcome.message(encoding)));
          switch (outcome.dispositionType()) {
            case wire.DomainClockDetachDisposition.DomainClockDetached: {
              const detached = member(
                outcome.disposition(new wire.DomainClockDetached()) as wire.DomainClockDetached | null,
              );
              return [`REPLY ${id} DOMAIN_CLOCK_DETACH detached domain=${detached.domain()} message=${message}`];
            }
            case wire.DomainClockDetachDisposition.DomainClockNotAttached: {
              const notAttached = member(
                outcome.disposition(new wire.DomainClockNotAttached()) as wire.DomainClockNotAttached | null,
              );
              return [`REPLY ${id} DOMAIN_CLOCK_DETACH not_attached domain=${notAttached.domain()} message=${message}`];
            }
            default:
              throw new Error(`the corpus holds no ${outcome.dispositionType()} detach disposition`);
          }
        }
        case wire.ReplyBody.OpenIngestorOutcome: {
          const outcome = member(reply.body(new wire.OpenIngestorOutcome()) as wire.OpenIngestorOutcome | null);
          const message = text(bytesOf((encoding) => outcome.message(encoding)));
          switch (outcome.dispositionType()) {
            case wire.OpenIngestorDisposition.ProducerOpened:
              return producerLines(
                id,
                member(outcome.disposition(new wire.ProducerOpened()) as wire.ProducerOpened | null),
                message,
              );
            case wire.OpenIngestorDisposition.ProducerRefused: {
              const refused = member(outcome.disposition(new wire.ProducerRefused()) as wire.ProducerRefused | null);
              return [
                `REPLY ${id} INGESTOR_REFUSED refusal=${wire.ProducerRefusal[member(refused.refusal())]} recovery=${wire.RefusalRecovery[member(refused.recovery())]} message=${message}`,
              ];
            }
            default:
              throw new Error(`undeclared open disposition ${outcome.dispositionType()}`);
          }
        }
        case wire.ReplyBody.ProducerCreditOutcome: {
          const outcome = member(reply.body(new wire.ProducerCreditOutcome()) as wire.ProducerCreditOutcome | null);
          const message = text(bytesOf((encoding) => outcome.message(encoding)));
          switch (outcome.dispositionType()) {
            case wire.ProducerCreditDisposition.ProducerCreditGranted:
              return [`REPLY ${id} PRODUCER_CREDIT granted message=${message}`];
            case wire.ProducerCreditDisposition.ProducerCreditNotGranted: {
              const notGranted = member(
                outcome.disposition(new wire.ProducerCreditNotGranted()) as wire.ProducerCreditNotGranted | null,
              );
              return [
                `REPLY ${id} PRODUCER_CREDIT not_granted refusal=${wire.ProducerCreditRefusal[member(notGranted.refusal())]} message=${message}`,
              ];
            }
            default:
              throw new Error(`undeclared credit disposition ${outcome.dispositionType()}`);
          }
        }
        case wire.ReplyBody.SubmissionOutcome:
          return [
            submissionLine(id, member(reply.body(new wire.SubmissionOutcome()) as wire.SubmissionOutcome | null)),
          ];
        case wire.ReplyBody.SubmissionRowsPart:
          return submissionRowsLines(id, member(reply.body(new wire.SubmissionRowsPart()) as wire.SubmissionRowsPart | null));
        case wire.ReplyBody.CloseIngestorOutcome: {
          const outcome = member(reply.body(new wire.CloseIngestorOutcome()) as wire.CloseIngestorOutcome | null);
          const message = text(bytesOf((encoding) => outcome.message(encoding)));
          switch (outcome.dispositionType()) {
            case wire.CloseIngestorDisposition.ProducerClosed:
              return [`REPLY ${id} INGESTOR_CLOSE closed message=${message}`];
            case wire.CloseIngestorDisposition.ProducerNotOpen:
              return [`REPLY ${id} INGESTOR_CLOSE not_open message=${message}`];
            default:
              throw new Error(`undeclared close disposition ${outcome.dispositionType()}`);
          }
        }
        case wire.ReplyBody.OpenEmitterOutcome: {
          const outcome = member(reply.body(new wire.OpenEmitterOutcome()) as wire.OpenEmitterOutcome | null);
          const message = text(bytesOf((encoding) => outcome.message(encoding)));
          switch (outcome.dispositionType()) {
            case wire.OpenEmitterDisposition.EmitterOpened: {
              const opened = member(outcome.disposition(new wire.EmitterOpened()) as wire.EmitterOpened | null);
              const contract = member(opened.contract()).bytesArray();
              if (contract === null || contract.length !== 32) {
                throw new Error("an opened consumer's contract is not a 32-byte fingerprint");
              }
              const window = opened.windowType() === wire.ConsumerWindow.ParallelConsumerWindow
                ? `parallel:${member(opened.window(new wire.ParallelConsumerWindow()) as wire.ParallelConsumerWindow | null).max()}`
                : 'sequential';
              const lines = [`REPLY ${id} EMITTER_OPENED domain=${opened.domain()} emitter=${opened.emitter()} generation=${opened.generation()} contract=${hex(contract)} window=${window} ack_timeout=${opened.ackTimeoutNanos()} retry=${opened.retryBackoffNanos()}/${opened.retryMaxBackoffNanos()} granted=${opened.grantedBatches()}/${opened.grantedBytes()} max_batch=${opened.maxBatchBytes()}/${opened.maxBatchRows()} message=${message}`];
              for (let index = 0; index < opened.fieldsLength(); index += 1) {
                lines.push(fieldLine('FIELD', readField(member(opened.fields(index)))));
              }
              return lines;
            }
            case wire.OpenEmitterDisposition.EmitterRefused: {
              const refused = member(outcome.disposition(new wire.EmitterRefused()) as wire.EmitterRefused | null);
              return [`REPLY ${id} EMITTER_REFUSED refusal=${wire.EmitterOpenRefusal[member(refused.refusal())]} recovery=${wire.RefusalRecovery[member(refused.recovery())]} message=${message}`];
            }
            default:
              throw new Error(`undeclared emitter open disposition ${outcome.dispositionType()}`);
          }
        }
        case wire.ReplyBody.ReadEmitterBatchOutcome: {
          const outcome = member(reply.body(new wire.ReadEmitterBatchOutcome()) as wire.ReadEmitterBatchOutcome | null);
          switch (outcome.dispositionType()) {
            case wire.ReadEmitterDisposition.EmitterBatchReceived: {
              const batch = member(outcome.disposition(new wire.EmitterBatchReceived()) as wire.EmitterBatchReceived | null);
              const branch = batch.branchFingerprintArray();
              return [`REPLY ${id} EMITTER_BATCH identity=${hex(member(batch.identityArray()))} reference=${hex(member(batch.referenceArray()))} source=${batch.sourceRelay()} branch=${branch === null ? 'none' : hex(branch)} body=${hex(member(batch.batchArray()))} members=${batch.members()} now=${batch.executionNowUnixNanos()}`];
            }
            case wire.ReadEmitterDisposition.EmitterConsumerEnded:
              return [`REPLY ${id} EMITTER_ENDED message=${text(bytesOf((encoding) => outcome.message(encoding)))}`];
            default:
              throw new Error(`undeclared emitter read disposition ${outcome.dispositionType()}`);
          }
        }
        case wire.ReplyBody.SettleEmitterBatchOutcome: {
          const outcome = member(reply.body(new wire.SettleEmitterBatchOutcome()) as wire.SettleEmitterBatchOutcome | null);
          return [`REPLY ${id} EMITTER_SETTLED disposition=${wire.EmitterSettlement[member(outcome.disposition())]} message=${text(bytesOf((encoding) => outcome.message(encoding)))}`];
        }
        case wire.ReplyBody.CloseEmitterOutcome: {
          const outcome = member(reply.body(new wire.CloseEmitterOutcome()) as wire.CloseEmitterOutcome | null);
          return [`REPLY ${id} EMITTER_CLOSE disposition=${wire.EmitterCloseDisposition[member(outcome.disposition())]} message=${text(bytesOf((encoding) => outcome.message(encoding)))}`];
        }
        case wire.ReplyBody.RequestProgress:
          return requestProgressLines(id, member(reply.body(new wire.RequestProgress()) as wire.RequestProgress | null));
        default:
          throw new Error(`the corpus holds no ${wire.ReplyBody[reply.bodyType()]} reply`);
      }
    }
    case wire.ServerBody.SubscriptionRows: {
      const rows = member(message.body(new wire.SubscriptionRows()) as wire.SubscriptionRows | null);
      const handle = member(rows.subscription());
      const batch = member(rows.batch());
      const branchKey = batch.branchKey();
      const key =
        branchKey === null
          ? ''
          : renderCells(branchKey.cellsLength(), (index, obj) => branchKey.cells(index, obj), schema.keys);
      const lines = [`EVENT ROWS name=${handle.name()} generation=${handle.generation()}`];
      for (let index = 0; index < batch.rowsLength(); index += 1) {
        const row = member(batch.rows(index));
        lines.push(`ROW [${key}] ${renderCells(row.cellsLength(), (cell, obj) => row.cells(cell, obj), schema.fields)}`);
      }
      return lines;
    }
    case wire.ServerBody.SubscriptionEnded: {
      const ended = member(message.body(new wire.SubscriptionEnded()) as wire.SubscriptionEnded | null);
      const handle = member(ended.subscription());
      return [
        `EVENT ENDED name=${handle.name()} generation=${handle.generation()} reason=${wire.SubscriptionEndReason[member(ended.reason())]} message=${text(bytesOf((encoding) => ended.message(encoding)))}`,
      ];
    }
    case wire.ServerBody.DomainClockObserved: {
      const observed = member(message.body(new wire.DomainClockObserved()) as wire.DomainClockObserved | null);
      return [`EVENT DOMAIN_CLOCK domain=${observed.domain()}`, clockLine(member(observed.clock()))];
    }
    case wire.ServerBody.DomainClockTicked: {
      const ticked = member(message.body(new wire.DomainClockTicked()) as wire.DomainClockTicked | null);
      return [`EVENT DOMAIN_CLOCK_TICK domain=${ticked.domain()} generation=${ticked.generation()} id=${ticked.tickId()} boundary=${ticked.logicalBoundaryUnixNanos()} authority_utc=${ticked.authorityUtcUnixNanos()} serving_logical=${ticked.servingLogicalUnixNanos()}`];
    }
    case wire.ServerBody.DomainClockAttachmentEnded: {
      const ended = member(
        message.body(new wire.DomainClockAttachmentEnded()) as wire.DomainClockAttachmentEnded | null,
      );
      return [
        `EVENT DOMAIN_CLOCK_ENDED domain=${ended.domain()} reason=${wire.DomainClockAttachmentEndReason[member(ended.reason())]}`,
      ];
    }
    case wire.ServerBody.ProducerAdmissionChanged: {
      const changed = member(
        message.body(new wire.ProducerAdmissionChanged()) as wire.ProducerAdmissionChanged | null,
      );
      return [
        `EVENT PRODUCER_ADMISSION producer=${changed.producer()} admission=${wire.ProducerAdmission[member(changed.admission())]}`,
      ];
    }
    case wire.ServerBody.ProducerEnded: {
      const ended = member(message.body(new wire.ProducerEnded()) as wire.ProducerEnded | null);
      return [
        `EVENT PRODUCER_ENDED producer=${ended.producer()} reason=${wire.ProducerEndReason[member(ended.reason())]} message=${text(bytesOf((encoding) => ended.message(encoding)))}`,
      ];
    }
    case wire.ServerBody.RefusedOpenAvailable: {
      const available = member(
        message.body(new wire.RefusedOpenAvailable()) as wire.RefusedOpenAvailable | null,
      );
      if (available.requestId() === 0n) {
        throw new Error('an available refused open names request zero');
      }
      return [
        `EVENT REFUSED_OPEN_AVAILABLE kind=${wire.RefusedOpenKind[member(available.kind())]} request=${available.requestId()}`,
      ];
    }
    case wire.ServerBody.LeaderWriteReady: {
      member(message.body(new wire.LeaderWriteReady()) as wire.LeaderWriteReady | null);
      return ['EVENT LEADER_WRITE_READY'];
    }
    case wire.ServerBody.ServerNotice: {
      const notice = member(message.body(new wire.ServerNotice()) as wire.ServerNotice | null);
      const noticeError = notice.error();
      let reported = '';
      if (noticeError !== null) {
        const node = member(noticeError.node());
        reported = ` error=${wire.ErrorClass[member(noticeError.class_())]} node=${wire.ModelKind[member(node.kind())]}/${node.name()}`;
      }
      return [
        `EVENT NOTICE level=${wire.NoticeLevel[member(notice.level())]} kind=${wire.NoticeKind[member(notice.kind())]} message=${text(bytesOf((encoding) => notice.message(encoding)))}${reported}`,
      ];
    }
    default:
      throw new Error(`the corpus holds no ${wire.ServerBody[message.bodyType()]} message`);
  }
}

function clientLines(frame: Uint8Array): string[] {
  const message = wire.ClientMessage.getRootAsClientMessage(frameBuffer(frame, 'NXCM'));
  const lines = clientRequestLines(message);
  const progress = message.progressIntervalMs();
  if (progress !== null) {
    lines.push(`REQUEST ${message.requestId()} PROGRESS_INTERVAL ms=${progress}`);
  }
  return lines;
}

function clientRequestLines(message: wire.ClientMessage): string[] {
  const id = message.requestId();
  switch (message.requestType()) {
    case wire.ClientRequest.CommandRequest: {
      const command = member(message.request(new wire.CommandRequest()) as wire.CommandRequest | null);
      const position = command.expectedTransactionPosition();
      const expected = command.expectedPreview();
      let preview = 'none';
      if (expected !== null) {
        const basis = member(expected.planningBasis()).bytesArray();
        if (basis === null || basis.length !== 32) {
          throw new Error("a preview's planning basis is not a 32-byte fingerprint");
        }
        preview = `${expected.transactionId()}/${expected.position()}/${hex(basis)}`;
      }
      return [
        `REQUEST ${id} COMMAND query=${text(bytesOf((encoding) => command.query(encoding)))} domain=${command.domain() ?? 'none'} reference=${command.executionReference()} expected_position=${position ?? 'none'} expected_preview=${preview}`,
      ];
    }
    case wire.ClientRequest.SubscribeRequest: {
      const subscribe = member(message.request(new wire.SubscribeRequest()) as wire.SubscribeRequest | null);
      const lines = [
        `REQUEST ${id} SUBSCRIBE domain=${subscribe.domain()} statement=${text(bytesOf((encoding) => subscribe.statement(encoding)))} type=${wire.SubscriptionType[member(subscribe.subscriptionType())]}`,
      ];
      const expected = subscribe.expectedSchema();
      if (expected !== null) {
        lines.push('EXPECTED_SCHEMA', ...rowSchema(expected).lines);
      }
      return lines;
    }
    case wire.ClientRequest.SuggestRequest: {
      const suggest = member(message.request(new wire.SuggestRequest()) as wire.SuggestRequest | null);
      return [
        `REQUEST ${id} SUGGEST input=${text(bytesOf((encoding) => suggest.input(encoding)))} cursor=${suggest.cursor()} domain=${suggest.domain() ?? 'none'} page_size=${suggest.pageSize()} continuation=${suggest.continuation() ?? 'none'}`,
      ];
    }
    case wire.ClientRequest.ChoiceLookupRequest: {
      const lookup = member(
        message.request(new wire.ChoiceLookupRequest()) as wire.ChoiceLookupRequest | null,
      );
      const dependencies: string[] = [];
      for (let index = 0; index < lookup.dependenciesLength(); index += 1) {
        dependencies.push(choiceValue(member(lookup.dependencies(index))));
      }
      return [
        `REQUEST ${id} CHOICE target=${wire.ChoiceTarget[member(lookup.target())]} dependencies=[${dependencies.join(',')}] search=${text(bytesOf((encoding) => lookup.search(encoding)))} page_size=${lookup.pageSize()} cursor=${lookup.pageCursor() ?? 'none'}`,
      ];
    }
    case wire.ClientRequest.CancelRequest: {
      const cancel = member(message.request(new wire.CancelRequest()) as wire.CancelRequest | null);
      return [`REQUEST ${id} CANCEL target=${cancel.targetRequestId()}`];
    }
    case wire.ClientRequest.AttachDomainClockRequest: {
      const attach = member(
        message.request(new wire.AttachDomainClockRequest()) as wire.AttachDomainClockRequest | null,
      );
      return [`REQUEST ${id} ATTACH_DOMAIN_CLOCK domain=${attach.domain()}`];
    }
    case wire.ClientRequest.DetachDomainClockRequest: {
      const detach = member(
        message.request(new wire.DetachDomainClockRequest()) as wire.DetachDomainClockRequest | null,
      );
      return [`REQUEST ${id} DETACH_DOMAIN_CLOCK domain=${detach.domain()}`];
    }
    case wire.ClientRequest.OpenIngestorRequest: {
      const open = member(message.request(new wire.OpenIngestorRequest()) as wire.OpenIngestorRequest | null);
      const lines = [
        `REQUEST ${id} OPEN_INGESTOR domain=${open.domain()} ingestor=${open.ingestor()} batches=${open.maxOutstandingBatches()} bytes=${open.maxOutstandingBytes()}`,
      ];
      for (let index = 0; index < open.expectedFieldsLength(); index += 1) {
        lines.push(fieldLine('FIELD', readField(member(open.expectedFields(index)))));
      }
      return lines;
    }
    case wire.ClientRequest.ProducerCreditRequest: {
      const credit = member(message.request(new wire.ProducerCreditRequest()) as wire.ProducerCreditRequest | null);
      return [`REQUEST ${id} PRODUCER_CREDIT producer=${credit.producer()} bytes=${credit.bytes()}`];
    }
    case wire.ClientRequest.SubmitBatchRequest: {
      const submit = member(message.request(new wire.SubmitBatchRequest()) as wire.SubmitBatchRequest | null);
      return [`REQUEST ${id} SUBMIT_BATCH producer=${submit.producer()} credit=${submit.credit()} batch=${hex(member(submit.batchArray()))}`];
    }
    case wire.ClientRequest.CloseIngestorRequest: {
      const close = member(message.request(new wire.CloseIngestorRequest()) as wire.CloseIngestorRequest | null);
      return [`REQUEST ${id} CLOSE_INGESTOR producer=${close.producer()}`];
    }
    case wire.ClientRequest.OpenEmitterRequest: {
      const open = member(message.request(new wire.OpenEmitterRequest()) as wire.OpenEmitterRequest | null);
      const lines = [`REQUEST ${id} OPEN_EMITTER domain=${open.domain()} emitter=${open.emitter()} batches=${open.maxOutstandingBatches()} bytes=${open.maxOutstandingBytes()}`];
      for (let index = 0; index < open.expectedFieldsLength(); index += 1) {
        lines.push(fieldLine('FIELD', readField(member(open.expectedFields(index)))));
      }
      return lines;
    }
    case wire.ClientRequest.ReadEmitterBatchRequest: {
      const read = member(message.request(new wire.ReadEmitterBatchRequest()) as wire.ReadEmitterBatchRequest | null);
      return [`REQUEST ${id} READ_EMITTER_BATCH consumer=${read.consumer()}`];
    }
    case wire.ClientRequest.SettleEmitterBatchRequest: {
      const settle = member(message.request(new wire.SettleEmitterBatchRequest()) as wire.SettleEmitterBatchRequest | null);
      const selected = member(settle.decision());
      const decision = selected === wire.EmitterBatchDecision.Retry ? 'retry'
        : selected === wire.EmitterBatchDecision.Reject ? `reject:${text(bytesOf((encoding) => settle.reason(encoding)))}`
          : 'ack';
      return [`REQUEST ${id} SETTLE_EMITTER_BATCH consumer=${settle.consumer()} reference=${hex(member(settle.referenceArray()))} decision=${decision}`];
    }
    case wire.ClientRequest.CloseEmitterRequest: {
      const close = member(message.request(new wire.CloseEmitterRequest()) as wire.CloseEmitterRequest | null);
      return [`REQUEST ${id} CLOSE_EMITTER consumer=${close.consumer()}`];
    }
    default:
      throw new Error(`the corpus holds no ${wire.ClientRequest[message.requestType()]} request`);
  }
}

/** Decodes every frame of the checked-in corpus and prints its report. */
function corpus(directory: string): void {
  const files = readdirSync(directory)
    .filter((file) =>
      ['.nxcm', '.nxsm', '.nxbq', '.nxbd', '.nxrm', '.nxrr', '.nxum', '.nxur'].some((extension) => file.endsWith(extension)),
    )
    .sort();
  const opened = new Uint8Array(readFileSync(join(directory, 'server_subscription_opened.nxsm')));
  const openedMessage = wire.ServerMessage.getRootAsServerMessage(frameBuffer(opened, 'NXEL'));
  const schema = openedSchema(member(openedMessage.body(new wire.Reply()) as wire.Reply | null));
  for (const file of files) {
    const frame = new Uint8Array(readFileSync(join(directory, file)));
    let lines: string[];
    if (file.endsWith('.nxcm')) {
      lines = clientLines(frame);
    } else if (file.endsWith('.nxbq')) {
      lines = downloadRequestLines(frame);
    } else if (file.endsWith('.nxbd')) {
      lines = downloadLines(frame);
    } else if (file.endsWith('.nxrm')) {
      lines = restoreLines(frame);
    } else if (file.endsWith('.nxrr')) {
      lines = restoreReplyLines(frame);
    } else if (file.endsWith('.nxum')) {
      lines = uploadLines(frame);
    } else if (file.endsWith('.nxur')) {
      lines = uploadReplyLines(frame);
    } else {
      lines = serverLines(frame, schema);
    }
    report(`FRAME ${file}`);
    lines.forEach(report);
  }
}

const run = corpusMode ? Promise.resolve().then(() => corpus(process.argv[3] ?? '')) : main();

run.then(
  () => {
    clearTimeout(deadline);
    if (corpusMode) {
      process.exitCode = 0;
      return;
    }
    process.stdout.write('', () => process.exit(0));
  },
  (error: unknown) => {
    process.stderr.write(`probe failed: ${error instanceof Error ? error.stack : String(error)}\n`);
    process.exit(1);
  },
);

/** An optional scalar, or `none` when the frame omits it. */
const optionalNumber = (value: bigint | number | null): string => (value === null ? 'none' : `${value}`);

/** A branch fingerprint, which must be exactly 32 bytes. */
function branchFingerprint(fingerprint: wire.Fingerprint | null): string {
  const bytes = member(member(fingerprint).bytesArray());
  if (bytes.length !== 32) throw new Error('a branch is not a 32-byte fingerprint');
  return hex(bytes);
}

function statePlacement(
  unit:
    | wire.StateInspectionUnit
    | wire.WasmStateBranchRecord
    | wire.DescribeUnitRecord
    | wire.DescribeParametrizerUnit
    | wire.PartitionStateChange
    | wire.FailedBranchChange
    | wire.PartitionSync
    | wire.UnderReplicatedUnit,
): string {
  let placement = 'single';
  switch (unit.unitType()) {
    case wire.PlacementUnit.SingleUnit: break;
    case wire.PlacementUnit.PartitionUnit: {
      const value = member(unit.unit(new wire.PartitionUnit()) as wire.PartitionUnit | null);
      placement = `partition:${value.partition()}`; break;
    }
    case wire.PlacementUnit.InstanceUnit: {
      const value = member(unit.unit(new wire.InstanceUnit()) as wire.InstanceUnit | null);
      placement = `instance:${value.instance()}`; break;
    }
    default: throw new Error('unknown inspection placement');
  }
  return placement;
}

function stateUnitLines(unit: wire.StateInspectionUnit): string[] {
  const lines = [`STATE_PLACEMENT ${statePlacement(unit)}`];
  const origin = member(unit.origin());
  const counts = member(unit.counts());
  const replicas: string[] = [];
  for (let r = 0; r < unit.replicasLength(); r += 1) replicas.push(member(unit.replicas(r)));
  lines.push(`STATE_UNIT owner=${unit.owner()} replicas=${replicas.join(',')} node=${origin.node()} incarnation=${origin.incarnation()} fingerprint=${hex(member(origin.fingerprintArray()))} generation=${origin.generation()} revision=${origin.revision()} stage=${wire.StateInspectionStage[member(origin.stage())]} branches=${counts.branches()} rows=${counts.rows()} bytes=${counts.bytes()}`);
  return lines;
}

function wasmStateRecordLines(id: bigint, record: wire.WasmStateRecord): string[] {
  switch (record.bodyType()) {
    case wire.WasmStateRecordBody.WasmStateReadStarted: {
      const start = member(record.body(new wire.WasmStateReadStarted()) as wire.WasmStateReadStarted | null);
      const entity = member(start.entity());
      const node = member(entity.node());
      const binding = member(start.binding());
      return [
        `REPLY ${id} WASM_STATE_STARTED statement=${start.statement()} format=${wire.WasmInspectionFormat[member(start.format())]} units=${start.unitCount()}`,
        `STATE domain=${entity.domain()} kind=${wire.ModelKind[member(node.kind())]} name=${node.name()}`,
        `STATE_WASM_BINDING resource=${binding.resource()} version=${binding.version()} file=${binding.file()}`,
      ];
    }
    case wire.WasmStateRecordBody.WasmStateUnitRecord: {
      const value = member(record.body(new wire.WasmStateUnitRecord()) as wire.WasmStateUnitRecord | null);
      return [
        `REPLY ${id} WASM_STATE_UNIT`,
        ...stateUnitLines(member(value.unit())),
        ...wasmUnitLines(member(value.state())),
      ];
    }
    case wire.WasmStateRecordBody.WasmStateBranchRecord: {
      const branch = member(record.body(new wire.WasmStateBranchRecord()) as wire.WasmStateBranchRecord | null);
      return [
        `REPLY ${id} WASM_STATE_BRANCH placement=${statePlacement(branch)} continuation=${branch.continuation()}`,
        ...wasmBranchLines(member(branch.entry())),
      ];
    }
    case wire.WasmStateRecordBody.WasmStateReadCompleted: {
      const value = member(record.body(new wire.WasmStateReadCompleted()) as wire.WasmStateReadCompleted | null);
      const counts = member(value.counts());
      return [`REPLY ${id} WASM_STATE_COMPLETED branches=${counts.branches()} rows=${counts.rows()} bytes=${counts.bytes()} continuation=${value.continuation() ?? 'none'}`];
    }
    default: throw new Error(`unknown WASM state record ${record.bodyType()}`);
  }
}

/** A `DESCRIBE_LINE` for each line a reader prints for one part of a `DESCRIBE`, as UTF-8 bytes. */
function describeLines(
  length: number,
  line: (index: number, encoding: flatbuffers.Encoding) => string | Uint8Array | null,
): string[] {
  const lines: string[] = [];
  for (let l = 0; l < length; l += 1) lines.push(`DESCRIBE_LINE ${text(bytesOf((encoding) => line(l, encoding)))}`);
  return lines;
}

/** The typed reason a refused part of a description carries. */
function describeRefusal(refused: wire.StateInspectionRefused | null): string {
  return wire.StateInspectionRejection[member(member(refused).reason())];
}

/**
 * One part of a streamed `DESCRIBE` under the request it answers: its kind, the typed facts it
 * carries, then each line a reader prints for it. The request's terminal outcome follows the last
 * part as an ordinary command outcome.
 */
function describeRecordLines(id: bigint, record: wire.DescribeRecord): string[] {
  switch (record.bodyType()) {
    case wire.DescribeRecordBody.DescribeStarted: {
      const start = member(record.body(new wire.DescribeStarted()) as wire.DescribeStarted | null);
      const entity = member(start.entity());
      const node = member(entity.node());
      return [
        `REPLY ${id} DESCRIBE_STARTED statement=${start.statement()} units=${start.unitCount()}`,
        `STATE domain=${entity.domain()} kind=${wire.ModelKind[member(node.kind())]} name=${node.name()}`,
        ...describeLines(start.linesLength(), (index, encoding) => start.lines(index, encoding)),
      ];
    }
    case wire.DescribeRecordBody.DescribeUnitRecord: {
      const unit = member(record.body(new wire.DescribeUnitRecord()) as wire.DescribeUnitRecord | null);
      const lines = [`REPLY ${id} DESCRIBE_UNIT placement=${statePlacement(unit)} owner=${unit.owner() ?? 'none'}`];
      switch (unit.resultType()) {
        case wire.DescribeUnitResult.StateInspectionCounts: {
          const counts = member(unit.result(new wire.StateInspectionCounts()) as wire.StateInspectionCounts | null);
          const memory = counts.residentMemory();
          const resident = memory === null ? 'none' : `private:${memory.privateBytes()},shared_input:${memory.sharedInputBytes()}`;
          lines.push(`DESCRIBE_COUNTS branches=${counts.branches()} rows=${counts.rows()} bytes=${counts.bytes()} resident_memory=${resident}`);
          break;
        }
        case wire.DescribeUnitResult.InferencerUnitFacts: {
          const facts = member(unit.result(new wire.InferencerUnitFacts()) as wire.InferencerUnitFacts | null);
          lines.push(`DESCRIBE_INFERENCER branches=${facts.branches()} state_bytes=${facts.stateBytes()} sessions=${facts.sessions()} session_bytes=${facts.sessionBytes()} run_bytes=${facts.runBytes()} published_revision=${optionalNumber(facts.publishedRevision())} persisted_revision=${optionalNumber(facts.persistedRevision())}`);
          for (let r = 0; r < facts.replicasLength(); r += 1) {
            const replica = member(facts.replicas(r));
            lines.push(`DESCRIBE_REPLICA node=${replica.node()} replicated_revision=${optionalNumber(replica.replicatedRevision())}`);
          }
          break;
        }
        case wire.DescribeUnitResult.StateInspectionRefused:
          lines.push(`DESCRIBE_REFUSED reason=${describeRefusal(unit.result(new wire.StateInspectionRefused()) as wire.StateInspectionRefused | null)}`);
          break;
        default: throw new Error(`unknown description unit result ${unit.resultType()}`);
      }
      return [...lines, ...describeLines(unit.linesLength(), (index, encoding) => unit.lines(index, encoding))];
    }
    case wire.DescribeRecordBody.DescribeMetricsRecord: {
      const metrics = member(record.body(new wire.DescribeMetricsRecord()) as wire.DescribeMetricsRecord | null);
      return [
        `REPLY ${id} DESCRIBE_METRICS`,
        ...describeLines(metrics.linesLength(), (index, encoding) => metrics.lines(index, encoding)),
      ];
    }
    case wire.DescribeRecordBody.DescribeDetailsRecord: {
      const details = member(record.body(new wire.DescribeDetailsRecord()) as wire.DescribeDetailsRecord | null);
      return [
        `REPLY ${id} DESCRIBE_DETAILS`,
        ...describeLines(details.linesLength(), (index, encoding) => details.lines(index, encoding)),
      ];
    }
    case wire.DescribeRecordBody.DescribeParametrizerOwner: {
      const owner = member(record.body(new wire.DescribeParametrizerOwner()) as wire.DescribeParametrizerOwner | null);
      const lines = [`REPLY ${id} DESCRIBE_PARAMETRIZER_OWNER owner=${owner.owner() ?? 'none'}`];
      for (let u = 0; u < owner.unitsLength(); u += 1) {
        const unit = member(owner.units(u));
        const node = member(unit.node());
        let result: string;
        switch (unit.resultType()) {
          case wire.ParametrizerUnitResult.ParametrizerUnitCounts: {
            const counts = member(unit.result(new wire.ParametrizerUnitCounts()) as wire.ParametrizerUnitCounts | null);
            result = `held=${counts.held()} claiming=${counts.claiming()} waiting=${counts.waiting()} claimed=${counts.claimed()}`;
            break;
          }
          case wire.ParametrizerUnitResult.StateInspectionRefused:
            result = `refused=${describeRefusal(unit.result(new wire.StateInspectionRefused()) as wire.StateInspectionRefused | null)}`;
            break;
          default: throw new Error(`unknown parametrizer unit result ${unit.resultType()}`);
        }
        lines.push(`DESCRIBE_PARAMETRIZER_UNIT kind=${wire.ModelKind[member(node.kind())]} name=${node.name()} placement=${statePlacement(unit)} ${result}`);
      }
      return [...lines, ...describeLines(owner.linesLength(), (index, encoding) => owner.lines(index, encoding))];
    }
    case wire.DescribeRecordBody.DescribeParametrizerTotals: {
      const totals = member(record.body(new wire.DescribeParametrizerTotals()) as wire.DescribeParametrizerTotals | null);
      let result: string;
      switch (totals.resultType()) {
        case wire.ParametrizerTotalsResult.ParametrizerKeyTotals: {
          const keys = member(totals.result(new wire.ParametrizerKeyTotals()) as wire.ParametrizerKeyTotals | null);
          result = `pending=${keys.pending()} claimed=${keys.claimed()}`;
          break;
        }
        case wire.ParametrizerTotalsResult.StateInspectionRefused:
          result = `refused=${describeRefusal(totals.result(new wire.StateInspectionRefused()) as wire.StateInspectionRefused | null)}`;
          break;
        default: throw new Error(`unknown parametrizer totals result ${totals.resultType()}`);
      }
      return [
        `REPLY ${id} DESCRIBE_PARAMETRIZER_TOTALS ${result}`,
        `DESCRIBE_LINE ${text(bytesOf((encoding) => totals.pendingLine(encoding)))}`,
        `DESCRIBE_LINE ${text(bytesOf((encoding) => totals.claimedLine(encoding)))}`,
      ];
    }
    default: throw new Error(`unknown description record ${record.bodyType()}`);
  }
}

/** The replicas of a unit or of a branch's newest save, each with the revision it reported. */
function wasmReplicas(facts: wire.WasmProgressFacts | wire.WasmCheckpointFacts): string {
  const replicas: string[] = [];
  for (let i = 0; i < facts.replicasLength(); i += 1) {
    const replica = member(facts.replicas(i));
    replicas.push(`${replica.node()}:${optionalNumber(replica.replicatedRevision())}`);
  }
  return replicas.join(',');
}

/** One unit's WASM guest-state counts and revisions and its latest reset. */
function wasmUnitLines(state: wire.WasmUnitStateFacts): string[] {
  const checkpoints = member(state.checkpoints());
  const progress = member(state.progress());
  const recoveries = member(state.recoveries());
  const lines = [`STATE_WASM_UNIT default_generation=${state.defaultGeneration()} entries=${state.entries()} total=${checkpoints.total()} empty=${checkpoints.empty()} awaiting_storage=${checkpoints.awaitingStorage()} awaiting_replicas=${checkpoints.awaitingReplicas()} failed=${checkpoints.failed()} published=${optionalNumber(progress.publishedRevision())} persisted=${optionalNumber(progress.persistedRevision())} replicas=${wasmReplicas(progress)} attempted=${recoveries.attempted()} recovered=${recoveries.recovered()} recovery_failed=${recoveries.failed()}`];
  const reset = state.reset();
  if (reset !== null) {
    let scope: string;
    switch (reset.scopeType()) {
      case wire.WasmStateScope.WasmUnparametrizedScope: scope = 'unparametrized'; break;
      case wire.WasmStateScope.WasmBranchScope: {
        const value = member(reset.scope(new wire.WasmBranchScope()) as wire.WasmBranchScope | null);
        scope = `branch:${branchFingerprint(value.branch())}`; break;
      }
      case wire.WasmStateScope.WasmAllBranchesScope: scope = 'all_branches'; break;
      default: throw new Error('unknown WASM reset scope');
    }
    lines.push(`STATE_WASM_RESET request=${reset.request()} scope=${scope} phase=${wire.WasmResetPhase[member(reset.phase())]} reason=${wire.WasmResetReason[member(reset.reason())]} generation=${reset.generation()} readiness=${wire.WasmResetReadiness[member(reset.readiness())]}`);
  }
  return lines;
}

function wasmBranchLines(entry: wire.WasmBranchStateFacts): string[] {
  const lines: string[] = [];
  const fingerprint = entry.branch();
  const branch = fingerprint === null ? 'unparametrized' : branchFingerprint(fingerprint);
  const checkpoint = entry.checkpoint();
  if (checkpoint !== null) {
    lines.push(`STATE_WASM_CHECKPOINT branch=${branch} generation=${checkpoint.generation()} published=${optionalNumber(checkpoint.publishedRevision())} persisted=${optionalNumber(checkpoint.persistedRevision())} replicas=${wasmReplicas(checkpoint)} latest_save_failed=${checkpoint.latestSaveFailed()}`);
  }
  const recovery = entry.recovery();
  if (recovery !== null) {
    lines.push(`STATE_WASM_RECOVERY branch=${branch} generation=${recovery.generation()} rejection=${wire.WasmSavedStateRejection[member(recovery.rejection())]} request=${recovery.request()} outcome=${wire.WasmRecoveryOutcome[member(recovery.outcome())]}`);
  }
  const description = entry.description();
  if (description !== null) {
    if (checkpoint === null) throw new Error('a WASM guest-state description has no checkpoint beside it');
    lines.push(...wasmDescriptionLines(branch, description));
  }
  return lines;
}

/**
 * A guest-state description: its restored generation and revision, then its sections with their
 * fields, which are always sensitive, or its failed render's stage and diagnostic.
 */
function wasmDescriptionLines(branch: string, description: wire.WasmGuestStateDescription): string[] {
  const restored = `STATE_WASM_DESCRIPTION branch=${branch} generation=${description.generation()} revision=${optionalNumber(description.revision())}`;
  switch (description.renderType()) {
    case wire.WasmGuestStateRender.WasmGuestStateSections: {
      const described = member(description.render(new wire.WasmGuestStateSections()) as wire.WasmGuestStateSections | null);
      const lines = [`${restored} outcome=described sections=${described.sectionsLength()}`];
      for (let i = 0; i < described.sectionsLength(); i += 1) {
        const section = member(described.sections(i));
        lines.push(`STATE_WASM_SECTION branch=${branch} name=${section.name()} rows=${section.rows()} fields=${section.fieldsLength()}`);
        for (let j = 0; j < section.fieldsLength(); j += 1) {
          const field = readField(member(section.fields(j)));
          if (!field.sensitive) throw new Error(`guest section ${section.name()} field ${field.name} is not sensitive`);
          lines.push(fieldLine('STATE_WASM_FIELD', field));
        }
      }
      return lines;
    }
    case wire.WasmGuestStateRender.WasmGuestStateRenderFailure: {
      const failure = member(description.render(new wire.WasmGuestStateRenderFailure()) as wire.WasmGuestStateRenderFailure | null);
      const stage = member(failure.stage());
      const name = wire.WasmGuestStateRenderStage[stage];
      if (name === undefined) throw new Error(`undeclared WASM render stage ${stage}`);
      return [`${restored} outcome=failed stage=${name} diagnostic=${text(failure.diagnostic())}`];
    }
    default:
      throw new Error(`unknown WASM guest-state render ${description.renderType()}`);
  }
}

function requestProgressLines(id: bigint, progress: wire.RequestProgress): string[] {
  const waiting = progress.waiting();
  if (waiting === null) return [`REPLY ${id} PROGRESS`];
  const operation = waiting.id() ?? 'none';
  const kind = wire.WaitingOperationKind[member(waiting.kind())];
  return [`REPLY ${id} PROGRESS WAITING id=${operation} kind=${kind} since=${waiting.sinceUnixNanos()}`];
}

function stateInspectionLines(state: wire.StateInspection): string[] {
  const lines: string[] = [];
  if (state.entityType() === wire.StateInspectionEntity.DomainNodeInspectionEntity) {
    const scope = member(state.entity(new wire.DomainNodeInspectionEntity()) as wire.DomainNodeInspectionEntity | null);
    const entity = member(scope.node());
    lines.push(`STATE domain=${scope.domain()} kind=${wire.ModelKind[member(entity.kind())]} name=${entity.name()}`);
  } else if (state.entityType() === wire.StateInspectionEntity.ClusterLicenseInspectionEntity) {
    lines.push('STATE scope=cluster_license kind=LICENSE');
  } else if (state.entityType() === wire.StateInspectionEntity.ClusterOperationsInspectionEntity) {
    lines.push('STATE scope=cluster_operations kind=OPERATIONS');
  } else throw new Error('unknown inspection entity scope');
  if (state.resultType() === wire.StateInspectionResult.StateInspectionRefused) {
    const refused = member(state.result(new wire.StateInspectionRefused()) as wire.StateInspectionRefused | null);
    const detail = refused.detail();
    const base = `STATE_REFUSED ${wire.StateInspectionRejection[member(refused.reason())]}`;
    lines.push(detail === null ? base : `${base} ${detail}`);
    return lines;
  }
  if (state.resultType() === wire.StateInspectionResult.StateTablePage) {
    const table = member(state.result(new wire.StateTablePage()) as wire.StateTablePage | null);
    lines.push(`STATE_TABLE table=${table.name()} rows=${table.rows()} continuation=${table.continuation() ?? 'none'}`);
    const fields: Field[] = [];
    for (let i = 0; i < table.columnsLength(); i += 1) {
      const column = member(table.columns(i));
      const scope = column.scope();
      if (scope === null || wire.StateTableColumnScope[scope] === undefined) {
        throw new Error('state table column lacks scope');
      }
      const parsed = readField(member(column.field()));
      fields.push(parsed);
      lines.push(fieldLine(`COLUMN ${wire.StateTableColumnScope[scope]}`, parsed));
    }
    for (let f = 0; f < table.framesLength(); f += 1) {
      const bytes = member(member(table.frames(f)).dataArray());
      const buffer = frameBuffer(bytes, 'NXRB');
      const batch = new wire.RowBatch().__init(buffer.readInt32(buffer.position()) + buffer.position(), buffer);
      if (batch.branchKey() !== null) {
        throw new Error('state table frame carries a branch key');
      }
      for (let r = 0; r < batch.rowsLength(); r += 1) {
        const row = member(batch.rows(r));
        lines.push(`ROW [] ${renderCells(row.cellsLength(), (i, obj) => row.cells(i, obj), fields)}`);
      }
    }
    return lines;
  }
  if (state.resultType() !== wire.StateInspectionResult.StateInspectionPage) throw new Error('unknown inspection result');
  const page = member(state.result(new wire.StateInspectionPage()) as wire.StateInspectionPage | null);
  const counts = member(page.counts());
  lines.push(`STATE_PAGE branches=${counts.branches()} rows=${counts.rows()} bytes=${counts.bytes()} units=${page.unitCount()} continuation=${page.continuation() ?? 'none'}`);
  for (let i = 0; i < page.unitsLength(); i += 1) {
    const unit = member(page.units(i));
    lines.push(...stateUnitLines(unit));
    for (let j = 0; j < unit.sectionsLength(); j += 1) {
      const section = member(unit.sections(j));
      const watermarks = section.watermarks();
      lines.push(`STATE_SECTION name=${section.name()} omitted=${section.omittedRows()} watermarks=${watermarks === null ? 'none' : `${watermarks.low()},${watermarks.high()}`}`);
      const schema = rowSchema(member(section.schema()));
      lines.push(...schema.lines);
      for (let f = 0; f < section.framesLength(); f += 1) {
        const bytes = member(member(section.frames(f)).dataArray());
        const buffer = frameBuffer(bytes, 'NXRB');
        const batch = new wire.RowBatch().__init(buffer.readInt32(buffer.position()) + buffer.position(), buffer);
        const branch = batch.branchKey();
        const key = branch === null ? '' : renderCells(branch.cellsLength(), (i, obj) => branch.cells(i, obj), schema.keys);
        for (let r = 0; r < batch.rowsLength(); r += 1) {
          const row = member(batch.rows(r));
          lines.push(`ROW [${key}] ${renderCells(row.cellsLength(), (i, obj) => row.cells(i, obj), schema.fields)}`);
        }
      }
    }
  }
  return lines;
}

function entityLabelOwner(value: wire.EntityLabelsInspection): { domain: string, kind: string, name: string } {
  switch (value.ownerType()) {
    case wire.EntityLabelOwner.ModelLabelOwner: {
      const owner = member(value.owner(new wire.ModelLabelOwner()) as wire.ModelLabelOwner | null);
      const model = member(owner.model());
      return { domain: member(owner.domain()), kind: wire.ModelKind[member(model.kind())].toLowerCase(), name: member(model.name()) };
    }
    case wire.EntityLabelOwner.DomainLabelOwner: {
      const owner = member(value.owner(new wire.DomainLabelOwner()) as wire.DomainLabelOwner | null);
      const name = member(owner.name());
      return { domain: name, kind: 'domain', name };
    }
    case wire.EntityLabelOwner.ResourceLabelOwner: {
      const owner = member(value.owner(new wire.ResourceLabelOwner()) as wire.ResourceLabelOwner | null);
      return { domain: member(owner.domain()), kind: 'resource', name: member(owner.name()) };
    }
    case wire.EntityLabelOwner.UserLabelOwner: {
      const owner = member(value.owner(new wire.UserLabelOwner()) as wire.UserLabelOwner | null);
      return { domain: 'none', kind: 'user', name: member(owner.name()) };
    }
    default: throw new Error('labels have an undeclared owner');
  }
}

function entityLabelLines(value: wire.EntityLabelsInspection): string[] {
  const { domain, kind, name } = entityLabelOwner(value);
  const policy = member(value.policy());
  const limits = member(policy.limits());
  const lines = [`ENTITY_LABELS domain=${domain} kind=${kind} name=${name} policy=${policy.revision()} limits=${limits.count()}/${limits.keyBytes()}/${limits.valueBytes()}/${limits.bytes()}`];
  switch (value.viewType()) {
    case wire.EntityLabelView.CommittedEntityLabels: {
      const view = member(value.view(new wire.CommittedEntityLabels()) as wire.CommittedEntityLabels | null);
      lines.push(`LABEL_VIEW committed revision=${view.revision()}`);
      break;
    }
    case wire.EntityLabelView.StagedEntityLabels: {
      if (kind === 'domain' || kind === 'user') throw new Error('administrative labels have no staged view');
      const view = member(value.view(new wire.StagedEntityLabels()) as wire.StagedEntityLabels | null);
      const preview = member(view.preview());
      const basis = member(member(preview.planningBasis()).bytesArray());
      if (basis.length !== 32) throw new Error('labels lack preview identity');
      lines.push(`LABEL_VIEW staged transaction=${text(bytesOf((encoding) => preview.transactionId(encoding)))} position=${preview.position()} basis=${hex(basis)}`);
      break;
    }
    default: throw new Error('labels have an undeclared view');
  }
  for (let index = 0; index < value.labelsLength(); index += 1) {
    const entry = member(value.labels(index));
    lines.push(`LABEL key=${text(bytesOf((encoding) => entry.key(encoding)))} value=${text(bytesOf((encoding) => entry.value(encoding)))}`);
  }
  return lines;
}

/** The reason a memory reading has no value for one figure. */
function nodeUnmeasured(value: wire.NodeUnmeasured | null): string {
  return wire.NodeUnmeasuredReason[member(member(value).reason())];
}

/** One figure of a memory reading, or the reason it has none. */
function nodeBytesMeasurement(
  kind: wire.NodeBytesMeasurement,
  read: (table: wire.NodeMeasuredBytes | wire.NodeUnmeasured) => unknown,
): string {
  switch (kind) {
    case wire.NodeBytesMeasurement.NodeMeasuredBytes: {
      const measured = member(read(new wire.NodeMeasuredBytes()) as wire.NodeMeasuredBytes | null);
      return `${member(measured.bytes())}`;
    }
    case wire.NodeBytesMeasurement.NodeUnmeasured:
      return nodeUnmeasured(read(new wire.NodeUnmeasured()) as wire.NodeUnmeasured | null);
    default: throw new Error(`undeclared memory figure ${kind}`);
  }
}

function nodeControlGroupLines(reading: wire.NodeMemoryReading): string[] {
  if (reading.controlGroupsType() === wire.NodeControlGroupsMeasurement.NodeUnmeasured) {
    const unmeasured = reading.controlGroups(new wire.NodeUnmeasured()) as wire.NodeUnmeasured | null;
    return [`NODE_CONTROL_GROUPS ${nodeUnmeasured(unmeasured)}`];
  }
  if (reading.controlGroupsType() !== wire.NodeControlGroupsMeasurement.NodeControlGroups) {
    throw new Error(`undeclared control groups ${reading.controlGroupsType()}`);
  }
  const groups = member(reading.controlGroups(new wire.NodeControlGroups()) as wire.NodeControlGroups | null);
  const lines = [`NODE_CONTROL_GROUPS ${groups.groupsLength()}`];
  for (let index = 0; index < groups.groupsLength(); index += 1) {
    const memory = member(groups.groups(index));
    const limit = nodeBytesMeasurement(memory.limitType(), (table) => memory.limit(table));
    const used = nodeBytesMeasurement(memory.usedType(), (table) => memory.used(table));
    const cache = nodeBytesMeasurement(memory.fileCacheType(), (table) => memory.fileCache(table));
    lines.push(`NODE_CONTROL_GROUP hierarchy=${wire.NodeControlGroupHierarchy[member(memory.hierarchy())]} path=${text(bytesOf((encoding) => memory.path(encoding)))} limit=${limit} used=${used} file_cache=${cache}`);
  }
  return lines;
}

function nodeMemoryLines(row: wire.NodeInspectionRow): string[] {
  switch (row.memoryType()) {
    case wire.NodeMemory.NONE: return [];
    case wire.NodeMemory.NodeMemoryUnavailable: {
      const unavailable = member(row.memory(new wire.NodeMemoryUnavailable()) as wire.NodeMemoryUnavailable | null);
      return [`NODE_MEMORY unavailable=${text(bytesOf((encoding) => unavailable.reason(encoding)))}`];
    }
    case wire.NodeMemory.NodeMemoryReading:
      return nodeMemoryReadingLines(member(row.memory(new wire.NodeMemoryReading()) as wire.NodeMemoryReading | null));
    default: throw new Error(`undeclared node memory ${row.memoryType()}`);
  }
}

function nodeMemoryReadingLines(reading: wire.NodeMemoryReading): string[] {
  const available = nodeBytesMeasurement(reading.availableRamType(), (table) => reading.availableRam(table));
  const held = member(reading.held());
  const lines = [
    `NODE_MEMORY incarnation=${member(reading.incarnation())} observed_at=${member(reading.observedAt())} data_limit=${member(reading.dataLimit())} available_ram=${available}`,
    `NODE_HELD_MEMORY total=${member(held.total())}`,
  ];
  for (let position = 0; position < held.linesLength(); position += 1) {
    const line = member(held.lines(position));
    lines.push(`NODE_HELD_LINE holder=${wire.NodeHeldMemoryHolder[member(line.holder())]} bytes=${member(line.bytes())}`);
  }
  return [...lines, ...nodeControlGroupLines(reading)];
}

/** The reason a detected property holds no value. */
function nodeUndetected(value: wire.NodeUndetected | null): string {
  return wire.NodeUndetectedReason[member(member(value).reason())];
}

function nodeTextDetection(
  kind: wire.NodeTextDetection,
  read: (table: wire.NodeDetectedText | wire.NodeUndetected) => unknown,
): string {
  switch (kind) {
    case wire.NodeTextDetection.NodeDetectedText: {
      const detected = member(read(new wire.NodeDetectedText()) as wire.NodeDetectedText | null);
      return text(bytesOf((encoding) => detected.value(encoding)));
    }
    case wire.NodeTextDetection.NodeUndetected:
      return nodeUndetected(read(new wire.NodeUndetected()) as wire.NodeUndetected | null);
    default: throw new Error(`undeclared text detection ${kind}`);
  }
}

function nodeBytesDetection(
  kind: wire.NodeBytesDetection,
  read: (table: wire.NodeDetectedBytes | wire.NodeUndetected) => unknown,
): string {
  switch (kind) {
    case wire.NodeBytesDetection.NodeDetectedBytes: {
      const detected = member(read(new wire.NodeDetectedBytes()) as wire.NodeDetectedBytes | null);
      return `${member(detected.bytes())}`;
    }
    case wire.NodeBytesDetection.NodeUndetected:
      return nodeUndetected(read(new wire.NodeUndetected()) as wire.NodeUndetected | null);
    default: throw new Error(`undeclared bytes detection ${kind}`);
  }
}

function nodeGpuPartitionLine(partition: wire.NodeGpuPartition): string {
  const uuid = nodeTextDetection(partition.uuidType(), (table) => partition.uuid(table));
  const memory = nodeBytesDetection(partition.memoryType(), (table) => partition.memory(table));
  let instance: string;
  switch (partition.instanceType()) {
    case wire.NodeGpuInstanceDetection.NodeDetectedGpuInstance: {
      const detected = member(partition.instance(new wire.NodeDetectedGpuInstance()) as wire.NodeDetectedGpuInstance | null);
      instance = `${member(detected.number())}`;
      break;
    }
    case wire.NodeGpuInstanceDetection.NodeUndetected:
      instance = nodeUndetected(partition.instance(new wire.NodeUndetected()) as wire.NodeUndetected | null);
      break;
    default: throw new Error(`undeclared GPU instance ${partition.instanceType()}`);
  }
  return `NODE_GPU_PARTITION uuid=${uuid} instance=${instance} memory=${memory}`;
}

function nodeGpuDeviceLines(device: wire.NodeGpuDevice): string[] {
  const uuid = nodeTextDetection(device.uuidType(), (table) => device.uuid(table));
  switch (device.memoryType()) {
    case wire.NodeGpuMemory.NodeDedicatedGpuMemory: {
      const memory = member(device.memory(new wire.NodeDedicatedGpuMemory()) as wire.NodeDedicatedGpuMemory | null);
      return [`NODE_GPU uuid=${uuid} dedicated=${nodeBytesDetection(memory.bytesType(), (table) => memory.bytes(table))}`];
    }
    case wire.NodeGpuMemory.NodePartitionedGpuMemory: {
      const memory = member(device.memory(new wire.NodePartitionedGpuMemory()) as wire.NodePartitionedGpuMemory | null);
      const bytes = nodeBytesDetection(memory.bytesType(), (table) => memory.bytes(table));
      if (memory.partitionsType() === wire.NodeGpuPartitionsDetection.NodeUndetected) {
        const undetected = memory.partitions(new wire.NodeUndetected()) as wire.NodeUndetected | null;
        return [`NODE_GPU uuid=${uuid} partitioned=${bytes} partitions=${nodeUndetected(undetected)}`];
      }
      if (memory.partitionsType() !== wire.NodeGpuPartitionsDetection.NodeGpuPartitions) {
        throw new Error(`undeclared GPU partitions ${memory.partitionsType()}`);
      }
      const partitions = member(memory.partitions(new wire.NodeGpuPartitions()) as wire.NodeGpuPartitions | null);
      const lines = [`NODE_GPU uuid=${uuid} partitioned=${bytes} partitions=${partitions.partitionsLength()}`];
      for (let index = 0; index < partitions.partitionsLength(); index += 1) {
        lines.push(nodeGpuPartitionLine(member(partitions.partitions(index))));
      }
      return lines;
    }
    case wire.NodeGpuMemory.NodeHostRamGpuMemory: return [`NODE_GPU uuid=${uuid} host_ram`];
    default: throw new Error(`undeclared GPU memory ${device.memoryType()}`);
  }
}

function nodeGpuLines(properties: wire.NodeDetectedProperties): string[] {
  switch (properties.gpusType()) {
    case wire.NodeGpuInventory.NodeNoGpuDevice:
    case wire.NodeGpuInventory.NodeUndetected: return [];
    case wire.NodeGpuInventory.NodeGpuDevices: break;
    default: throw new Error(`undeclared GPU inventory ${properties.gpusType()}`);
  }
  const inventory = member(properties.gpus(new wire.NodeGpuDevices()) as wire.NodeGpuDevices | null);
  const lines: string[] = [];
  for (let index = 0; index < inventory.devicesLength(); index += 1) {
    lines.push(...nodeGpuDeviceLines(member(inventory.devices(index))));
  }
  return lines;
}

function nodeInspectionLines(value: wire.NodeInspection): string[] {
  const lines: string[] = [];
  for (let index = 0; index < value.nodesLength(); index += 1) {
    const row = member(value.nodes(index));
    lines.push(`NODE name=${row.name()} live=${member(row.live())} voter=${member(row.voter())} cordoned=${member(row.cordoned())} terminating=${member(row.terminating())}`);
    const lost = row.lost();
    if (lost !== null) {
      lines.push(`NODE_LOSS incarnation=${member(lost.incarnation())} since=${member(lost.since())} term=${member(lost.term())}`);
    }
    lines.push(...nodeMemoryLines(row));
    const record = row.record();
    if (record === null) {
      lines.push('NODE_RECORD none');
      continue;
    }
    const properties = member(record.properties());
    const architecture = text(bytesOf((encoding) => properties.architecture(encoding)));
    lines.push(`NODE_RECORD revision=${member(record.revision())} incarnation=${member(record.incarnation())} cpu_count=${record.cpuCount() ?? 'none'} memory_limit=${record.memoryLimit() ?? 'none'} host_memory=${record.hostMemory() ?? 'none'} architecture=${architecture}`);
    lines.push(...nodeGpuLines(properties));
    for (let index = 0; index < record.tagsLength(); index += 1) {
      const entry = member(record.tags(index));
      lines.push(`NODE_TAG key=${text(bytesOf((encoding) => entry.key(encoding)))} value=${text(bytesOf((encoding) => entry.value(encoding)))}`);
    }
  }
  return lines;
}

function userInspectionLines(value: wire.UserInspection): string[] {
  switch (value.bodyType()) {
    case wire.UserInspectionBody.UserDirectoryPage: {
      const page = member(value.body(new wire.UserDirectoryPage()) as wire.UserDirectoryPage | null);
      const nextAfter = page.nextAfter() ?? 'none';
      const lines = [`USER_DIRECTORY revision=${page.revision()} next_after=${nextAfter}`];
      for (let index = 0; index < page.usersLength(); index += 1) {
        const entry = member(page.users(index));
        lines.push(`USER_ENTRY name=${member(entry.name())} status=${wire.UserAccessStatus[member(entry.status())]}`);
      }
      return lines;
    }
    case wire.UserInspectionBody.CurrentUserInspection: {
      const current = member(value.body(new wire.CurrentUserInspection()) as wire.CurrentUserInspection | null);
      return [`USER_CURRENT current_user=${member(current.currentUser())}`];
    }
    case wire.UserInspectionBody.UserDescription: {
      const description = member(value.body(new wire.UserDescription()) as wire.UserDescription | null);
      const policy = member(description.policy());
      const limits = member(policy.limits());
      const lines = [
        `USER_DESCRIPTION name=${member(description.name())} status=${wire.UserAccessStatus[member(description.status())]} revision=${description.revision()} policy=${policy.revision()} limits=${limits.count()}/${limits.keyBytes()}/${limits.valueBytes()}/${limits.bytes()}`,
      ];
      for (let index = 0; index < description.labelsLength(); index += 1) {
        const entry = member(description.labels(index));
        lines.push(`USER_LABEL key=${text(bytesOf((encoding) => entry.key(encoding)))} value=${text(bytesOf((encoding) => entry.value(encoding)))}`);
      }
      return lines;
    }
    case wire.UserInspectionBody.UserCreateDeclaration: {
      const created = member(value.body(new wire.UserCreateDeclaration()) as wire.UserCreateDeclaration | null);
      const policy = member(created.policy());
      const limits = member(policy.limits());
      const lines = [
        `USER_CREATE_DECLARATION name=${member(created.name())} status=${wire.UserAccessStatus[member(created.status())]} revision=${created.revision()} policy=${policy.revision()} limits=${limits.count()}/${limits.keyBytes()}/${limits.valueBytes()}/${limits.bytes()} declaration=${text(bytesOf((encoding) => created.declaration(encoding)))}`,
      ];
      for (let index = 0; index < created.labelsLength(); index += 1) {
        const entry = member(created.labels(index));
        lines.push(`USER_LABEL key=${text(bytesOf((encoding) => entry.key(encoding)))} value=${text(bytesOf((encoding) => entry.value(encoding)))}`);
      }
      return lines;
    }
    case wire.UserInspectionBody.UserInspectionRefused: {
      const refused = member(value.body(new wire.UserInspectionRefused()) as wire.UserInspectionRefused | null);
      const detailBytes = refused.detail(flatbuffers.Encoding.UTF8_BYTES);
      const detail = detailBytes === null ? 'none' : text(detailBytes as Uint8Array);
      return [`USER_REFUSED reason=${wire.UserInspectionRefusal[member(refused.reason())]} detail=${detail}`];
    }
    default:
      throw new Error(`undeclared user inspection body ${value.bodyType()}`);
  }
}

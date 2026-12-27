import {
  FieldDescriptor,
  fixedFieldSizes,
  validateFieldDescriptor,
} from "./field-descriptor.js";
import { isValidFileVersion } from "./file-version.js";
import { Encoding, normaliseOpenOptions, OpenOptions } from "./options.js";
import { createDate, parseVfpDateTime, parse8CharDate } from "./utils.js";

/** Represents a DBF file. */
export class DBFFile {
  /** Opens an existing DBF file. */
  static async open(
    data: ArrayBuffer,
    memoData?: ArrayBuffer,
    options?: OpenOptions,
  ) {
    return openDBF(data, memoData, options);
  }

  /** DBF file. */
  data = new ArrayBuffer(0);

  /** Total number of records in the DBF file. (NB: includes deleted records). */
  recordCount = 0;

  /** Date of last update as recorded in the DBF file header. */
  dateOfLastUpdate!: Date;

  /** Metadata for all fields defined in the DBF file. */
  fields = [] as FieldDescriptor[];

  /**
   * Reads a subset of records from this DBF file. If the `includeDeletedRecords` option is set, then deleted records
   * are included in the results, otherwise they are skipped. Deleted records have the property `[DELETED]: true`,
   * using the `DELETED` symbol exported from this library.
   */
  readRecords(maxCount = 10000000) {
    return readRecordsFromDBF(this, maxCount);
  }

  /**
   * Iterates over each record in this DBF file. If the `includeDeletedRecords` option is set, then deleted records
   * are yielded, otherwise they are skipped. Deleted records have the property `[DELETED]: true`, using the `DELETED`
   * symbol exported from this library.
   */
  async *[Symbol.asyncIterator]() {
    while (this._recordsRead !== this.recordCount) {
      yield* await this.readRecords(100);
    }
  }

  // Private.
  _readMode = "strict" as "strict" | "loose";
  _encoding = "" as Encoding;
  _includeDeletedRecords = false;

  /** @internal Memo fields whose bytes must survive undecoded. */
  _binaryMemoFields = new Set<string>();
  _recordsRead = 0;
  _headerLength = 0;
  _recordLength = 0;
  _memoData?: ArrayBuffer;
  _version? = 0;
}

/** Symbol used for detecting deleted records when the `includeDeletedRecords` option is used. */
export const DELETED = Symbol();

//-------------------- Private implementation starts here --------------------
async function openDBF(
  data: ArrayBuffer,
  memoData?: ArrayBuffer,
  opts?: OpenOptions,
): Promise<DBFFile> {
  let options = normaliseOpenOptions(opts);
  let buffer = new Uint8Array(data);
  let offset = 0;

  // Read various properties from the header record.
  let fileVersion = buffer[offset++];
  let lastUpdateY = buffer[offset++]; // number of years after 1900
  let lastUpdateM = buffer[offset++]; // 1-based
  let lastUpdateD = buffer[offset++]; // 1-based
  const dateOfLastUpdate = createDate(
    lastUpdateY + 1900,
    lastUpdateM,
    lastUpdateD,
  );
  let recordCount = new DataView(data.slice(offset, offset + 4)).getInt32(
    0,
    true,
  );
  offset += 4;
  let headerLength = new DataView(data.slice(offset, offset + 2)).getInt16(
    0,
    true,
  );
  offset += 2;
  let recordLength = new DataView(data.slice(offset, offset + 2)).getInt16(
    0,
    true,
  );
  offset += 2;

  // Validate the file version. Skip validation if reading in 'loose' mode.
  if (options.readMode !== "loose" && !isValidFileVersion(fileVersion)) {
    throw new Error(`Invalid file version: ${fileVersion}.`);
  }

  // Parse and validate all field descriptors. Skip validation if reading in 'loose' mode.
  offset = 32;
  let fields: FieldDescriptor[] = [];
  const encoding = getEncoding(options.encoding);
  const decoder = new TextDecoder(encoding);
  while (headerLength > offset) {
    if (buffer[offset] === 0x0d) break;
    let field: FieldDescriptor = {
      name: decoder
        .decode(new Uint8Array(buffer.slice(offset, offset + 11)))
        .split("\0")[0],
      type: String.fromCharCode(buffer[offset + 11]) as FieldDescriptor["type"],
      size: buffer[offset + 16],
      decimalPlaces: buffer[offset + 17],
    };
    offset += 32;
    if (options.readMode !== "loose") {
      validateFieldDescriptor(field, fileVersion);
      if (!fields.every((f) => f.name !== field.name)) {
        throw new Error(`Duplicate field name: ${field.name}.`);
      }
    }
    fields.push(field);
  }

  // Parse the header terminator.
  if (buffer[offset++] !== 0x0d) {
    throw new Error("Invalid DBF file: header terminator not found.");
  }

  // Validate the record length.
  const computedRecordLength = calculateRecordLengthInBytes(fields);
  if (options.readMode === "loose") recordLength = computedRecordLength;
  if (recordLength !== computedRecordLength) {
    throw new Error(
      `Invalid record length: ${recordLength}. Expected ${computedRecordLength}.`,
    );
  }

  // Return a new DBFFile instance.
  let result = new DBFFile();
  result.data = data;
  result.recordCount = recordCount;
  result.dateOfLastUpdate = dateOfLastUpdate;
  result.fields = fields;
  result._readMode = options.readMode;
  result._encoding = options.encoding;
  result._includeDeletedRecords = options.includeDeletedRecords;
  result._binaryMemoFields = new Set(options.binaryMemoFields);
  result._recordsRead = 0;
  result._headerLength = headerLength;
  result._recordLength = recordLength;
  result._memoData = memoData;
  result._version = fileVersion;
  return result;
}

// Private implementation of DBFFile#readRecords
async function readRecordsFromDBF(dbf: DBFFile, maxCount: number) {
  let recordCountPerBuffer = Math.min(maxCount, 1000);
  let recordLength = dbf._recordLength;
  // Do not pre-allocate a view that reads past the end of the file.
  // (Common when maxCount > remaining records, e.g. recordCount=1 and maxCount=3.)
  const availableBytes = Math.max(0, dbf.data.byteLength - dbf._headerLength);
  const remainingRecords = Math.max(0, dbf.recordCount - dbf._recordsRead);
  const initialRecordCount =
    recordLength > 0
      ? Math.min(
          recordCountPerBuffer,
          remainingRecords,
          Math.floor(availableBytes / recordLength),
        )
      : 0;

  let buffer = new Uint8Array(
    dbf.data,
    dbf._headerLength,
    recordLength > 0 ? recordLength * initialRecordCount : 0,
  );

  // In loose mode a malformed field must not consume bytes from its neighbour.
  const skipField =
    dbf._readMode === "loose" &&
    dbf.fields.map(({ type, size }) => {
      const width = fixedFieldSizes[type];
      return width !== undefined && width !== size;
    });

  const isFoxPro = dbf._version === 0x30 || dbf._version === 0xf5;
  const memo = dbf._memoData ? new DataView(dbf._memoData) : undefined;
  let memoBlockSize = 512;
  if (memo && isFoxPro && memo.byteLength >= 8) {
    memoBlockSize = memo.getUint16(6) || 512;
  } else if (memo && dbf._version === 0x8b && memo.byteLength >= 22) {
    memoBlockSize = memo.getUint16(20, true) || 512;
  }

  let substrAt = (start: number, len: number, enc: string) => {
    const decoder = new TextDecoder(enc);
    return decoder.decode(new Uint8Array(buffer.slice(start, start + len)));
  };

  let records: Array<Record<string, unknown> & { [DELETED]?: true }> = [];
  while (dbf._recordsRead < dbf.recordCount && records.length < maxCount) {
    let recordCountToRead = Math.min(
      dbf.recordCount - dbf._recordsRead,
      maxCount - records.length,
      recordCountPerBuffer,
    );

    if (recordCountToRead === 0) break;

    buffer = new Uint8Array(
      dbf.data,
      dbf._headerLength + dbf._recordsRead * recordLength,
      recordLength * recordCountToRead,
    );
    const batch = new DataView(buffer.buffer, buffer.byteOffset, buffer.byteLength);
    dbf._recordsRead += recordCountToRead;

    for (let i = 0, offset = 0; i < recordCountToRead; ++i) {
      let record: Record<string, unknown> & { [DELETED]?: true } = {};
      let isDeleted = buffer[offset++] === 0x2a;
      if (isDeleted && !dbf._includeDeletedRecords) {
        offset += recordLength - 1;
        continue;
      }

      for (let j = 0; j < dbf.fields.length; ++j) {
        let field = dbf.fields[j];
        let len = field.size;
        if (skipField && skipField[j]) {
          offset += len;
          continue;
        }
        let value: any = null;
        let encoding = getEncoding(dbf._encoding, field);

        switch (field.type) {
          case 'C':
            while (len > 0 && buffer[offset + len - 1] === 0x20) --len;
            value = substrAt(offset, len, encoding);
            offset += field.size;
            break;
          case 'N':
          case 'F':
            while (len > 0 && buffer[offset] === 0x20) ++offset, --len;
            value =
              len > 0 ? parseFloat(substrAt(offset, len, encoding)) || 0 : 0;
            offset += len;
            break;
          case 'L':
            let c = String.fromCharCode(buffer[offset++]);
            value =
              'TtYy'.indexOf(c) >= 0
                ? true
                : 'FfNn'.indexOf(c) >= 0
                  ? false
                  : null;
            break;
          case 'T': {
            const julianDay = batch.getInt32(offset, true);
            const ms = batch.getInt32(offset + 4, true);
            // A valid Julian day can also start with the byte 0x20.
            const blank = julianDay === 0x20202020 && ms === 0x20202020;
            if (!blank && (julianDay !== 0 || ms !== 0)) {
              // FoxPro can store a whole second one millisecond short.
              value = parseVfpDateTime({ julianDay, msSinceMidnight: ms + 1 });
            }
            offset += 8;
            break;
          }
          case 'D':
            value =
              buffer[offset] === 0x20
                ? null
                : parse8CharDate(substrAt(offset, 8, encoding));
            offset += 8;
            break;
          case 'B':
            value = batch.getFloat64(offset, true);
            offset += field.size;
            break;
          case 'I':
            value = batch.getInt32(offset, true);
            offset += field.size;
            break;
          case 'Y':
            value = Number(batch.getBigInt64(offset, true)) / 10_000;
            offset += len;
            break;
          case 'M': {
            const blockIndex =
              isFoxPro && len === 4
                ? batch.getUint32(offset, true)
                : parseInt(substrAt(offset, len, encoding), 10);
            offset += len;
            if (!blockIndex) break;
            if (!memo && dbf._readMode === 'loose') continue;

            value =
              memo && readMemo(dbf, memo, blockIndex * memoBlockSize, field, encoding);
            if (value === undefined) {
              if (dbf._readMode === 'strict')
                throw new Error("Error reading memo file (read past end).");
              value = '';
            }
            break;
          }
          default:
            if (dbf._readMode === 'strict')
              throw new Error(`Type '${field.type}' is not supported`);

            if (dbf._readMode === 'loose') {
              offset += field.size;
              continue;
            }
        }
        record[field.name] = value;
      }

      if (isDeleted) record[DELETED] = true;

      records.push(record);
    }
  }

  return records;
}

function readMemo(
  dbf: DBFFile,
  memo: DataView,
  start: number,
  field: FieldDescriptor,
  encoding: string,
): string | Uint8Array | undefined {
  if (start < 0 || start >= memo.byteLength) return undefined;

  // Blocks locate the memo. Its header and payload are contiguous, even
  // when the FPT block size is smaller than the eight-byte header.
  let payload = start;
  let end: number;
  let binary = dbf._binaryMemoFields.has(field.name);
  if (dbf._version === 0x83) {
    end = new Uint8Array(memo.buffer).indexOf(0x1a, start);
  } else {
    payload += 8;
    if (payload > memo.byteLength) return undefined;
    if (dbf._version === 0x8b) {
      // dBASE IV counts the header in the stored length.
      if (memo.getUint32(start, true) !== 0x0008ffff) return undefined;
      end = start + memo.getUint32(start + 4, true);
    } else if (dbf._version === 0x30 || dbf._version === 0xf5) {
      binary = binary || memo.getUint32(start) !== 1;
      end = payload + memo.getUint32(start + 4);
    } else {
      throw new Error(
        `Reading version ${dbf._version} memo fields is not supported.`,
      );
    }
  }
  if (end < payload || end > memo.byteLength) return undefined;
  const bytes = new Uint8Array(memo.buffer, payload, end - payload);
  return binary ? bytes.slice() : new TextDecoder(encoding).decode(bytes);
}

function calculateRecordLengthInBytes(fields: FieldDescriptor[]): number {
  let len = 1; // 'Record deleted flag' adds one byte
  for (let i = 0; i < fields.length; ++i) len += fields[i].size;
  return len;
}

function getEncoding(encoding: Encoding, field?: FieldDescriptor) {
  if (typeof encoding === "string") return encoding;
  return encoding[field?.name ?? "default"] || encoding.default;
}

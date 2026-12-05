// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

import { tableFromArrays, tableFromIPC, tableToIPC } from 'apache-arrow';

// Valid IPC stream for tableFromArrays({ id: Int32Array.from([0, 0]), name: ['', ''] })
// containing a Schema, DictionaryBatch, and RecordBatch.
const VALID_DICT_STREAM_BASE64 =
    '/////9gAAAAQAAAAAAAKABAADgAHAAgACgAAAAAAAAEIAAAAAAAEAKj///8EAAAAAgAAAHgAAAA' +
    'UAAAAEAAcAAgADwAXABgABAAQABAAAAA4AAAAFAAAAAAAAAEYAAAAAAAABRgAAAAEAAAAbmFtZQA' +
    'AAAAAAAAABAAEAAQAAAAIAAgAAAAEAAgAAAAEAAAAxP///wAAAAEgAAAAEAAUAAQAAAAPABAAAAA' +
    'IABAAAAAQAAAAFAAAAAAAAAIYAAAAAgAAAGlkAAAAAAAACAAMAAgABwAIAAAAAAAAASAAAAD////' +
    '/sAAAABQAAAAAAAAADAAcABoAEwAUAAQADAAAAAgAAAAAAAAAAAAAAAAAAAIQAAAAAAAEAAgACgA' +
    'AAAQACAAAABAAAAAAAAoAGAAMAAgABAAKAAAAFAAAAEgAAAABAAAAAAAAAAAAAAADAAAAAAAAAAA' +
    'AAAAAAAAAAAAAAAAAAAAAAAAACAAAAAAAAAAIAAAAAAAAAAAAAAAAAAAAAAAAAAEAAAABAAAAAAA' +
    'AAAAAAAAAAAAAAAAAAAAAAAD/////uAAAABQAAAAAAAAADAAWABQADwAQAAQADAAAABAAAAAAAAA' +
    'AAAAAAxAAAAAEAAoAGAAMAAgABAAKAAAAFAAAAFgAAAACAAAAAAAAAAAAAAAEAAAAAAAAAAAAAAA' +
    'AAAAAAAAAAAAAAAAAAAAACAAAAAAAAAAIAAAAAAAAAAAAAAAAAAAACAAAAAAAAAAIAAAAAAAAAAA' +
    'AAAACAAAAAgAAAAAAAAAAAAAAAAAAAAIAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA///' +
    '//wAAAAA=';

function decodeBase64(b64: string): Uint8Array {
    return new Uint8Array(Buffer.from(b64, 'base64'));
}

describe('Corrupted IPC metadata headers', () => {
    test('valid dictionary stream fixture decodes cleanly', () => {
        const table = tableFromIPC(decodeBase64(VALID_DICT_STREAM_BASE64));
        expect(table.numRows).toBe(2);
    });

    test('throws on corrupted DictionaryBatch buffers vector length (high byte)', () => {
        const bytes = decodeBase64(VALID_DICT_STREAM_BASE64);
        // Corrupt the dictionary batch's buffers vector length from 3 to 0x06000003
        bytes[335] = 6;
        expect(() => tableFromIPC(bytes)).toThrow(/Invalid IPC metadata: RecordBatch\.buffers/);
    });

    test('throws on corrupted DictionaryBatch buffers vector length (mid byte)', () => {
        const bytes = decodeBase64(VALID_DICT_STREAM_BASE64);
        // Corrupt the dictionary batch's buffers vector length from 3 to 0x00ff0003
        bytes[334] = 255;
        expect(() => tableFromIPC(bytes)).toThrow(/Invalid IPC metadata: RecordBatch\.buffers/);
    });

    test('throws on corrupted DictionaryBatch buffers vector length (negative int32)', () => {
        const bytes = decodeBase64(VALID_DICT_STREAM_BASE64);
        // Set sign bit of int32 vector length
        bytes[335] = 0xFF;
        expect(() => tableFromIPC(bytes)).toThrow(/Invalid IPC metadata: RecordBatch\.buffers/);
    });

    test('throws on corrupted DictionaryBatch nodes vector length', () => {
        const bytes = decodeBase64(VALID_DICT_STREAM_BASE64);
        // Corrupt the dictionary batch's nodes vector length
        bytes[390] = 0xFF;
        bytes[391] = 0x06;
        expect(() => tableFromIPC(bytes)).toThrow(/Invalid IPC metadata: RecordBatch\.nodes/);
    });

    test('throws on corrupted Schema fields vector length', () => {
        const table = tableFromArrays({ id: Int32Array.from([1, 2]) });
        const stream = tableToIPC(table, 'stream');
        const view = new DataView(stream.buffer, stream.byteOffset, stream.byteLength);
        const metaLen = view.getInt32(4, true);
        const msgStart = 8;
        const msgRoot = msgStart + view.getInt32(msgStart, true);
        const msgVtable = msgRoot - view.getInt32(msgRoot, true);
        const headerFieldOff = view.getInt16(msgVtable + 8, true);
        const schemaRoot = msgRoot + headerFieldOff + view.getInt32(msgRoot + headerFieldOff, true);
        const schemaVtable = schemaRoot - view.getInt32(schemaRoot, true);
        const fieldsFieldOff = view.getInt16(schemaVtable + 6, true);
        const fieldsVecPos = schemaRoot + fieldsFieldOff + view.getInt32(schemaRoot + fieldsFieldOff, true);
        expect(view.getInt32(fieldsVecPos, true)).toBe(1);
        view.setInt32(fieldsVecPos, metaLen, true);
        expect(() => tableFromIPC(stream)).toThrow(/Invalid IPC metadata: Schema\.fields/);
    });

    test('throws on corrupted Footer recordBatches vector length', () => {
        const table = tableFromArrays({ id: Int32Array.from([1, 2]) });
        const file = tableToIPC(table, 'file');
        const view = new DataView(file.buffer, file.byteOffset, file.byteLength);
        // Last 6 bytes are "ARROW1", 4 bytes before that are footerLength
        const footerLen = view.getInt32(file.byteLength - 10, true);
        const footerStart = file.byteLength - 10 - footerLen;
        const footerRoot = footerStart + view.getInt32(footerStart, true);
        const footerVtable = footerRoot - view.getInt32(footerRoot, true);
        const batchesFieldOff = view.getInt16(footerVtable + 10, true);
        const batchesVecPos = footerRoot + batchesFieldOff + view.getInt32(footerRoot + batchesFieldOff, true);
        expect(view.getInt32(batchesVecPos, true)).toBe(1);
        view.setInt32(batchesVecPos, 0x06000001, true);
        expect(() => tableFromIPC(file)).toThrow(/Invalid IPC metadata: Footer\.recordBatches/);
    });
});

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

import { generateRandomTables } from '../../../data/tables.js';
import { ArrowIOTestHelper } from '../helpers.js';
import {
    validateAsyncRecordBatchReader,
    validateRecordBatchReader
} from '../validate.js';

import {
    Dictionary,
    Int32,
    RecordBatchReader,
    Table,
    Utf8,
    tableFromIPC,
    tableToIPC,
    vectorFromArray
} from 'apache-arrow';

for (const table of generateRandomTables([10, 20, 30])) {

    const io = ArrowIOTestHelper.stream(table);
    const name = `[\n ${table.schema.fields.join(',\n ')}\n]`;

    const validate = (source: any) => { validateRecordBatchReader('stream', 3, RecordBatchReader.from(source)); };
    const validateAsync = async (source: any) => { await validateAsyncRecordBatchReader('stream', 3, await RecordBatchReader.from(source)); };
    const validateAsyncWrapped = async (source: any) => { await validateAsyncRecordBatchReader('stream', 3, await RecordBatchReader.from(Promise.resolve(source))); };

    describe(`RecordBatchStreamReader (${name})`, () => {
        describe(`should read all RecordBatches`, () => {
            test(`Uint8Array`, io.buffer(validate));
            test(`Iterable`, io.iterable(validate));
        });
    });

    describe(`AsyncRecordBatchStreamReader (${name})`, () => {
        describe(`should read all RecordBatches`, () => {

            test('AsyncIterable', io.asyncIterable(validateAsync));
            test('fs.FileHandle', io.fsFileHandle(validateAsync));
            test('fs.ReadStream', io.fsReadableStream(validateAsync));
            test('stream.Readable', io.nodeReadableStream(validateAsync));
            test('whatwg.ReadableStream', io.whatwgReadableStream(validateAsync));
            test('whatwg.ReadableByteStream', io.whatwgReadableByteStream(validateAsync));

            test('Promise<AsyncIterable>', io.asyncIterable(validateAsyncWrapped));
            test('Promise<fs.FileHandle>', io.fsFileHandle(validateAsyncWrapped));
            test('Promise<fs.ReadStream>', io.fsReadableStream(validateAsyncWrapped));
            test('Promise<stream.Readable>', io.nodeReadableStream(validateAsyncWrapped));
            test('Promise<ReadableStream>', io.whatwgReadableStream(validateAsyncWrapped));
            test('Promise<ReadableByteStream>', io.whatwgReadableByteStream(validateAsyncWrapped));
        });
    });
}

describe('RecordBatchStreamReader duplicate Schema message', () => {
    const createStreamWithMidStreamSchema = () => {
        const dict = vectorFromArray(['a', 'b', 'a'], new Dictionary(new Utf8(), new Int32()));
        const table = new Table({ dict });
        const bytes = tableToIPC(table, 'stream');
        // Strip the 8-byte EOS marker so the second Schema appears inside the same stream.
        const withoutEOS = bytes.subarray(0, -8);
        const combined = new Uint8Array(withoutEOS.length + bytes.length);
        combined.set(withoutEOS, 0);
        combined.set(bytes, withoutEOS.length);
        return combined;
    };

    test('sync reader throws on unexpected Schema message mid-stream', () => {
        const combined = createStreamWithMidStreamSchema();
        expect(() => tableFromIPC(combined)).toThrow('Unexpected Schema message in IPC stream');
    });

    test('async reader throws on unexpected Schema message mid-stream', async () => {
        const combined = createStreamWithMidStreamSchema();
        async function* chunks() {
            yield combined;
        }
        await expect(tableFromIPC(chunks())).rejects.toThrow('Unexpected Schema message in IPC stream');
    });
});

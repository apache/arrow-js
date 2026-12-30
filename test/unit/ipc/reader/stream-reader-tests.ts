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
    Dictionary, Int32, Message, MessageHeader, RecordBatchReader,
    Table, tableFromIPC, tableToIPC, Utf8, vectorFromArray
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

describe(`RecordBatchStreamReader without a DictionaryBatch`, () => {

    const type = new Dictionary(new Utf8(), new Int32(), 0);

    /** Splits an IPC stream into its messages, leaving out the end-of-stream marker */
    const splitMessages = (stream: Uint8Array) => {
        const messages: { headerType: MessageHeader; bytes: Uint8Array }[] = [];
        const view = new DataView(stream.buffer, stream.byteOffset, stream.byteLength);
        for (let start = 0, end = 0; view.getInt32(start + 4, true) > 0; start = end) {
            const metadataEnd = start + 8 + view.getInt32(start + 4, true);
            const message = Message.decode(stream.subarray(start + 8, metadataEnd));
            end = metadataEnd + message.bodyLength;
            messages.push({ headerType: message.headerType, bytes: stream.subarray(start, end) });
        }
        return messages;
    };

    const toMessages = (values: (string | null)[]) => {
        const table = new Table({ d: vectorFromArray(values, type) });
        return splitMessages(tableToIPC(table, 'stream'));
    };

    const concat = (messages: { bytes: Uint8Array }[]) =>
        new Uint8Array(messages.flatMap(({ bytes }) => [...bytes]));

    test(`should throw if a RecordBatch refers to a dictionary that was never sent`, () => {
        const messages = toMessages(['a', null, 'b']);
        const stream = concat(messages.filter((m) => m.headerType !== MessageHeader.DictionaryBatch));
        expect(() => tableFromIPC(stream)).toThrow('No DictionaryBatch was received for dictionary id 0');
    });

    test(`should read an all-null column whose dictionary arrives after the first RecordBatch`, () => {
        const [schema, , nullBatch] = toMessages([null, null]);
        const [, dictionary, valueBatch] = toMessages(['a', 'b']);
        const table = tableFromIPC(concat([schema, nullBatch, dictionary, valueBatch]));
        expect([...table.getChild('d')!]).toEqual([null, null, 'a', 'b']);
    });
});

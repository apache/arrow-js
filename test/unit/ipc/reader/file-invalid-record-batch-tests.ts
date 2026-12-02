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

import * as flatbuffers from 'flatbuffers';
import { mkdtemp, open, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { Footer } from '../../../../src/fb/footer.js';
import {
    Dictionary, Int32, Table, Utf8, RecordBatchReader,
    tableFromIPC, tableToIPC, vectorFromArray
} from 'apache-arrow';

// Repoint the first RecordBatch footer entry at a valid DictionaryBatch.
// Without header validation, the file reader repeatedly reads that dictionary
// without advancing its RecordBatch index.
function makeFileWithWrongRecordBatchType() {
    const type = new Dictionary(new Utf8(), new Int32(), 0);
    const valid = tableToIPC(new Table({
        values: vectorFromArray(['a', 'b', 'a'], type),
    }), 'file');
    const corrupted = valid.slice();
    const view = new DataView(corrupted.buffer, corrupted.byteOffset, corrupted.byteLength);
    const footerLength = view.getInt32(corrupted.byteLength - 10, true);
    const footerStart = corrupted.byteLength - 10 - footerLength;
    const footer = Footer.getRootAsFooter(new flatbuffers.ByteBuffer(
        corrupted.subarray(footerStart, footerStart + footerLength)
    ));
    const dictionaryBlock = footer.dictionaries(0)!;
    const recordBatchBlock = footer.recordBatches(0)!;
    view.setBigInt64(footerStart + recordBatchBlock.bb_pos, dictionaryBlock.offset(), true);
    return { valid, corrupted };
}

describe('IPC file RecordBatch footer entry validation', () => {
    const { valid, corrupted } = makeFileWithWrongRecordBatchType();

    test('valid dictionary-encoded file still decodes', () => {
        const table = tableFromIPC(valid);
        expect(table.numRows).toBe(3);
        expect(Array.from(table.getChild('values')!)).toEqual(['a', 'b', 'a']);
    });

    test('synchronous reader rejects a RecordBatch block pointing at a DictionaryBatch', () => {
        expect(() => tableFromIPC(corrupted)).toThrow(/Expected RecordBatch Message/);
    });

    test('asynchronous file reader rejects a RecordBatch block pointing at a DictionaryBatch', async () => {
        // A FileHandle selects AsyncRecordBatchFileReader; an AsyncIterable of
        // file bytes instead selects the synchronous file reader.
        const directory = await mkdtemp(path.join(tmpdir(), 'arrow-ipc-invalid-batch-'));
        try {
            const filePath = path.join(directory, 'invalid.arrow');
            await writeFile(filePath, corrupted);
            const handle = await open(filePath, 'r');
            try {
                const reader = await RecordBatchReader.from(handle);
                await reader.open();
                try {
                    await expect(reader.next()).rejects.toThrow(/Expected RecordBatch Message/);
                } finally {
                    await reader.cancel();
                }
            } finally {
                await handle.close();
            }
        } finally {
            await rm(directory, { recursive: true, force: true });
        }
    });
});

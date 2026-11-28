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
import { Message } from 'apache-arrow/fb/message';
import { RecordBatch } from 'apache-arrow/fb/record-batch';
import { tableFromArrays, tableFromIPC, tableToIPC } from 'apache-arrow';

type Field = 'bufferOffset' | 'bufferLength' | 'fieldLength' | 'batchLength';

// Modify a valid stream's FlatBuffer metadata, exercising the public IPC reader.
function corruptBatch(changes: Partial<Record<Field, number>>): Uint8Array {
    const bytes = tableToIPC(tableFromArrays({ x: Int32Array.of(10, 20, 30, 40) }), 'stream');
    const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
    const batchStart = 8 + view.getInt32(4, true);
    const metadataStart = batchStart + 8;
    const metadataLength = view.getInt32(batchStart + 4, true);
    const message = Message.getRootAsMessage(
        new flatbuffers.ByteBuffer(bytes.slice(metadataStart, metadataStart + metadataLength))
    );
    const batch = message.header(new RecordBatch())!;
    const locations = {
        bufferOffset: metadataStart + batch.buffers(1)!.bb_pos,
        bufferLength: metadataStart + batch.buffers(1)!.bb_pos + 8,
        fieldLength: metadataStart + batch.nodes(0)!.bb_pos,
        batchLength: metadataStart + batch.bb_pos + batch.bb!.__offset(batch.bb_pos, 4),
    };
    for (const [field, value] of Object.entries(changes) as [Field, number][]) {
        view.setBigInt64(locations[field], BigInt(value), true);
    }
    return bytes;
}

describe('IPC RecordBatch buffer and field-node validation', () => {
    test('decodes valid fixed-width data', () => {
        const table = tableFromIPC(corruptBatch({}));
        expect(table.numRows).toBe(4);
        expect(Array.from(table.getChild('x')!.toArray())).toEqual([10, 20, 30, 40]);
    });

    test.each([
        ['offset beyond body', { bufferOffset: 24 }],
        ['region ends beyond body', { bufferOffset: 8 }],
        ['negative offset', { bufferOffset: -1 }],
        ['negative length', { bufferLength: -1 }],
        ['length exceeds body', { bufferLength: 100 }],
    ] as const)('rejects %s', (_description, changes) => {
        expect(() => tableFromIPC(corruptBatch(changes))).toThrow(/Invalid IPC buffer region/);
    });

    test('rejects declared field and batch lengths larger than the data', () => {
        expect(() => tableFromIPC(corruptBatch({ fieldLength: 6, batchLength: 6 })))
            .toThrow(/Invalid IPC field node/);
    });
});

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
import { Message } from '../../../../src/fb/message.js';
import { RecordBatch } from '../../../../src/fb/record-batch.js';
import { MessageHeader } from 'apache-arrow';
import { tableFromArrays, tableFromIPC, tableToIPC } from 'apache-arrow';

type Field = 'bufferOffset' | 'bufferLength' | 'fieldLength' | 'batchLength';

// Modify a valid stream's FlatBuffer metadata, exercising the public IPC reader.
function corruptBatch(changes: Partial<Record<Field, number>>): Uint8Array {
    const bytes = tableToIPC(tableFromArrays({ x: Int32Array.of(10, 20, 30, 40) }), 'stream');
    const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
    // The first IPC frame contains the schema. Find the RecordBatch frame
    // rather than interpreting the schema's bytes as a RecordBatch.
    let frameOffset = 0;
    let message: Message | undefined;
    let metadataStart = 0;
    while (frameOffset < bytes.byteLength) {
        const continuation = view.getInt32(frameOffset, true);
        const prefixLength = continuation === -1 ? 8 : 4;
        const metadataLength = view.getInt32(frameOffset + prefixLength - 4, true);
        if (metadataLength <= 0) {
            break;
        }
        metadataStart = frameOffset + prefixLength;
        message = Message.getRootAsMessage(
            new flatbuffers.ByteBuffer(bytes.subarray(metadataStart, metadataStart + metadataLength))
        );
        if (message.headerType() === MessageHeader.RecordBatch) {
            break;
        }
        frameOffset = metadataStart + metadataLength + Number(message.bodyLength());
    }
    if (!message || message.headerType() !== MessageHeader.RecordBatch) {
        throw new Error('No RecordBatch metadata frame found in test fixture');
    }
    const batch = message.header(new RecordBatch())!;
    const dataBuffer = batch.buffers(1)!;
    const fieldNode = batch.nodes(0)!;
    const batchLengthOffset = batch.bb!.__offset(batch.bb_pos, 4);
    if (!batchLengthOffset) {
        throw new Error('RecordBatch length field is missing from test fixture');
    }
    const locations = {
        bufferOffset: metadataStart + dataBuffer.bb_pos,
        bufferLength: metadataStart + dataBuffer.bb_pos + 8,
        fieldLength: metadataStart + fieldNode.bb_pos,
        batchLength: metadataStart + batch.bb_pos + batchLengthOffset,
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

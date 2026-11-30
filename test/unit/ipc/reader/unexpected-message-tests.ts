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

import '../../../jest-extensions.js';
import * as flatbuffers from 'flatbuffers';
import {
    MessageHeader,
    MetadataVersion,
    RecordBatchReader,
    tableFromArrays,
    tableFromIPC,
    tableToIPC,
} from 'apache-arrow';
import { Message as _Message } from 'apache-arrow/fb/message';

/** Splits an IPC stream into its encapsulated messages, framing each by its bodyLength. */
function splitMessages(bytes: Uint8Array) {
    const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
    const messages: Uint8Array[] = [];
    let start = 0;
    while (start + 8 <= bytes.byteLength) {
        const metadataLength = view.getInt32(start + 4, true);
        if (metadataLength === 0) { break; }
        const metadataEnd = start + 8 + metadataLength;
        const message = _Message.getRootAsMessage(new flatbuffers.ByteBuffer(bytes.subarray(start + 8, metadataEnd)));
        const end = metadataEnd + Number(message.bodyLength());
        messages.push(bytes.subarray(start, end));
        start = end;
    }
    return { messages, eos: bytes.subarray(start) };
}

/** Encodes an encapsulated message with the given header type, no header table and the given body. */
function encodeMessage(headerType: MessageHeader, body: Uint8Array) {
    const b = new flatbuffers.Builder();
    _Message.startMessage(b);
    _Message.addVersion(b, MetadataVersion.V5);
    _Message.addHeaderType(b, headerType);
    _Message.addBodyLength(b, BigInt(body.byteLength));
    _Message.finishMessageBuffer(b, _Message.endMessage(b));
    const metadata = b.asUint8Array();
    const metadataLength = Math.ceil(metadata.byteLength / 8) * 8;
    const bytes = new Uint8Array(8 + metadataLength + body.byteLength);
    const view = new DataView(bytes.buffer);
    view.setInt32(0, -1, true);
    view.setInt32(4, metadataLength, true);
    bytes.set(metadata, 8);
    bytes.set(body, 8 + metadataLength);
    return bytes;
}

function concat(...chunks: Uint8Array[]) {
    const bytes = new Uint8Array(chunks.reduce((n, c) => n + c.byteLength, 0));
    chunks.reduce((offset, c) => (bytes.set(c, offset), offset + c.byteLength), 0);
    return bytes;
}

describe('RecordBatchStreamReader with a message of an unexpected type', () => {

    const visible = tableToIPC(tableFromArrays({ x: Int32Array.of(1, 2, 3) }), 'stream');
    const hidden = tableToIPC(tableFromArrays({ x: Int32Array.of(666, 777, 888) }), 'stream');
    const { messages: [schema, batch], eos } = splitMessages(visible);
    const { messages: [, hiddenBatch] } = splitMessages(hidden);

    // The body of the Tensor message is a complete RecordBatch message, which must not be read as one.
    const tensor = encodeMessage(MessageHeader.Tensor, hiddenBatch);
    const stream = concat(schema, tensor, batch, eos);

    test('tableFromIPC throws', () => {
        expect(() => tableFromIPC(stream)).toThrow(/Tensor/);
    });

    test('RecordBatchReader throws', () => {
        const reader = RecordBatchReader.from(stream);
        expect(() => reader.readAll()).toThrow(/Tensor/);
    });

    test('AsyncRecordBatchReader throws', async () => {
        const reader = await RecordBatchReader.from((async function* () { yield stream; })());
        await expect(reader.readAll()).rejects.toThrow(/Tensor/);
    });
});

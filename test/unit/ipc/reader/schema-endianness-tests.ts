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
import { Message as FbMessage } from '../../../../src/fb/message.js';
import { Schema as FbSchema } from '../../../../src/fb/schema.js';
import { Field as FbField } from '../../../../src/fb/field.js';
import { Int as FbInt } from '../../../../src/fb/int.js';
import { Type as FbType } from '../../../../src/fb/type.js';
import { Endianness } from '../../../../src/fb/endianness.js';
import {
    MessageHeader, MetadataVersion,
    tableFromArrays, tableFromIPC, tableToIPC
} from 'apache-arrow';

// Replace the schema metadata with one claiming the opposite of the native
// buffer byte order. IPC FlatBuffer metadata itself is always little-endian.
function withOppositeSchemaEndianness(stream: Uint8Array) {
    const view = new DataView(stream.buffer, stream.byteOffset, stream.byteLength);
    const originalSchemaFrameLength = 8 + view.getInt32(4, true);
    const nativeIsLittle = new Uint8Array(new Uint16Array([1]).buffer)[0] === 1;
    const opposite = nativeIsLittle ? Endianness.Big : Endianness.Little;

    const builder = new flatbuffers.Builder(256);
    // Use a single FlatBuffers builder for the test's known Int32 field.
    // Encoding the public Field from a pre-built UMD bundle here mixes
    // generated classes across bundles and fails before decoding.
    const fieldName = builder.createString('x');
    const intType = FbInt.createInt(builder, 32, true);
    FbField.startField(builder);
    FbField.addName(builder, fieldName);
    FbField.addNullable(builder, true);
    FbField.addTypeType(builder, FbType.Int);
    FbField.addType(builder, intType);
    const field = FbField.endField(builder);
    const fields = FbSchema.createFieldsVector(builder, [field]);

    FbSchema.startSchema(builder);
    FbSchema.addFields(builder, fields);
    FbSchema.addEndianness(builder, opposite);
    const schemaOffset = FbSchema.endSchema(builder);

    FbMessage.startMessage(builder);
    FbMessage.addVersion(builder, MetadataVersion.V5);
    FbMessage.addHeaderType(builder, MessageHeader.Schema);
    FbMessage.addHeader(builder, schemaOffset);
    FbMessage.addBodyLength(builder, 0n);
    FbMessage.finishMessageBuffer(builder, FbMessage.endMessage(builder));

    const metadataBytes = builder.asUint8Array();
    const paddedLength = Math.ceil((metadataBytes.byteLength + 8) / 8) * 8 - 8;
    const frame = new Uint8Array(8 + paddedLength);
    const frameView = new DataView(frame.buffer);
    frameView.setInt32(0, -1, true);
    frameView.setInt32(4, paddedLength, true);
    frame.set(metadataBytes, 8);

    const changed = new Uint8Array(frame.byteLength + stream.byteLength - originalSchemaFrameLength);
    changed.set(frame);
    changed.set(stream.subarray(originalSchemaFrameLength), frame.byteLength);
    return changed;
}

describe('IPC schema endianness', () => {
    const stream = tableToIPC(tableFromArrays({ x: Int32Array.of(1, 2, 3) }), 'stream');

    test('reads a stream with native-endian data', () => {
        expect(Array.from(tableFromIPC(stream).getChild('x')!)).toEqual([1, 2, 3]);
    });

    test('rejects a stream declaring the opposite endianness', () => {
        expect(() => tableFromIPC(withOppositeSchemaEndianness(stream)))
            .toThrow(/Unsupported IPC schema endianness/);
    });
});

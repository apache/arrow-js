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

import { Builder } from 'flatbuffers';
import { MetadataVersion, RecordBatchReader, tableFromArrays, tableToIPC } from 'apache-arrow';
import { Footer } from '../../../../src/fb/footer.js';
import { KeyValue } from '../../../../src/fb/key-value.js';
import { Schema } from '../../../../src/fb/schema.js';

// Build a file with no record batches using the generated FlatBuffers bindings.
// The schema and footer deliberately use the same key with different values.
function fileWithMetadata() {
    const b = new Builder();
    const pair = (key: string, value: string) => KeyValue.createKeyValue(b, b.createString(key), b.createString(value));
    const fields = Schema.createFieldsVector(b, []);
    const schemaData = Schema.createCustomMetadataVector(b, [pair('source', 'schema')]);
    Schema.startSchema(b);
    Schema.addFields(b, fields);
    Schema.addCustomMetadata(b, schemaData);
    const schema = Schema.endSchema(b);
    const metadata = Footer.createCustomMetadataVector(b, [pair('source', '文件'), pair('empty', '')]);
    Footer.startFooter(b);
    Footer.addVersion(b, MetadataVersion.V5);
    Footer.addSchema(b, schema);
    Footer.addCustomMetadata(b, metadata);
    Footer.finishFooterBuffer(b, Footer.endFooter(b));

    const footer = b.asUint8Array();
    const magic = new TextEncoder().encode('ARROW1');
    const file = new Uint8Array(16 + footer.length + 4 + magic.length);
    file.set(magic);
    const view = new DataView(file.buffer);
    view.setInt32(8, -1, true); // End of stream after the padded magic.
    file.set(footer, 16);
    view.setInt32(16 + footer.length, footer.length, true);
    file.set(magic, 16 + footer.length + 4);
    return file;
}

describe('IPC file footer metadata', () => {
    test('keeps file metadata separate from schema metadata', () => {
        const reader = RecordBatchReader.from(fileWithMetadata()).open();
        expect(reader.footer!.metadata).toEqual(new Map([['source', '文件'], ['empty', '']]));
        expect(reader.schema.metadata).toEqual(new Map([['source', 'schema']]));
    });

    test('returns an empty map when the footer has no metadata', () => {
        const table = tableFromArrays({ id: new Int32Array([1]) });
        const reader = RecordBatchReader.from(tableToIPC(table, 'file')).open();
        expect(reader.footer!.metadata).toEqual(new Map());
    });
});

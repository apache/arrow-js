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

import { tableFromArrays, vectorFromArray } from 'apache-arrow';

describe('UTF-8 BOM handling', () => {
    test('preserves a leading U+FEFF in table strings', () => {
        const text = '\uFEFFname';
        const table = tableFromArrays({ text: [text] });

        expect(table.get(0).text).toBe(text);
        expect(table.get(0).text).toHaveLength(5);
    });

    test('keeps strings that differ only by a leading U+FEFF distinct', () => {
        const words = vectorFromArray(['\uFEFFa', 'a']);

        expect(words.get(0)).toBe('\uFEFFa');
        expect(words.get(1)).toBe('a');
        expect(words.indexOf('\uFEFFa')).toBe(0);
    });
});

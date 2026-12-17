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

import * as Arrow from 'apache-arrow';
const { float64ToUint16, uint16ToFloat64 } = Arrow.util;

describe('Float16', () => {
    test('Uint16 to Float64 works', () => {

        const uNaN = 0x7E00 /* NaN */;
        const pInf = 0x7C00 /* 1/0 */;
        const nInf = 0xFC00 /*-1/0 */;
        let value = 0, expected = value;

        do {

            expected = value;

            // if exponent is all 1s, either Infinity or NaN
            if ((value & 0x7C00) === 0x7C00) {
                // if significand, must be NaN
                if (((value << 6) & 0xFFFF) !== 0) {
                    expected = uNaN;
                } else {
                    // otherwise  +/- Infinity
                    expected = (value >>> 15) !== 0 ? nInf : pInf;
                }
            }

            expect(float64ToUint16(uint16ToFloat64(value))).toEqual(expected);
        } while (++value < 65536);
    });

    test.each([
        [65519.99, 0x7BFF],
        [65520, 0x7C00],
        [70000, 0x7C00],
        [1e6, 0x7C00],
        [Number.MAX_VALUE, 0x7C00],
        [1e-8, 0x0000],
        [1e-300, 0x0000],
        [Number.MIN_VALUE, 0x0000],
        [1.9998, 0x4000],
    ])('Float64 %d to Uint16 works', (value, expected) => {
        expect(float64ToUint16(value)).toBe(expected);
        expect(float64ToUint16(-value)).toBe(expected | 0x8000);
    });

    test('Float64 to Uint16 rounds to the nearest float16, and ties to even', () => {
        const wrong: number[] = [];
        // every pair of adjacent finite float16 values
        for (let lo = 0x0000; lo < 0x7BFF; ++lo) {
            const hi = lo + 1;
            const tie = (uint16ToFloat64(lo) + uint16ToFloat64(hi)) / 2;
            if (float64ToUint16(tie * (1 - Number.EPSILON)) !== lo
                || float64ToUint16(tie) !== (lo % 2 === 0 ? lo : hi)
                || float64ToUint16(tie * (1 + Number.EPSILON)) !== hi) {
                wrong.push(tie);
            }
        }
        expect(wrong).toEqual([]);
    });
});

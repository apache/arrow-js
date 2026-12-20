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

import { AsyncByteQueue } from 'apache-arrow';

describe('AsyncByteQueue.clear', () => {
    test('discards buffered chunks and accepts new writes', async () => {
        const queue = new AsyncByteQueue();
        queue.write(Uint8Array.of(1));
        queue.write(Uint8Array.of(2, 3));
        queue.clear();
        expect(queue.toUint8Array(true)).toHaveLength(0);

        queue.write(Uint8Array.of(4, 5));
        queue.close();
        expect(await queue.toUint8Array()).toEqual(Uint8Array.of(4, 5));
    });

    test('keeps pending readers waiting for the next write', async () => {
        const queue = new AsyncByteQueue();
        const next = queue.next();
        queue.clear();
        queue.write(Uint8Array.of(42));
        queue.close();
        expect(await next).toEqual({ done: false, value: Uint8Array.of(42) });
    });

    test('can discard unread bytes after close without reopening the queue', async () => {
        const queue = new AsyncByteQueue();
        queue.write(Uint8Array.of(1));
        queue.close();
        queue.clear();
        expect((await queue.next()).done).toBe(true);
        expect(() => queue.write(Uint8Array.of(2))).toThrow('AsyncQueue is closed');
    });
});

// Adapted from Apache Hadoop Random16.java and GenSort.java (Apache-2.0).
// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
// Provenance and retained upstream notices: ../THIRD_PARTY.md.

const MULTIPLIER: u128 = 0x2360ed051fc65da44385df649fccf645;
const INCREMENT: u128 = 0x4a696d47726179524950202020202001;
pub(crate) struct Random16(u128);
impl Random16 {
    /// F^steps(seed), using affine exponentiation modulo 2^128. This replaces
    /// upstream's 128-entry table of squared coefficients with exact arithmetic.
    pub(crate) fn at(seed: u128, mut steps: u128) -> Self {
        let (mut a, mut c) = (MULTIPLIER, INCREMENT);
        let (mut mul, mut add) = (1u128, 0u128);
        while steps > 0 {
            if steps & 1 != 0 {
                mul = mul.wrapping_mul(a);
                add = add.wrapping_mul(a).wrapping_add(c);
            }
            c = c.wrapping_mul(a.wrapping_add(1));
            a = a.wrapping_mul(a);
            steps >>= 1;
        }
        Self(seed.wrapping_mul(mul).wrapping_add(add))
    }
    pub(crate) fn next_value(&mut self) -> u128 {
        self.0 = self.0.wrapping_mul(MULTIPLIER).wrapping_add(INCREMENT);
        self.0
    }
}
pub(crate) fn record(random: u128, row: u128) -> [u8; 100] {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut output = [0; 100];
    output[..10].copy_from_slice(&random.to_be_bytes()[..10]);
    output[10..12].copy_from_slice(&[0, 0x11]);
    for i in 0..32 {
        output[12 + i] = HEX[((row >> ((31 - i) * 4)) & 15) as usize];
    }
    output[44..48].copy_from_slice(&[0x88, 0x99, 0xaa, 0xbb]);
    for i in 0..12 {
        output[48 + 4 * i..52 + 4 * i].fill(HEX[((random >> ((11 - i) * 4)) & 15) as usize]);
    }
    output[96..100].copy_from_slice(&[0xcc, 0xdd, 0xee, 0xff]);
    output
}

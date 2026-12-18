//! Systematic Cauchy Reed-Solomon over GF(256), primitive polynomial 0x11d.
//! Matrix coefficients match Hadoop 3.5 RSUtil.genCauchyMatrix (including RS-6-3).
use crate::{DataNodeError, Result};
use std::sync::OnceLock;
fn invalid(s: &str) -> DataNodeError {
    DataNodeError::InvalidMeta(s.into())
}
fn raw_mul(mut a: u8, mut b: u8) -> u8 {
    let mut out = 0;
    while b != 0 {
        if b & 1 != 0 {
            out ^= a;
        }
        let high = a & 0x80;
        a <<= 1;
        if high != 0 {
            a ^= 0x1d;
        }
        b >>= 1;
    }
    out
}
fn table() -> &'static [[u8; 256]; 256] {
    static TABLE: OnceLock<[[u8; 256]; 256]> = OnceLock::new();
    TABLE.get_or_init(|| {
        let mut rows = [[0; 256]; 256];
        for (a, row) in rows.iter_mut().enumerate() {
            for (b, value) in row.iter_mut().enumerate() {
                *value = raw_mul(a as u8, b as u8);
            }
        }
        rows
    })
}
fn mul(a: u8, b: u8) -> u8 {
    table()[a as usize][b as usize]
}
fn inverse(a: u8) -> u8 {
    let mut p = 1;
    let mut x = a;
    let mut n = 254;
    while n > 0 {
        if n & 1 != 0 {
            p = mul(p, x);
        }
        x = mul(x, x);
        n >>= 1;
    }
    p
}
fn add_scaled(out: &mut [u8], input: &[u8], coefficient: u8) {
    if coefficient == 0 {
        return;
    }
    let row = &table()[coefficient as usize];
    for (dst, &src) in out.iter_mut().zip(input) {
        *dst ^= row[src as usize];
    }
}
#[derive(Debug, Clone)]
pub struct ReedSolomon {
    data: usize,
    parity: usize,
    matrix: Vec<Vec<u8>>,
}
impl ReedSolomon {
    pub fn new(data: usize, parity: usize) -> Result<Self> {
        if data == 0 || parity == 0 || data > 32 || parity > 255 - data {
            return Err(invalid("invalid RS dimensions"));
        }
        let matrix = (0..data + parity)
            .map(|row| {
                (0..data)
                    .map(|col| {
                        if row < data {
                            u8::from(row == col)
                        } else {
                            inverse((row ^ col) as u8)
                        }
                    })
                    .collect()
            })
            .collect();
        Ok(Self {
            data,
            parity,
            matrix,
        })
    }
    pub fn rs_6_3() -> Self {
        Self::new(6, 3).expect("valid fixed policy")
    }
    pub fn data_units(&self) -> usize {
        self.data
    }
    pub fn parity_units(&self) -> usize {
        self.parity
    }
    pub fn encode(&self, data: &[Vec<u8>]) -> Result<Vec<Vec<u8>>> {
        if data.len() != self.data {
            return Err(invalid("wrong RS input count"));
        }
        let len = data[0].len();
        if data.iter().any(|d| d.len() != len) {
            return Err(invalid("unequal RS cell lengths"));
        }
        let mut parity = vec![vec![0; len]; self.parity];
        for (i, out) in parity.iter_mut().enumerate() {
            for (j, input) in data.iter().enumerate() {
                add_scaled(out, input, self.matrix[self.data + i][j]);
            }
        }
        Ok(parity)
    }
    pub fn reconstruct(&self, shards: &mut [Option<Vec<u8>>]) -> Result<()> {
        if shards.len() != self.data + self.parity {
            return Err(invalid("wrong RS shard count"));
        }
        let present: Vec<_> = shards
            .iter()
            .enumerate()
            .filter_map(|(i, s)| s.as_ref().map(|d| (i, d)))
            .collect();
        if present.len() < self.data {
            return Err(invalid("too many erased RS shards"));
        }
        let len = present[0].1.len();
        if present.iter().any(|(_, s)| s.len() != len) {
            return Err(invalid("unequal RS shard lengths"));
        }
        let selected = &present[..self.data];
        let mut rows: Vec<_> = selected
            .iter()
            .map(|(i, _)| self.matrix[*i].clone())
            .collect();
        let mut inv: Vec<Vec<u8>> = (0..self.data)
            .map(|i| (0..self.data).map(|j| u8::from(i == j)).collect())
            .collect();
        for col in 0..self.data {
            let pivot = (col..self.data)
                .find(|&r| rows[r][col] != 0)
                .ok_or_else(|| invalid("singular RS recovery matrix"))?;
            rows.swap(col, pivot);
            inv.swap(col, pivot);
            let scale = inverse(rows[col][col]);
            for j in 0..self.data {
                rows[col][j] = mul(rows[col][j], scale);
                inv[col][j] = mul(inv[col][j], scale);
            }
            for r in 0..self.data {
                if r == col {
                    continue;
                }
                let factor = rows[r][col];
                for j in 0..self.data {
                    rows[r][j] ^= mul(factor, rows[col][j]);
                    inv[r][j] ^= mul(factor, inv[col][j]);
                }
            }
        }
        let mut recovered = vec![];
        for (index, shard) in shards.iter().enumerate() {
            if shard.is_some() {
                continue;
            }
            let mut coefficients = vec![0; self.data];
            for (j, c) in coefficients.iter_mut().enumerate() {
                for (k, row) in inv.iter().enumerate() {
                    *c ^= mul(self.matrix[index][k], row[j]);
                }
            }
            let mut out = vec![0; len];
            for (j, (_, input)) in selected.iter().enumerate() {
                add_scaled(&mut out, input, coefficients[j]);
            }
            recovered.push((index, out));
        }
        for (index, data) in recovered {
            shards[index] = Some(data);
        }
        Ok(())
    }
    pub fn verify(&self, shards: &[Vec<u8>]) -> Result<bool> {
        if shards.len() != self.data + self.parity {
            return Err(invalid("wrong RS shard count"));
        }
        Ok(self.encode(&shards[..self.data])? == shards[self.data..])
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn matches_actual_hadoop_350_rs_raw_encoder_and_cauchy_matrix() {
        let reference = include_str!("../tests/fixtures/rs_6_3_hadoop350.hex");
        let mut lines = reference.lines();
        let hex = |bytes: &[u8]| bytes.iter().map(|b| format!("{b:02x}")).collect::<String>();
        let rs = ReedSolomon::rs_6_3();
        assert_eq!(
            hex(&rs.matrix.iter().flatten().copied().collect::<Vec<_>>()),
            lines.next().unwrap()
        );
        let data: Vec<Vec<u8>> = (0..6)
            .map(|r| (0..137).map(|i| ((r * 73 + i * 19) % 256) as u8).collect())
            .collect();
        for parity in rs.encode(&data).unwrap() {
            assert_eq!(hex(&parity), lines.next().unwrap());
        }
        assert!(lines.next().is_none());
    }
    #[test]
    fn every_three_of_nine_erasures_reconstruct_data_and_parity() {
        let rs = ReedSolomon::rs_6_3();
        let data: Vec<Vec<u8>> = (0..6)
            .map(|r| (0..137).map(|i| ((r * 73 + i * 19) % 256) as u8).collect())
            .collect();
        let mut all = data.clone();
        all.extend(rs.encode(&data).unwrap());
        assert!(rs.verify(&all).unwrap());
        for a in 0..9 {
            for b in a + 1..9 {
                for c in b + 1..9 {
                    let mut shards: Vec<_> = all.iter().cloned().map(Some).collect();
                    for i in [a, b, c] {
                        shards[i] = None;
                    }
                    rs.reconstruct(&mut shards).unwrap();
                    assert_eq!(
                        shards.into_iter().map(Option::unwrap).collect::<Vec<_>>(),
                        all
                    );
                }
            }
        }
        let mut bad = all.clone();
        bad[7][9] ^= 1;
        assert!(!rs.verify(&bad).unwrap());
        let mut lost: Vec<_> = all.into_iter().map(Some).collect();
        for shard in &mut lost[..4] {
            *shard = None;
        }
        assert!(rs.reconstruct(&mut lost).is_err());
    }
    #[test]
    fn empty_cells_and_invalid_dimensions_fail_safely() {
        let rs = ReedSolomon::rs_6_3();
        assert_eq!(rs.encode(&vec![vec![]; 6]).unwrap(), vec![vec![]; 3]);
        assert!(ReedSolomon::new(0, 3).is_err());
        assert!(ReedSolomon::new(6, 250).is_err());
        assert!(rs.encode(&[vec![1]]).is_err());
    }
}

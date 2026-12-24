//! Reed-Solomon RS(255, 223): 32 parity bytes repair any 16 bad bytes of a
//! 255-byte codeword.
//!
//! The field and generator are those of ISO/IEC 18004 (QR codes): GF(2^8)
//! modulo x^8 + x^4 + x^3 + x^2 + 1, with roots a^0 to a^31.

use std::sync::LazyLock;

pub(crate) const CODEWORD: usize = 255;
pub(crate) const MESSAGE: usize = 223;
const PARITY: usize = CODEWORD - MESSAGE;
const MAX_ERRORS: usize = PARITY >> 1;
/// The low bits of the field's polynomial.
const REDUCTION: u8 = 0x1D;

struct Field {
    /// Doubled, so a sum of two logarithms needs no reduction.
    exp: [u8; 512],
    log: [u8; 256],
}

static FIELD: LazyLock<Field> = LazyLock::new(|| {
    let (mut exp, mut log) = ([0; 512], [0; 256]);
    let mut x = 1_u8;
    for (index, entry) in exp.iter_mut().enumerate() {
        *entry = x;
        // The powers repeat from 255 on, and the first of each is the log.
        if let (Ok(power @ 0..=254), Some(l)) = (u8::try_from(index), log.get_mut(usize::from(x))) {
            *l = power;
        }
        x = (x << 1) ^ if x & 0x80 == 0 { 0 } else { REDUCTION };
    }
    Field { exp, log }
});

/// The parity register, as little-endian words: its first byte is the lowest.
type Register = [u64; PARITY >> 3];

/// For each feedback byte, what it adds to the register.
static ENCODER: LazyLock<[Register; 256]> = LazyLock::new(|| {
    let generator = generator(PARITY);
    let mut table = [[0; PARITY >> 3]; 256];
    for (feedback, row) in (0..=255).zip(table.iter_mut()) {
        let mut bytes = generator
            .iter()
            .skip(1)
            .map(|&coefficient| FIELD.mul(coefficient, feedback));
        for word in row.iter_mut() {
            *word = u64::from_le_bytes(std::array::from_fn(|_| bytes.next().unwrap_or(0)));
        }
    }
    table
});

impl Field {
    fn power(&self, n: usize) -> u8 {
        self.exp.get(n).copied().unwrap_or(0)
    }

    fn log(&self, a: u8) -> usize {
        usize::from(self.log.get(usize::from(a)).copied().unwrap_or(0))
    }

    fn mul(&self, a: u8, b: u8) -> u8 {
        if a == 0 || b == 0 {
            return 0;
        }
        self.power(self.log(a).saturating_add(self.log(b)))
    }

    /// `b` must not be 0.
    fn div(&self, a: u8, b: u8) -> u8 {
        if a == 0 {
            return 0;
        }
        self.power(self.log(a).saturating_add(255).saturating_sub(self.log(b)))
    }

    /// Evaluates a polynomial stored lowest degree first.
    fn eval(&self, poly: &[u8], x: u8) -> u8 {
        poly.iter().rev().fold(0, |sum, &c| self.mul(sum, x) ^ c)
    }
}

/// The monic generator polynomial, highest degree first.
fn generator(parity: usize) -> Vec<u8> {
    let mut poly = vec![1];
    for i in 0..parity {
        let root = FIELD.power(i);
        let mut next = poly.clone();
        next.push(0);
        for (slot, &c) in next.iter_mut().skip(1).zip(&poly) {
            *slot ^= FIELD.mul(c, root);
        }
        poly = next;
    }
    poly
}

/// Moves `register` one byte along, then adds the feedback.
fn step(table: &[Register; 256], register: &mut Register, byte: u8) {
    let [a, b, c, d] = *register;
    let [head, ..] = a.to_le_bytes();
    let [ta, tb, tc, td] = table
        .get(usize::from(byte ^ head))
        .copied()
        .unwrap_or_default();
    *register = [
        ((a >> 8) | (b << 56)) ^ ta,
        ((b >> 8) | (c << 56)) ^ tb,
        ((c >> 8) | (d << 56)) ^ tc,
        (d >> 8) ^ td,
    ];
}

/// The parity of a message of [`MESSAGE`] bytes.
pub(crate) fn encode(message: impl Iterator<Item = u8>) -> [u8; PARITY] {
    let table = &*ENCODER;
    let mut register = Register::default();
    message.for_each(|byte| step(table, &mut register, byte));
    let mut parity = register.into_iter().flat_map(u64::to_le_bytes);
    std::array::from_fn(|_| parity.next().unwrap_or(0))
}

/// Fills in the parity of `block`, a matrix whose `stripes` columns are
/// codewords. Row by row, as a column's next step waits for its last one.
pub(crate) fn encode_columns(block: &mut [u8], stripes: usize) {
    let table = &*ENCODER;
    let mut registers = vec![Register::default(); stripes];
    let (message, parity) = block.split_at_mut(MESSAGE.saturating_mul(stripes).min(block.len()));
    for row in message.chunks(stripes.max(1)) {
        for (register, &byte) in registers.iter_mut().zip(row) {
            step(table, register, byte);
        }
    }
    for (stripe, register) in registers.into_iter().enumerate() {
        let column = parity.iter_mut().skip(stripe).step_by(stripes.max(1));
        for (byte, p) in column.zip(register.into_iter().flat_map(u64::to_le_bytes)) {
            *byte = p;
        }
    }
}

fn syndromes(word: &[u8; CODEWORD]) -> [u8; PARITY] {
    let field = &*FIELD;
    let mut out = [0; PARITY];
    for (i, s) in out.iter_mut().enumerate() {
        let root = field.power(i);
        *s = word.iter().fold(0, |sum, &b| field.mul(sum, root) ^ b);
    }
    out
}

/// Berlekamp-Massey: the error locator and how many errors it locates.
fn locator(syndromes: &[u8; PARITY]) -> ([u8; PARITY + 1], usize) {
    let field = &*FIELD;
    let (mut current, mut previous) = ([0; PARITY + 1], [0; PARITY + 1]);
    if let (Some(c), Some(p)) = (current.first_mut(), previous.first_mut()) {
        (*c, *p) = (1, 1);
    }
    let (mut errors, mut shift, mut last_delta) = (0_usize, 1_usize, 1);
    for n in 0..PARITY {
        let delta = (0..=errors).fold(0, |delta, i| {
            let c = current.get(i).copied().unwrap_or(0);
            let s = syndromes.get(n.wrapping_sub(i)).copied().unwrap_or(0);
            delta ^ field.mul(c, s)
        });
        if delta == 0 {
            shift = shift.saturating_add(1);
            continue;
        }
        let scale = field.div(delta, last_delta);
        let before = current;
        for (c, &p) in current.iter_mut().skip(shift).zip(&previous) {
            *c ^= field.mul(scale, p);
        }
        if errors.saturating_mul(2) <= n {
            errors = n.saturating_add(1).saturating_sub(errors);
            previous = before;
            last_delta = delta;
            shift = 1;
        } else {
            shift = shift.saturating_add(1);
        }
    }
    (current, errors)
}

/// Corrects `word` in place, returning whether it now is a codeword. On
/// `false` it's unchanged. More than 16 bad bytes can also produce a wrong
/// codeword, so callers must check the result.
pub(crate) fn decode(word: &mut [u8; CODEWORD]) -> bool {
    let field = &*FIELD;
    let syndromes = syndromes(word);
    if syndromes.iter().all(|&s| s == 0) {
        return true;
    }
    let (locator, errors) = locator(&syndromes);
    if errors > MAX_ERRORS {
        return false;
    }

    // Forney: the evaluator is syndromes * locator mod x^PARITY, and the
    // locator's derivative keeps only its odd terms, in characteristic 2.
    let mut evaluator = [0; PARITY];
    for (i, &s) in syndromes.iter().enumerate() {
        for (e, &l) in evaluator.iter_mut().skip(i).zip(&locator) {
            *e ^= field.mul(s, l);
        }
    }
    let mut derivative = [0; PARITY + 1];
    for (d, &l) in derivative.iter_mut().zip(locator.iter().skip(1)).step_by(2) {
        *d = l;
    }

    let mut fixed = *word;
    let mut found = 0_usize;
    for (byte, degree) in fixed.iter_mut().zip((0..CODEWORD).rev()) {
        let inverse = field.power(255_usize.saturating_sub(degree));
        if field.eval(&locator, inverse) != 0 {
            continue;
        }
        let slope = field.eval(&derivative, inverse);
        if slope == 0 {
            return false;
        }
        let at = field.mul(field.power(degree), field.eval(&evaluator, inverse));
        *byte ^= field.div(at, slope);
        found = found.saturating_add(1);
    }
    if found != errors {
        return false;
    }
    *word = fixed;
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The worked example of a version 1-M symbol, whose 10 error correction
    /// bytes are the published ones for these 16 data bytes.
    #[test]
    fn matches_the_qr_code_example() {
        let data = [
            32, 91, 11, 120, 209, 114, 220, 77, 67, 64, 236, 17, 236, 17, 236, 17,
        ];
        let generator = generator(10);
        let mut rest = [data.as_slice(), &[0; 10]].concat();
        for i in 0..data.len() {
            let lead = rest[i];
            for (r, &g) in rest[i..].iter_mut().zip(&generator) {
                *r ^= FIELD.mul(lead, g);
            }
        }
        assert_eq!(
            rest[data.len()..],
            [196, 35, 39, 119, 235, 215, 231, 226, 93, 23]
        );
    }

    fn random_word() -> [u8; CODEWORD] {
        let mut word = [0; CODEWORD];
        rand::fill(&mut word[..MESSAGE]);
        let parity = encode(word.iter().take(MESSAGE).copied());
        word[MESSAGE..].copy_from_slice(&parity);
        word
    }

    #[test]
    fn repairs_up_to_the_limit() {
        for _ in 0..2000 {
            let word = random_word();
            let mut damaged = word;
            let count = rand::random_range(0..=MAX_ERRORS);
            for position in rand::seq::index::sample(&mut rand::rng(), CODEWORD, count) {
                damaged[position] ^= rand::random_range(1..=255);
            }
            assert!(decode(&mut damaged));
            assert_eq!(damaged, word);
        }
    }

    /// Past the limit the word stays as it was, or decodes to some other
    /// codeword, which is what the caller's checksum is for.
    #[test]
    fn past_the_limit_it_never_claims_a_non_codeword() {
        for _ in 0..500 {
            let mut word = random_word();
            let count = rand::random_range(MAX_ERRORS + 1..CODEWORD);
            for position in rand::seq::index::sample(&mut rand::rng(), CODEWORD, count) {
                word[position] ^= rand::random_range(1..=255);
            }
            let before = word;
            if decode(&mut word) {
                assert_eq!(syndromes(&word), [0; PARITY]);
            } else {
                assert_eq!(word, before);
            }
        }
    }
}

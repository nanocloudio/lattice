//! Document write transactions: the `KV_OP_TXN` that commits a document
//! together with its index entries.
//!
//! A creation compares each key it claims (the document's own, and every
//! unique index entry) absent. The store evaluates every comparison before
//! it applies any write, so two documents of one batch claiming the same
//! key would both compare it absent and the second would silently replace
//! the first: [`Txn::claim`] refuses a key the transaction has already
//! claimed.

use super::doc_exec::{doc_catalog, doc_ops, doc_tree};
use super::{models, types};
use doc_catalog::Descriptor;
use doc_ops::{index_values, OpError};
use doc_tree::Value;
use types::TXN_CMP_MOD_EQUAL;

/// The longest index entry key: keyspace prefix and model key.
const ENTRY_KEY: usize = 4 + models::DOCUMENT_KEY_MAX_LEN;

/// Why a write could not be staged.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StageError {
    /// The document, or what it would write, cannot be stored.
    Op(OpError),
    /// Another document of this transaction already claims the key.
    Taken,
}

impl StageError {
    /// The transaction does not fit its buffers.
    pub fn full() -> Self {
        StageError::Op(OpError::from(doc_tree::TreeError::Overflow))
    }
}

impl From<OpError> for StageError {
    fn from(e: OpError) -> Self {
        StageError::Op(e)
    }
}

/// Append `b` at `at`.
pub fn put(out: &mut [u8], at: &mut usize, b: &[u8]) -> Option<()> {
    let d = out.get_mut(*at..*at + b.len())?;
    d.copy_from_slice(b);
    *at += b.len();
    Some(())
}

/// `[keyspace:u32 BE][body]`, the model keyspace riding the user key.
pub fn kv_key(out: &mut [u8], keyspace: u32, body: &[u8]) -> Option<usize> {
    let n = 4 + body.len();
    let d = out.get_mut(..n)?;
    d[..4].copy_from_slice(&keyspace.to_be_bytes());
    d[4..].copy_from_slice(body);
    Some(n)
}

/// A `KV_OP_TXN` under construction: comparisons and the THEN branch,
/// assembled into the request body at the end — staged
/// (`KV_OP_TXN_STAGED`: each op's length a `u32`, so a put carries a
/// whole record), for the large-value layer to send as the `KV_OP_TXN`.
pub struct Txn<'a> {
    pub cmp: &'a mut [u8],
    pub cl: usize,
    pub cn: u16,
    pub ops: &'a mut [u8],
    pub ol: usize,
    pub on: u16,
}

impl<'a> Txn<'a> {
    pub fn new(cmp: &'a mut [u8], ops: &'a mut [u8]) -> Self {
        Txn {
            cmp,
            cl: 0,
            cn: 0,
            ops,
            ol: 0,
            on: 0,
        }
    }

    /// The key's mod revision must be `rev` (0: absent).
    pub fn cmp(&mut self, key: &[u8], rev: u64) -> Option<()> {
        let c = &mut *self.cmp;
        put(c, &mut self.cl, &[TXN_CMP_MOD_EQUAL])?;
        put(c, &mut self.cl, &(key.len() as u16).to_le_bytes())?;
        put(c, &mut self.cl, key)?;
        put(c, &mut self.cl, &rev.to_le_bytes())?;
        self.cn += 1;
        Some(())
    }

    /// Does a comparison name `key` already?
    fn compares(&self, key: &[u8]) -> bool {
        let mut rest = &self.cmp[..self.cl];
        while rest.len() >= 3 {
            let n = u16::from_le_bytes([rest[1], rest[2]]) as usize;
            if rest.get(3..3 + n) == Some(key) {
                return true;
            }
            rest = rest.get(3 + n + 8..).unwrap_or(&[]);
        }
        false
    }

    /// Take `key` for a document being created: it must be absent, and
    /// not taken by another document of this transaction.
    pub fn claim(&mut self, key: &[u8]) -> Result<(), StageError> {
        if self.compares(key) {
            return Err(StageError::Taken);
        }
        self.cmp(key, 0).ok_or(StageError::full())
    }

    /// Put the value made of `parts` at `key`.
    pub fn put(&mut self, key: &[u8], parts: &[&[u8]]) -> Option<()> {
        let o = &mut *self.ops;
        let vlen: usize = parts.iter().map(|p| p.len()).sum();
        let body = 2 + key.len() + 4 + vlen + 1 + 8;
        put(o, &mut self.ol, &[types::KV_OP_PUT])?;
        put(o, &mut self.ol, &u32::try_from(body).ok()?.to_le_bytes())?;
        put(o, &mut self.ol, &(key.len() as u16).to_le_bytes())?;
        put(o, &mut self.ol, key)?;
        put(o, &mut self.ol, &(vlen as u32).to_le_bytes())?;
        for part in parts {
            put(o, &mut self.ol, part)?;
        }
        put(o, &mut self.ol, &[0])?;
        put(o, &mut self.ol, &0u64.to_le_bytes())?;
        self.on += 1;
        Some(())
    }

    pub fn del(&mut self, key: &[u8]) -> Option<()> {
        let o = &mut *self.ops;
        put(o, &mut self.ol, &[types::KV_OP_DELETE])?;
        put(o, &mut self.ol, &((4 + key.len()) as u32).to_le_bytes())?;
        put(o, &mut self.ol, &1u16.to_le_bytes())?;
        put(o, &mut self.ol, &(key.len() as u16).to_le_bytes())?;
        put(o, &mut self.ol, key)?;
        self.on += 1;
        Some(())
    }

    /// The request body at `env[at..]`; its length.
    pub fn assemble(&self, env: &mut [u8], at: usize) -> Option<usize> {
        let mut p = at;
        put(env, &mut p, &self.cn.to_le_bytes())?;
        put(env, &mut p, &self.cmp[..self.cl])?;
        put(env, &mut p, &self.on.to_le_bytes())?;
        put(env, &mut p, &self.ops[..self.ol])?;
        put(env, &mut p, &0u16.to_le_bytes())?;
        Some(p - at)
    }
}

/// An index entry's KV key: a unique index's names its values alone (the
/// entry holds the document's id key), a plain index's adds the id key.
pub fn index_entry_key(
    out: &mut [u8],
    index: u32,
    values: &[u8],
    idk: Option<&[u8]>,
) -> Option<usize> {
    let mut body = [0u8; models::DOCUMENT_INDEX_KEY_MAX_LEN];
    let n = match idk {
        Some(id) => models::encode_document_index_key(&mut body, index, values, id)?,
        None => models::encode_document_index_prefix(&mut body, index, values)?,
    };
    kv_key(out, models::KS_DOCUMENT_INDEX, &body[..n])
}

/// Does `doc` carry the entry `values` under `ix`?
pub fn has_entry(ix: &doc_catalog::Index<'_>, doc: Option<Value<'_>>, values: &[u8]) -> bool {
    let Some(d) = doc else { return false };
    let mut found = false;
    let _ = index_values(ix, d, &mut |k| {
        found = k == values;
        !found
    });
    found
}

/// Keep every index of the collection in the transaction: the entries
/// `old` has and `new` lacks deleted, the ones `new` adds put — a unique
/// one claimed, so a value another document holds refuses the whole write.
pub fn txn_indexes(
    t: &mut Txn<'_>,
    desc: &Descriptor<'_>,
    old: Option<Value<'_>>,
    new: Option<Value<'_>>,
    idk: &[u8],
) -> Result<(), StageError> {
    for ix in desc.indexes() {
        let unique = ix.unique();
        let id = (!unique).then_some(idk);
        let mut r = Ok(());
        if let Some(o) = old {
            index_values(&ix, o, &mut |vals| {
                if !has_entry(&ix, new, vals) {
                    let mut k = [0u8; ENTRY_KEY];
                    r = index_entry_key(&mut k, ix.id, vals, id)
                        .and_then(|n| t.del(&k[..n]))
                        .ok_or(StageError::full());
                }
                r.is_ok()
            })?;
            r?;
        }
        if let Some(nw) = new {
            index_values(&ix, nw, &mut |vals| {
                if !has_entry(&ix, old, vals) {
                    let mut k = [0u8; ENTRY_KEY];
                    r = add_entry(t, &mut k, ix.id, vals, unique, idk);
                }
                r.is_ok()
            })?;
            r?;
        }
    }
    Ok(())
}

/// Put one index entry; `key` is room for its key.
pub fn add_entry(
    t: &mut Txn<'_>,
    key: &mut [u8],
    index: u32,
    values: &[u8],
    unique: bool,
    idk: &[u8],
) -> Result<(), StageError> {
    let n =
        index_entry_key(key, index, values, (!unique).then_some(idk)).ok_or(StageError::full())?;
    if unique {
        t.claim(&key[..n])?;
        t.put(&key[..n], &[idk]).ok_or(StageError::full())
    } else {
        t.put(&key[..n], &[]).ok_or(StageError::full())
    }
}

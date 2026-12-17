use super::*;
pub struct RuntimeReply {
    pub value: Value,
    pub data: Bytes,
}

impl RuntimeReply {
    pub fn bytes(&self, marker: &Value) -> Result<Bytes> {
        let n = index(&marker["$b"])?;
        let offset = index(&marker["$o"])?;
        let end = offset
            .checked_add(n)
            .filter(|&x| x <= self.data.len())
            .ok_or(INVALID)?;
        Ok(self.data.slice(offset..end))
    }
}

pub(super) fn index(value: &Value) -> Result<usize> {
    Ok(value.as_u64().ok_or(INVALID)?.try_into()?)
}

impl RuntimeReply {
    pub(crate) fn new(value: Value) -> Self {
        Self {
            value,
            data: Bytes::new(),
        }
    }
    pub(crate) fn part<'a>(marker: &Value, data: &'a [u8]) -> Result<&'a [u8]> {
        let n = index(&marker["$b"])?;
        let offset = marker.get("$o").map(index).transpose()?.unwrap_or(0);
        data.get(offset..offset.checked_add(n).ok_or(INVALID)?)
            .ok_or_else(|| INVALID.into())
    }
}

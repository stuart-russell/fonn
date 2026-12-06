use base64::{engine::general_purpose, Engine as _};

pub const GUILD_FOLDERS_FIELD: u32 = 14;
const FOLDERS_FIELD: u32 = 1;
const VERSIONS_FIELD: u32 = 1;
const DATA_VERSION_FIELD: u32 = 3;

const WIRE_VARINT: u8 = 0;
const WIRE_FIXED64: u8 = 1;
const WIRE_LEN: u8 = 2;
const WIRE_FIXED32: u8 = 5;

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct GuildFolder {
    pub id: Option<i64>,
    pub name: Option<String>,
    pub color: Option<u32>,
    pub guild_ids: Vec<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProtoError(pub String);

impl std::fmt::Display for ProtoError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl std::error::Error for ProtoError {}

pub fn decode_base64_settings(encoded: &str) -> Result<Vec<u8>, ProtoError> {
    general_purpose::STANDARD
        .decode(encoded)
        .map_err(|e| ProtoError(format!("base64 decode failed: {e}")))
}

pub fn decode_guild_folders(settings: &[u8]) -> Result<Option<Vec<GuildFolder>>, ProtoError> {
    let mut raw = None;
    for field in parse_fields(settings)? {
        if field.number == GUILD_FOLDERS_FIELD && field.wire_type == WIRE_LEN {
            raw = Some(field.value);
        }
    }
    let Some(bytes) = raw else {
        return Ok(None);
    };
    let mut folders = Vec::new();
    for field in parse_fields(bytes)? {
        if field.number == FOLDERS_FIELD && field.wire_type == WIRE_LEN {
            folders.push(decode_folder(field.value)?);
        }
    }
    Ok(Some(folders))
}

pub fn data_version(settings: &[u8]) -> Result<Option<u64>, ProtoError> {
    for field in parse_fields(settings)? {
        if field.number != VERSIONS_FIELD || field.wire_type != WIRE_LEN {
            continue;
        }
        for inner in parse_fields(field.value)? {
            if inner.number == DATA_VERSION_FIELD && inner.wire_type == WIRE_VARINT {
                let mut cursor = 0;
                return Ok(Some(read_varint(inner.value, &mut cursor)?));
            }
        }
    }
    Ok(None)
}

pub fn encode_guild_folders_patch(folders: &[GuildFolder]) -> Vec<u8> {
    let mut inner = Vec::new();
    for folder in folders {
        write_len_field(&mut inner, FOLDERS_FIELD, &encode_folder(folder));
    }
    let mut patch = Vec::new();
    write_len_field(&mut patch, GUILD_FOLDERS_FIELD, &inner);
    patch
}

fn decode_folder(bytes: &[u8]) -> Result<GuildFolder, ProtoError> {
    let mut folder = GuildFolder::default();
    for field in parse_fields(bytes)? {
        match (field.number, field.wire_type) {
            (1, WIRE_LEN) => {
                if field.value.len() % 8 != 0 {
                    return Err(ProtoError(
                        "guild id list is not a multiple of 8 bytes".into(),
                    ));
                }
                for chunk in field.value.as_chunks::<8>().0 {
                    folder.guild_ids.push(u64::from_le_bytes(*chunk));
                }
            }
            (1, WIRE_FIXED64) => {
                folder.guild_ids.push(u64::from_le_bytes(
                    field
                        .value
                        .try_into()
                        .map_err(|_| ProtoError("fixed64 field is truncated".into()))?,
                ));
            }
            (2, WIRE_LEN) => {
                folder.id = read_wrapper_varint(field.value)?.map(|value| value as i64);
            }
            (3, WIRE_LEN) => {
                folder.name = read_wrapper_string(field.value)?;
            }
            (4, WIRE_LEN) => {
                if let Some(value) = read_wrapper_varint(field.value)? {
                    folder.color = Some(
                        u32::try_from(value)
                            .map_err(|_| ProtoError("folder colour is out of range".into()))?,
                    );
                }
            }
            _ => {}
        }
    }
    Ok(folder)
}

fn read_wrapper_varint(bytes: &[u8]) -> Result<Option<u64>, ProtoError> {
    for field in parse_fields(bytes)? {
        if field.number == 1 && field.wire_type == WIRE_VARINT {
            let mut cursor = 0;
            return Ok(Some(read_varint(field.value, &mut cursor)?));
        }
    }
    Ok(None)
}

fn read_wrapper_string(bytes: &[u8]) -> Result<Option<String>, ProtoError> {
    for field in parse_fields(bytes)? {
        if field.number == 1 && field.wire_type == WIRE_LEN {
            let name = std::str::from_utf8(field.value)
                .map_err(|_| ProtoError("folder name is not valid UTF-8".into()))?;
            return Ok(Some(name.to_string()));
        }
    }
    Ok(None)
}

struct Field<'a> {
    number: u32,
    wire_type: u8,
    value: &'a [u8],
}

fn parse_fields(bytes: &[u8]) -> Result<Vec<Field<'_>>, ProtoError> {
    let mut fields = Vec::new();
    let mut cursor = 0;
    while cursor < bytes.len() {
        let key = read_varint(bytes, &mut cursor)?;
        let number = u32::try_from(key >> 3)
            .map_err(|_| ProtoError("field number does not fit in u32".into()))?;
        if number == 0 {
            return Err(ProtoError("field number zero is invalid".into()));
        }
        let wire_type = (key & 0x07) as u8;
        let value = match wire_type {
            WIRE_VARINT => {
                let start = cursor;
                read_varint(bytes, &mut cursor)?;
                &bytes[start..cursor]
            }
            WIRE_FIXED64 => {
                let end = cursor
                    .checked_add(8)
                    .filter(|end| *end <= bytes.len())
                    .ok_or_else(|| ProtoError("fixed64 field is truncated".into()))?;
                let value = &bytes[cursor..end];
                cursor = end;
                value
            }
            WIRE_LEN => {
                let length = usize::try_from(read_varint(bytes, &mut cursor)?)
                    .map_err(|_| ProtoError("length does not fit in usize".into()))?;
                let end = cursor
                    .checked_add(length)
                    .filter(|end| *end <= bytes.len())
                    .ok_or_else(|| ProtoError("length-delimited field is truncated".into()))?;
                let value = &bytes[cursor..end];
                cursor = end;
                value
            }
            WIRE_FIXED32 => {
                let end = cursor
                    .checked_add(4)
                    .filter(|end| *end <= bytes.len())
                    .ok_or_else(|| ProtoError("fixed32 field is truncated".into()))?;
                let value = &bytes[cursor..end];
                cursor = end;
                value
            }
            _ => return Err(ProtoError("unsupported protobuf wire type".into())),
        };
        fields.push(Field {
            number,
            wire_type,
            value,
        });
    }
    Ok(fields)
}

fn read_varint(bytes: &[u8], cursor: &mut usize) -> Result<u64, ProtoError> {
    let mut value = 0_u64;
    for shift in (0..=63).step_by(7) {
        let byte = *bytes
            .get(*cursor)
            .ok_or_else(|| ProtoError("varint is truncated".into()))?;
        *cursor += 1;
        value |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Ok(value);
        }
    }
    Err(ProtoError("varint is too long".into()))
}

fn encode_folder(folder: &GuildFolder) -> Vec<u8> {
    let mut bytes = Vec::new();
    if !folder.guild_ids.is_empty() {
        let mut ids = Vec::with_capacity(folder.guild_ids.len() * 8);
        for id in &folder.guild_ids {
            ids.extend_from_slice(&id.to_le_bytes());
        }
        write_len_field(&mut bytes, 1, &ids);
    }
    if let Some(id) = folder.id {
        write_len_field(&mut bytes, 2, &wrapper_varint(id as u64));
    }
    if let Some(name) = &folder.name {
        write_len_field(&mut bytes, 3, &wrapper_string(name));
    }
    if let Some(color) = folder.color {
        write_len_field(&mut bytes, 4, &wrapper_varint(u64::from(color)));
    }
    bytes
}

fn wrapper_varint(value: u64) -> Vec<u8> {
    let mut bytes = Vec::new();
    write_varint_field(&mut bytes, 1, value);
    bytes
}

fn wrapper_string(value: &str) -> Vec<u8> {
    let mut bytes = Vec::new();
    write_len_field(&mut bytes, 1, value.as_bytes());
    bytes
}

fn write_varint_field(bytes: &mut Vec<u8>, field: u32, value: u64) {
    write_varint(bytes, u64::from(field << 3));
    write_varint(bytes, value);
}

fn write_len_field(bytes: &mut Vec<u8>, field: u32, value: &[u8]) {
    write_varint(bytes, u64::from((field << 3) | u32::from(WIRE_LEN)));
    write_varint(bytes, value.len() as u64);
    bytes.extend_from_slice(value);
}

fn write_varint(bytes: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        bytes.push((value as u8) | 0x80);
        value >>= 7;
    }
    bytes.push(value as u8);
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_folders() -> Vec<GuildFolder> {
        vec![
            GuildFolder {
                id: Some(-1),
                name: Some("Work".into()),
                color: Some(0x5865F2),
                guild_ids: vec![111, 222],
            },
            GuildFolder {
                id: None,
                name: None,
                color: None,
                guild_ids: vec![333],
            },
        ]
    }

    #[test]
    fn encode_decode_round_trip() {
        let folders = sample_folders();
        let patch = encode_guild_folders_patch(&folders);
        let decoded = decode_guild_folders(&patch).unwrap();
        assert_eq!(decoded, Some(folders));
    }

    #[test]
    fn base64_round_trip() {
        let patch = encode_guild_folders_patch(&sample_folders());
        let encoded = general_purpose::STANDARD.encode(&patch);
        let bytes = decode_base64_settings(&encoded).unwrap();
        assert_eq!(bytes, patch);
    }

    #[test]
    fn encoded_guild_ids_are_packed() {
        let patch = encode_guild_folders_patch(&sample_folders());
        let folders_bytes = match parse_fields(&patch).unwrap().into_iter().next() {
            Some(field) => field.value,
            None => panic!("patch should contain the folders field"),
        };
        let folder = parse_fields(folders_bytes)
            .unwrap()
            .into_iter()
            .next()
            .unwrap();
        let ids: Vec<_> = parse_fields(folder.value)
            .unwrap()
            .into_iter()
            .filter(|field| field.number == 1)
            .collect();
        assert_eq!(ids.len(), 1);
        assert_eq!(ids[0].wire_type, WIRE_LEN);
        assert_eq!(ids[0].value.len(), 16);
    }

    #[test]
    fn unpacked_guild_ids_are_accepted() {
        let mut folder = Vec::new();
        for id in [111_u64, 222] {
            write_varint(&mut folder, (1_u64 << 3) | u64::from(WIRE_FIXED64));
            folder.extend_from_slice(&id.to_le_bytes());
        }
        let mut folders = Vec::new();
        write_len_field(&mut folders, 1, &folder);
        let mut settings = Vec::new();
        write_len_field(&mut settings, GUILD_FOLDERS_FIELD, &folders);

        let decoded = decode_guild_folders(&settings).unwrap().unwrap();
        assert_eq!(decoded.len(), 1);
        assert_eq!(decoded[0].guild_ids, vec![111, 222]);
    }

    #[test]
    fn unknown_fields_are_skipped() {
        let mut folders_payload = Vec::new();
        for folder in &sample_folders() {
            let mut encoded = encode_folder(folder);
            write_len_field(&mut encoded, 77, b"unknown");
            write_varint_field(&mut encoded, 78, 5);
            write_len_field(&mut folders_payload, FOLDERS_FIELD, &encoded);
        }
        write_varint_field(&mut folders_payload, 9, 3);
        let mut settings = Vec::new();
        write_len_field(&mut settings, GUILD_FOLDERS_FIELD, &folders_payload);
        write_len_field(&mut settings, 123, b"ignored");

        assert_eq!(
            decode_guild_folders(&settings).unwrap(),
            Some(sample_folders())
        );
    }

    #[test]
    fn absent_field_returns_none() {
        let mut settings = Vec::new();
        write_varint_field(&mut settings, 3, 1);
        assert_eq!(decode_guild_folders(&settings).unwrap(), None);
    }

    #[test]
    fn empty_folders_field_is_empty_list() {
        let mut settings = Vec::new();
        write_len_field(&mut settings, GUILD_FOLDERS_FIELD, &[]);
        assert_eq!(decode_guild_folders(&settings).unwrap(), Some(Vec::new()));
    }

    #[test]
    fn truncated_length_field_errors() {
        let mut settings = Vec::new();
        write_varint(&mut settings, u64::from((GUILD_FOLDERS_FIELD << 3) | 2));
        write_varint(&mut settings, 64);
        settings.extend_from_slice(b"short");
        assert!(decode_guild_folders(&settings).is_err());
    }

    #[test]
    fn truncated_varint_errors() {
        let settings = [0x80];
        assert!(decode_guild_folders(&settings).is_err());
    }

    #[test]
    fn unsupported_wire_type_errors() {
        let mut settings = Vec::new();
        write_varint(&mut settings, (1_u64 << 3) | 3);
        assert!(decode_guild_folders(&settings).is_err());
    }

    #[test]
    fn invalid_base64_errors() {
        assert!(decode_base64_settings("not base64!!").is_err());
    }

    #[test]
    fn invalid_utf8_name_errors() {
        let mut name = Vec::new();
        write_len_field(&mut name, 1, &[0xff, 0xfe]);
        let mut folder = Vec::new();
        write_len_field(&mut folder, 3, &name);
        let mut folders = Vec::new();
        write_len_field(&mut folders, 1, &folder);
        let mut settings = Vec::new();
        write_len_field(&mut settings, GUILD_FOLDERS_FIELD, &folders);
        assert!(decode_guild_folders(&settings).is_err());
    }

    #[test]
    fn data_version_extracted() {
        let mut versions = Vec::new();
        write_varint_field(&mut versions, DATA_VERSION_FIELD, 42);
        write_varint_field(&mut versions, 1, 9);
        let mut settings = Vec::new();
        write_len_field(&mut settings, VERSIONS_FIELD, &versions);
        write_len_field(&mut settings, GUILD_FOLDERS_FIELD, &[]);

        assert_eq!(data_version(&settings).unwrap(), Some(42));
    }

    #[test]
    fn data_version_absent_is_none() {
        let patch = encode_guild_folders_patch(&sample_folders());
        assert_eq!(data_version(&patch).unwrap(), None);
    }
}

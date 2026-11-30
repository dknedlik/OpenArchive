use std::io::{Cursor, Read};

use crate::error::{OpenArchiveError, ParserError};

#[derive(Debug)]
pub(super) enum ChatGptPayloadShape<'a> {
    RawJson {
        bytes: &'a [u8],
    },
    Zip {
        zip_bytes: &'a [u8],
        conversations_json: Vec<u8>,
    },
}

pub fn is_chatgpt_sharded_conversations_filename(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    lower
        .strip_prefix("conversations-")
        .and_then(|rest| rest.strip_suffix(".json"))
        .is_some_and(|digits| !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()))
}

pub fn is_chatgpt_conversations_filename(name: &str) -> bool {
    name.eq_ignore_ascii_case("conversations.json")
        || is_chatgpt_sharded_conversations_filename(name)
}

pub fn chatgpt_shard_sort_key(name: &str) -> (u64, &str) {
    let lower = name.to_ascii_lowercase();
    let index = lower
        .strip_prefix("conversations-")
        .and_then(|rest| rest.strip_suffix(".json"))
        .and_then(|digits| digits.parse::<u64>().ok())
        .unwrap_or(u64::MAX);
    (index, name)
}

pub fn looks_like_chatgpt_zip(bytes: &[u8]) -> bool {
    if bytes.len() < 4 || bytes[0..4] != *b"PK\x03\x04" {
        return false;
    }

    let reader = Cursor::new(bytes);
    let Ok(mut archive) = zip::ZipArchive::new(reader) else {
        return false;
    };

    for index in 0..archive.len() {
        let Ok(file) = archive.by_index(index) else {
            continue;
        };
        if file.is_dir() {
            continue;
        }
        let name = file.name();
        if is_chatgpt_conversations_filename(name) {
            return true;
        }
        if std::path::Path::new(name)
            .file_name()
            .and_then(|n| n.to_str())
            .is_some_and(is_chatgpt_conversations_filename)
        {
            return true;
        }
    }

    false
}

pub(super) fn sniff_chatgpt_payload(
    bytes: &[u8],
) -> Result<ChatGptPayloadShape<'_>, OpenArchiveError> {
    if bytes.len() < 4 || bytes[0..4] != *b"PK\x03\x04" {
        return Ok(ChatGptPayloadShape::RawJson { bytes });
    }

    let reader = Cursor::new(bytes);
    let mut archive =
        zip::ZipArchive::new(reader).map_err(|e| ParserError::UnsupportedPayload {
            detail: format!("corrupt zip archive: {e}"),
        })?;

    for index in 0..archive.len() {
        let mut file = archive
            .by_index(index)
            .map_err(|e| ParserError::UnsupportedPayload {
                detail: format!("failed to read zip entry {index}: {e}"),
            })?;
        if !file.is_dir() && file.name().eq_ignore_ascii_case("conversations.json") {
            let mut conversations_json = Vec::new();
            file.read_to_end(&mut conversations_json).map_err(|e| {
                ParserError::UnsupportedPayload {
                    detail: format!("failed to read conversations.json from zip: {e}"),
                }
            })?;
            return Ok(ChatGptPayloadShape::Zip {
                zip_bytes: bytes,
                conversations_json,
            });
        }
    }

    for index in 0..archive.len() {
        let mut file = archive
            .by_index(index)
            .map_err(|e| ParserError::UnsupportedPayload {
                detail: format!("failed to read zip entry {index}: {e}"),
            })?;
        let basename_matches = !file.is_dir()
            && std::path::Path::new(file.name())
                .file_name()
                .map(|name| name.eq_ignore_ascii_case("conversations.json"))
                .unwrap_or(false);
        if basename_matches {
            let mut conversations_json = Vec::new();
            file.read_to_end(&mut conversations_json).map_err(|e| {
                ParserError::UnsupportedPayload {
                    detail: format!("failed to read conversations.json from zip: {e}"),
                }
            })?;
            return Ok(ChatGptPayloadShape::Zip {
                zip_bytes: bytes,
                conversations_json,
            });
        }
    }

    let mut root_shards: Vec<(usize, String, u64)> = Vec::new();
    let mut nested_shards: Vec<(usize, String, u64)> = Vec::new();
    for index in 0..archive.len() {
        let file = archive
            .by_index(index)
            .map_err(|e| ParserError::UnsupportedPayload {
                detail: format!("failed to read zip entry {index}: {e}"),
            })?;
        if file.is_dir() {
            continue;
        }
        let name = file.name().to_string();
        if is_chatgpt_sharded_conversations_filename(&name) {
            let sort_num = chatgpt_shard_sort_key(&name).0;
            root_shards.push((index, name, sort_num));
        } else if let Some(basename) = std::path::Path::new(&name)
            .file_name()
            .and_then(|n| n.to_str())
        {
            if is_chatgpt_sharded_conversations_filename(basename) {
                let sort_num = chatgpt_shard_sort_key(basename).0;
                nested_shards.push((index, name, sort_num));
            }
        }
    }

    let mut shards = if !root_shards.is_empty() {
        root_shards
    } else {
        nested_shards
    };
    if !shards.is_empty() {
        shards.sort_by(|left, right| left.2.cmp(&right.2).then_with(|| left.1.cmp(&right.1)));
        let mut combined: Vec<serde_json::Value> = Vec::new();
        for (index, name, _) in shards {
            let mut file =
                archive
                    .by_index(index)
                    .map_err(|e| ParserError::UnsupportedPayload {
                        detail: format!("failed to read zip entry {index}: {e}"),
                    })?;
            let mut shard_bytes = Vec::new();
            file.read_to_end(&mut shard_bytes)
                .map_err(|e| ParserError::UnsupportedPayload {
                    detail: format!("failed to read {name} from zip: {e}"),
                })?;
            let entries: Vec<serde_json::Value> =
                serde_json::from_slice(&shard_bytes).map_err(|e| {
                    ParserError::UnsupportedPayload {
                        detail: format!("failed to parse {name} as JSON array: {e}"),
                    }
                })?;
            combined.extend(entries);
        }
        let conversations_json =
            serde_json::to_vec(&combined).map_err(|e| ParserError::UnsupportedPayload {
                detail: format!("failed to merge sharded conversations JSON: {e}"),
            })?;
        return Ok(ChatGptPayloadShape::Zip {
            zip_bytes: bytes,
            conversations_json,
        });
    }

    Err(ParserError::UnsupportedPayload {
        detail: "chatgpt zip missing conversations.json or conversations-NNN.json shards"
            .to_string(),
    }
    .into())
}

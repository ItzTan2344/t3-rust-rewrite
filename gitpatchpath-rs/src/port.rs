//! The Rust port of `packages/shared/src/gitPatchPath.ts`.

#![forbid(unsafe_code)]

const QUOTE: char = '"';
const DELETE_CHARACTER: u32 = 0x7f;
const LOWEST_PRINTABLE: u32 = 0x20;
const BACKSLASH: u8 = 0x5c;

fn escape_by_character(c: char) -> Option<&'static str> {
    Some(match c {
        '"' => "\\\"",
        '\\' => "\\\\",
        '\u{7}' => "\\a",
        '\u{8}' => "\\b",
        '\t' => "\\t",
        '\n' => "\\n",
        '\u{b}' => "\\v",
        '\u{c}' => "\\f",
        '\r' => "\\r",
        _ => return None,
    })
}

fn character_by_escape(c: char) -> Option<u8> {
    Some(match c {
        '"' => 0x22,
        '\\' => 0x5c,
        'a' => 0x07,
        'b' => 0x08,
        'f' => 0x0c,
        'n' => 0x0a,
        'r' => 0x0d,
        't' => 0x09,
        'v' => 0x0b,
        _ => return None,
    })
}

/// Port of `quoteGitPatchPath` (`packages/shared/src/gitPatchPath.ts:37`).
pub fn quote_git_patch_path(path: String) -> Result<String, String> {
    let mut body = String::new();
    let mut quoting = false;
    for c in path.chars() {
        if let Some(escape) = escape_by_character(c) {
            body.push_str(escape);
            quoting = true;
            continue;
        }
        let code = u32::from(c);
        if code < LOWEST_PRINTABLE || code == DELETE_CHARACTER {
            body.push_str(&format!("\\{code:03o}"));
            quoting = true;
            continue;
        }
        body.push(c);
    }
    Ok(if quoting {
        format!("{QUOTE}{body}{QUOTE}")
    } else {
        path
    })
}

// Octal escapes represent bytes; rejoin before UTF-8 decoding.
fn unescape_body(body: &str) -> String {
    if !body.contains('\\') {
        return body.to_string();
    }
    let mut bytes: Vec<u8> = Vec::new();
    let chars: Vec<char> = body.chars().collect();
    let mut at = 0;
    while at < chars.len() {
        let c = chars[at];
        if c != '\\' {
            let mut buf = [0; 4];
            bytes.extend_from_slice(c.encode_utf8(&mut buf).as_bytes());
            at += 1;
            continue;
        }
        let Some(&escaped) = chars.get(at + 1) else {
            bytes.push(BACKSLASH);
            break;
        };
        if let Some(named) = character_by_escape(escaped) {
            bytes.push(named);
            at += 2;
            continue;
        }
        // Octal digits are ASCII, so three chars here are the original's three UTF-16 units.
        let octal: String = chars.iter().skip(at + 1).take(3).collect();
        if octal.len() == 3 && octal.bytes().all(|b| (b'0'..=b'7').contains(&b)) {
            // Up to 0o777: JS keeps the low 8 bits when it stores this in a Uint8Array.
            let value = u32::from_str_radix(&octal, 8).unwrap_or(0);
            bytes.push((value & 0xff) as u8);
            at += 4;
            continue;
        }
        let mut buf = [0; 4];
        bytes.extend_from_slice(escaped.encode_utf8(&mut buf).as_bytes());
        at += 2;
    }
    // TextDecoder("utf-8", { ignoreBOM: true }): maximal-subpart U+FFFD replacement, BOM kept.
    String::from_utf8_lossy(&bytes).into_owned()
}

/// Port of `unquoteGitPatchPath` (`packages/shared/src/gitPatchPath.ts:99`).
pub fn unquote_git_patch_path(token: String) -> Result<String, String> {
    let quoted =
        token.encode_utf16().count() >= 2 && token.starts_with(QUOTE) && token.ends_with(QUOTE);
    Ok(if quoted {
        unescape_body(&token[1..token.len() - 1])
    } else {
        unescape_body(&token)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn octal_escapes_rejoin_utf8_bytes() {
        assert_eq!(
            unquote_git_patch_path(r#""caf\303\251""#.into()),
            Ok("café".into())
        );
        assert_eq!(
            quote_git_patch_path("a\u{1}".into()),
            Ok(r#""a\001""#.into())
        );
    }
}

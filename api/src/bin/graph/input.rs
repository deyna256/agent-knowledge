use super::Error;
use serde::Deserialize;

#[derive(Deserialize)]
pub struct Fragment {
    pub text: String,
    pub section: String,
}

#[derive(PartialEq)]
enum State {
    Array,
    First,
    Item,
    Comma,
    End,
}

pub struct Fragments {
    state: State,
    row: Vec<u8>,
    depth: usize,
    quoted: bool,
    escaped: bool,
}
impl Default for Fragments {
    fn default() -> Self {
        Self {
            state: State::Array,
            row: Vec::new(),
            depth: 0,
            quoted: false,
            escaped: false,
        }
    }
}
impl Fragments {
    // Keep one JSON object across network frames, including split strings and UTF-8.
    pub fn next(
        &mut self,
        bytes: &mut std::slice::Iter<'_, u8>,
    ) -> Result<Option<Fragment>, Error> {
        for &b in bytes {
            if self.depth == 0 {
                if matches!(b, b' ' | b'\t' | b'\n' | b'\r') {
                    continue;
                }
                self.state = match (&self.state, b) {
                    (State::Array, b'[') => State::First,
                    (State::First | State::Comma, b']') => State::End,
                    (State::Comma, b',') => State::Item,
                    (State::First | State::Item, b'{') => {
                        self.depth = 1;
                        self.row.push(b);
                        State::Comma
                    }
                    _ => return Err(Error::Input),
                };
            } else {
                if self.row.len() == 64 * 1024 {
                    return Err(Error::Input);
                }
                self.row.push(b);
                if self.escaped {
                    self.escaped = false
                } else if self.quoted && b == b'\\' {
                    self.escaped = true
                } else if b == b'"' {
                    self.quoted = !self.quoted
                } else if !self.quoted {
                    match b {
                        b'{' => self.depth += 1,
                        b'}' => {
                            self.depth -= 1;
                            if self.depth == 0 {
                                let parsed =
                                    serde_json::from_slice(&self.row).map_err(|_| Error::Input)?;
                                self.row.clear();
                                return Ok(Some(parsed));
                            }
                        }
                        _ => (),
                    }
                }
            }
        }
        Ok(None)
    }
    pub fn finish(&self) -> Result<(), Error> {
        if self.state == State::End && self.depth == 0 {
            Ok(())
        } else {
            Err(Error::Input)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn decode(data: &[u8]) -> Result<Vec<Fragment>, Error> {
        let mut stream = Fragments::default();
        let mut out = Vec::new();
        for frame in data.chunks(1) {
            if let Some(row) = stream.next(&mut frame.iter())? {
                out.push(row);
            }
        }
        stream.finish()?;
        Ok(out)
    }

    #[test]
    fn validates_rows_and_preserves_strings_across_frames() {
        let text = "ёж 🎓 ] } \" \\";
        let rows = serde_json::json!([{"text":text, "section":""}]);
        assert_eq!(decode(rows.to_string().as_bytes()).unwrap()[0].text, text);
        for invalid in [
            "[]!",
            "[{},]",
            "[null]",
            "[{\"text\":\"a\"}]",
            "[",
            "[{\"section\":\"\",\"text\":\"a\"},]",
        ] {
            assert!(decode(invalid.as_bytes()).is_err(), "{invalid}");
        }
        let large = serde_json::json!([{"text":"x".repeat(65536), "section":""}]);
        assert!(decode(large.to_string().as_bytes()).is_err());
    }
}

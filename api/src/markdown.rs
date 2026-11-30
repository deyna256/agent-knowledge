use anyhow::{Result, ensure};
use pulldown_cmark::{Event, Options, Parser, Tag};
use scraper::{ElementRef, Html, Node};
use serde::{
    Serialize,
    ser::{SerializeSeq, Serializer},
};
use sha2::{Digest, Sha256};
use std::{
    fs::File,
    io::{Read, Write},
    path::Path,
};

#[derive(Serialize)]
pub struct Fragment<'a> {
    text: &'a str,
    section: &'a str,
}

fn append(body: &mut String, part: &str) {
    let part = part.trim();
    if !part.is_empty() {
        if !body.is_empty() {
            body.push(' ');
        }
        body.push_str(part);
    }
}

struct Document<'a> {
    headings: Vec<(u8, String)>,
    section: String,
    emit: &'a mut dyn FnMut(Fragment) -> Result<()>,
    count: usize,
}
impl Document<'_> {
    fn block(&mut self, level: u8, text: &str) -> Result<()> {
        if level != 0 {
            self.headings.retain(|(n, _)| *n < level);
            self.headings
                .push((level, text.chars().take(256).collect()));
            self.section = self
                .headings
                .iter()
                .map(|(_, s)| s.as_str())
                .collect::<Vec<_>>()
                .join(" / ");
        }
        let mut rest = text.trim();
        while !rest.is_empty() {
            let end = rest.char_indices().nth(480).map_or(rest.len(), |(i, _)| i);
            let cut = if rest[end..]
                .chars()
                .next()
                .is_some_and(|c| !c.is_whitespace())
            {
                rest[..end].rfind(char::is_whitespace).unwrap_or(end)
            } else {
                end
            };
            (self.emit)(Fragment {
                text: rest[..cut].trim_end(),
                section: &self.section,
            })?;
            self.count += 1;
            rest = rest[cut..].trim_start();
        }
        Ok(())
    }

    fn html(&mut self, raw: &str) -> Result<()> {
        let html = Html::parse_fragment(raw);
        for node in html.root_element().children() {
            if let Some(root) = ElementRef::wrap(node) {
                let mut body = String::new();
                let mut alt = String::new();
                for n in root.descendants() {
                    if n.ancestors()
                        .filter_map(ElementRef::wrap)
                        .any(|e| hidden(e.value().name()))
                    {
                        continue;
                    }
                    if let Node::Text(t) = n.value() {
                        append(&mut body, t);
                    }
                    if let Some(img) = ElementRef::wrap(n).and_then(|e| e.value().attr("alt")) {
                        append(&mut alt, img);
                    }
                }
                let level = match root.value().name() {
                    "h1" => 1,
                    "h2" => 2,
                    "h3" => 3,
                    "h4" => 4,
                    "h5" => 5,
                    "h6" => 6,
                    _ => 0,
                };
                self.block(level, if body.is_empty() { &alt } else { &body })?;
            } else if let Node::Text(t) = node.value() {
                self.block(0, t)?;
            }
        }
        Ok(())
    }
}
fn hidden(name: &str) -> bool {
    matches!(name, "script" | "style" | "svg" | "object" | "iframe")
}

pub fn write_json(text: &str, output: impl Write) -> Result<()> {
    let mut serializer = serde_json::Serializer::new(output);
    let mut array = serializer.serialize_seq(None)?;
    fragments(text, &mut |fragment| {
        array.serialize_element(&fragment)?;
        Ok(())
    })?;
    array.end()?;
    Ok(())
}

fn fragments(text: &str, emit: &mut dyn FnMut(Fragment) -> Result<()>) -> Result<()> {
    let mut doc = Document {
        headings: vec![],
        section: String::new(),
        emit,
        count: 0,
    };
    let (mut body, mut run, mut raw, mut alt) =
        (String::new(), String::new(), String::new(), String::new());
    let (mut depth, mut level, mut image, mut hidden_depth) = (0usize, 0, false, 0usize);
    for event in Parser::new_ext(text, Options::ENABLE_TABLES) {
        match event {
            Event::Text(t) if hidden_depth == 0 => {
                if image {
                    alt.push_str(&t)
                } else {
                    run.push_str(&t)
                }
            }
            Event::SoftBreak => run.push('\n'),
            Event::Html(t) => raw.push_str(&t),
            other => {
                append(&mut body, &run);
                run.clear();
                match other {
                    Event::Start(tag) => {
                        if depth == 0 {
                            level = if let Tag::Heading { level, .. } = tag {
                                level as u8
                            } else {
                                0
                            };
                        }
                        if matches!(tag, Tag::Image { .. }) {
                            image = true;
                        }
                        depth += 1;
                    }
                    Event::End(end) => {
                        if end == pulldown_cmark::TagEnd::Image {
                            image = false;
                        }
                        depth -= 1;
                        if depth == 0 {
                            if !raw.is_empty() {
                                doc.html(&raw)?;
                                raw.clear();
                            }
                            doc.block(level, if body.is_empty() { &alt } else { &body })?;
                            body.clear();
                            alt.clear();
                        }
                    }
                    Event::InlineHtml(tag) => {
                        let s = tag.trim_start_matches('<');
                        let name = s
                            .trim_start_matches('/')
                            .split(|c: char| !c.is_ascii_alphanumeric())
                            .next()
                            .unwrap_or("")
                            .to_ascii_lowercase();
                        if hidden(&name) {
                            if s.starts_with('/') {
                                hidden_depth = hidden_depth.saturating_sub(1);
                            } else if !s.trim_end().ends_with("/>") {
                                hidden_depth += 1;
                            }
                        }
                    }
                    Event::Code(t) if hidden_depth == 0 => append(&mut body, &t),
                    _ => {}
                }
            }
        }
    }
    ensure!(doc.count > 0, "no readable text");
    Ok(())
}

pub fn local_bytes(root: &Path, source: &str, limit: usize) -> Result<Vec<u8>> {
    let root = root.canonicalize()?;
    let path = root.join(source).canonicalize()?;
    ensure!(
        path.starts_with(&root) && path.is_file(),
        "source unavailable"
    );
    let file = File::open(path)?;
    let length = file.metadata()?.len();
    ensure!(length <= limit as u64, "file too large");
    let mut bytes = Vec::with_capacity(length as usize + 1);
    file.take(limit as u64 + 1).read_to_end(&mut bytes)?;
    ensure!(bytes.len() <= limit, "file too large");
    Ok(bytes)
}

pub fn write_verified(bytes: &[u8], digest: &str, output: impl Write) -> Result<()> {
    ensure!(
        format!("{:x}", Sha256::digest(bytes)) == digest,
        "digest mismatch"
    );
    write_json(
        std::str::from_utf8(bytes.strip_prefix(&[0xef, 0xbb, 0xbf]).unwrap_or(bytes))?,
        output,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    #[test]
    fn sections_positions_and_unicode_boundaries() -> Result<()> {
        let repeated = "я".repeat(480);
        let source = format!(
            "# A\n\n<!-- hidden -->\n\n## B\n\n![plot](p.png)\n\n<script>private</script>\n\n{repeated}я\n\n# C\n\nlast"
        );
        let mut rows = Vec::new();
        fragments(&source, &mut |f| {
            rows.push(json!([f.text, f.section]));
            Ok(())
        })?;
        assert_eq!(
            Value::Array(rows),
            json!([
                ["A", "A"],
                ["B", "A / B"],
                ["plot", "A / B"],
                [repeated, "A / B"],
                ["я", "A / B"],
                ["C", "C"],
                ["last", "C"]
            ])
        );
        Ok(())
    }

    #[test]
    fn preserves_literal_code_and_visible_html() -> Result<()> {
        let source = "<h2>Data</h2>\n\n<table><tr><td>A</td><td>B</td></tr></table>\n\n```html\n<script>literal</script> &amp;\n```";
        let mut rows = Vec::new();
        fragments(source, &mut |f| {
            rows.push((f.text.to_string(), f.section.to_string()));
            Ok(())
        })?;
        assert_eq!(
            rows,
            ["Data", "A B", "<script>literal</script> &amp;"].map(|s| (s.into(), "Data".into()))
        );
        Ok(())
    }

    #[test]
    fn rejects_invalid_sources_before_indexing() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let root = temp.path().join("sources");
        std::fs::create_dir(&root)?;
        let outside = temp.path().join("private.md");
        std::fs::write(&outside, "secret")?;
        assert!(local_bytes(&root, "../private.md", 8).is_err());
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(outside, root.join("link.md"))?;
            assert!(local_bytes(&root, "link.md", 8).is_err());
        }
        File::create(root.join("big.md"))?.set_len(9)?;
        assert!(local_bytes(&root, "big.md", 8).is_err());
        assert_eq!(local_bytes(&root, "big.md", 9)?.len(), 9);
        let data = [0xff];
        assert!(write_verified(&data, &format!("{:x}", Sha256::digest(data)), Vec::new()).is_err());
        Ok(())
    }
}

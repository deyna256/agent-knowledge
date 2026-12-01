use anyhow::{Result, ensure};
use memmap2::Mmap;
use pulldown_cmark::{Event, Options, Parser, Tag};
use scraper::{ElementRef, Html, Node};
use serde::{
    Serialize,
    ser::{SerializeSeq, Serializer},
};
use std::io::{BufRead, BufReader, Read, Seek};
use std::{fs::File, io::Write, path::Path};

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
        self.pieces(text, true)?;
        Ok(())
    }

    // Keep the undecided tail until the next UTF-8 character or the end of the block.
    fn pieces<'b>(&mut self, text: &'b str, complete: bool) -> Result<&'b str> {
        let mut rest = text.trim_start();
        while !rest.is_empty() {
            let next = rest.char_indices().nth(480);
            if next.is_none() && !complete {
                return Ok(rest);
            }
            let end = next.map_or(rest.len(), |(i, _)| i);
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
        Ok(rest)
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

// Converted documents commonly consist of standalone headings and paragraphs.
// If any line requires cross-paragraph CommonMark context, discard the tentative
// output and parse the entire verified snapshot with the original grammar.
#[derive(Clone, Copy)]
pub enum Mode {
    Lines,
    Blocks,
    Flat,
    Document,
}
pub fn write_file(mut file: &File, output: impl Write, mode: Mode) -> Result<bool> {
    file.rewind()?;
    let mut serializer = serde_json::Serializer::new(output);
    let mut array = serializer.serialize_seq(None)?;
    let mut emit = |fragment: Fragment<'_>| {
        array.serialize_element(&fragment)?;
        Ok(())
    };
    let mut doc = Document {
        headings: vec![],
        section: String::new(),
        emit: &mut emit,
        count: 0,
    };
    match mode {
        Mode::Lines => {
            if !standalone_lines(BufReader::new(file), &mut doc)? {
                return Ok(false);
            }
        }
        Mode::Blocks => {
            if !independent_blocks(BufReader::new(file), &mut doc)? {
                return Ok(false);
            }
        }
        Mode::Flat => {
            if !flat_blocks(BufReader::new(file), &mut doc)? {
                return Ok(false);
            }
        }
        Mode::Document => {
            ensure!(file.metadata()?.len() != 0, "no readable text");
            // Only the verified, private snapshot is mapped. No writer can modify it.
            let map = unsafe { Mmap::map(file)? };
            #[cfg(unix)]
            map.advise(memmap2::Advice::Sequential)?;
            let text = std::str::from_utf8(map.strip_prefix(&[0xef, 0xbb, 0xbf]).unwrap_or(&map))?;
            parse_blocks(text, &mut doc)?;
        }
    }
    ensure!(doc.count > 0, "no readable text");
    array.end()?;
    Ok(true)
}

fn literal(text: &str) -> bool {
    !text.contains(|c: char| {
        c.is_control()
            || matches!(
                c,
                '*' | '_' | '\\' | '&' | '[' | ']' | '<' | '>' | '`' | '|' | '~' | '!'
            )
    })
}

fn inline_safe(row: &str) -> bool {
    let mut open = false;
    let mut rest = row;
    while let Some((_, tag)) = rest.split_once('<') {
        if tag.starts_with(|c: char| c.is_ascii_whitespace() || c.is_ascii_digit()) {
            rest = tag;
            continue;
        }
        if !row.starts_with(char::is_alphabetic) {
            return false;
        }
        let Some(tail) = tag.strip_prefix(if open { "/strong>" } else { "strong>" }) else {
            return false;
        };
        open = !open;
        rest = tail;
    }
    !open
}

fn standalone_lines(mut source: impl BufRead, doc: &mut Document<'_>) -> Result<bool> {
    const WINDOW: u64 = 64 * 1024;
    let mut buf = Vec::with_capacity(WINDOW as usize + 2048);
    let mut first = true;
    let mut needs_blank = false;
    let mut continued = false;
    loop {
        let n = (&mut source).take(WINDOW).read_until(b'\n', &mut buf)?;
        let complete = n < WINDOW as usize || buf.last() == Some(&b'\n');
        let bytes = if first {
            buf.strip_prefix(&[0xef, 0xbb, 0xbf]).unwrap_or(&buf)
        } else {
            &buf
        };
        first = false;
        let (text, suffix) = match std::str::from_utf8(bytes) {
            Ok(s) => (s, 0),
            Err(e) if !complete && e.error_len().is_none() => (
                std::str::from_utf8(&bytes[..e.valid_up_to()])?,
                bytes.len() - e.valid_up_to(),
            ),
            Err(e) => return Err(e.into()),
        };
        let line = text.strip_suffix('\n').unwrap_or(text);
        let line = line.strip_suffix('\r').unwrap_or(line);
        if !continued {
            if line.is_empty() {
                if n == 0 {
                    return Ok(true);
                }
                needs_blank = false;
                buf.clear();
                continue;
            }
            if needs_blank || !line.starts_with(|c: char| c.is_alphabetic() || c == '#') {
                return Ok(false);
            }
        }
        if (!continued && line.starts_with('#')) || !literal(line) {
            if !complete || continued || line.contains(['<', '\r']) {
                return Ok(false);
            }
            parse_blocks(line, doc)?;
            buf.clear();
        } else {
            // A CR at a read boundary may be ordinary content or the start of CRLF.
            if !complete && line.len() != text.len() {
                return Ok(false);
            }
            let tail = doc.pieces(line, complete)?.len() + suffix;
            let start = buf.len() - tail;
            buf.copy_within(start.., 0);
            buf.truncate(tail);
        }
        continued = !complete;
        needs_blank = complete;
        if n == 0 {
            return Ok(true);
        }
    }
}

// Split only before an unindented paragraph/heading after a blank line outside
// a fence. Raw HTML, possible document-wide reference definitions, or ambiguous
// fence markers fall back to the original parser, even if found near EOF.
fn independent_blocks(mut reader: impl BufRead, doc: &mut Document<'_>) -> Result<bool> {
    const TARGET: usize = 128 * 1024;
    const MAX: usize = 4 * TARGET;
    let mut batch = String::new();
    let mut line = String::new();
    let mut fence: Option<(char, usize)> = None;
    let mut blank = false;
    let mut first = true;
    loop {
        line.clear();
        match (&mut reader).take((MAX + 1) as u64).read_line(&mut line) {
            Ok(0) => break,
            Ok(_) => (),
            // The byte ceiling can split a valid UTF-8 code point.
            Err(e) if e.kind() == std::io::ErrorKind::InvalidData => return Ok(false),
            Err(e) => return Err(e.into()),
        }
        let src = if first {
            line.strip_prefix('\u{feff}').unwrap_or(&line)
        } else {
            line.as_str()
        };
        first = false;
        let row = src.strip_suffix('\n').unwrap_or(src);
        let row = row.strip_suffix('\r').unwrap_or(row);
        if line.len() > MAX || row.contains('\r') {
            return Ok(false);
        }
        if fence.is_none()
            && blank
            && batch.len() >= TARGET
            && (row.starts_with(|c: char| c.is_alphabetic() || c == '#') || row.starts_with('|'))
        {
            parse_blocks(&batch, doc)?;
            batch.clear();
        }
        if batch.len() + src.len() > MAX {
            return Ok(false);
        }
        if let Some((marker, length)) = fence {
            let closing = row.trim_start_matches(' ');
            let rest = closing.trim_start_matches(marker);
            if row.len() - closing.len() <= 3
                && closing.len() - rest.len() >= length
                && rest.trim_matches([' ', '\t']).is_empty()
            {
                fence = None;
            }
        } else {
            if !inline_safe(row) || row.contains("]:") {
                return Ok(false);
            }
            if row.contains("```") || row.contains("~~~") {
                let marker = row.chars().next().unwrap();
                if !matches!(marker, '`' | '~') {
                    return Ok(false);
                }
                let rest = row.trim_start_matches(marker);
                let length = row.len() - rest.len();
                if length < 3 || rest.contains(marker) {
                    return Ok(false);
                }
                fence = Some((marker, length));
            }
        }
        blank = row.is_empty();
        batch.push_str(src);
    }
    parse_blocks(&batch, doc)?;
    Ok(true)
}

fn flush_flat(
    batch: &mut String,
    header: &str,
    skip_head: bool,
    carry: &mut String,
    doc: &mut Document<'_>,
) -> Result<()> {
    if batch.is_empty() || (skip_head && batch.len() == header.len()) {
        return Ok(());
    }
    reduce_blocks(batch, skip_head, |level, text, raw| {
        ensure!(level == 0 && raw.is_empty(), "Unexpected flat block");
        append(carry, text);
        Ok(())
    })?;
    let tail = doc.pieces(carry, false)?.to_owned();
    carry.clear();
    carry.push_str(&tail);
    batch.clear();
    batch.push_str(header);
    Ok(())
}

// shortcut: single-line items without nesting and pipe tables; extend if other blocks must stream.
fn flat_blocks(mut reader: impl BufRead, doc: &mut Document<'_>) -> Result<bool> {
    const TARGET: usize = 128 * 1024;
    let (mut line, mut batch, mut carry, mut header) =
        (String::new(), String::new(), String::new(), String::new());
    let mut list: Option<u8> = None;
    let mut table_rows = 0;
    let mut skip_head = false;
    let mut first = true;
    let mut blank = true;
    loop {
        line.clear();
        let n = match (&mut reader).take((TARGET + 1) as u64).read_line(&mut line) {
            Ok(n) => n,
            Err(e) if e.kind() == std::io::ErrorKind::InvalidData => return Ok(false),
            Err(e) => return Err(e.into()),
        };
        let text = if first {
            line.strip_prefix('\u{feff}').unwrap_or(&line)
        } else {
            &line
        };
        first = false;
        let row = text.strip_suffix('\n').unwrap_or(text);
        let row = row.strip_suffix('\r').unwrap_or(row);
        if n > TARGET
            || row.contains('\r')
            || row.contains("]:")
            || row.contains("![")
            || !inline_safe(row)
        {
            return Ok(false);
        }
        if n > 0 && row.is_empty() {
            blank = true;
            continue;
        }
        let digits = row.bytes().take_while(u8::is_ascii_digit).count();
        let item = match (digits, row.as_bytes().get(digits..digits + 2)) {
            (0, Some([m @ (b'-' | b'+' | b'*'), b' ']))
            | (1..=9, Some([m @ (b')' | b'.'), b' ']))
                if row[digits + 2..].starts_with(char::is_alphabetic) =>
            {
                Some(*m)
            }
            _ => None,
        };
        let pipe = row.starts_with('|') && row.ends_with('|');
        if (list.is_some() && list != item) || (table_rows > 0 && (blank || !pipe)) {
            if (!blank && n > 0) || table_rows == 1 {
                return Ok(false);
            }
            flush_flat(&mut batch, &header, skip_head, &mut carry, doc)?;
            doc.pieces(&carry, true)?;
            carry.clear();
            batch.clear();
            header.clear();
            list = None;
            table_rows = 0;
            skip_head = false;
        }
        if n == 0 {
            break;
        }
        if let Some(kind) = item {
            if list.is_none() && !blank {
                return Ok(false);
            }
            list = Some(kind);
            if batch.len() + text.len() > TARGET {
                flush_flat(&mut batch, "", false, &mut carry, doc)?;
            }
            batch.push_str(text);
        } else if pipe {
            if table_rows == 0 && !blank {
                return Ok(false);
            }
            if table_rows < 2 {
                header.push_str(text);
                batch.push_str(text);
                table_rows += 1;
                if table_rows == 2
                    && !Parser::new_ext(&header, Options::ENABLE_TABLES)
                        .any(|e| matches!(e, Event::Start(Tag::Table(_))))
                {
                    return Ok(false);
                }
            } else {
                // The repeated header can make a batch larger than TARGET.
                if batch.len() + text.len() > TARGET {
                    flush_flat(&mut batch, &header, skip_head, &mut carry, doc)?;
                    skip_head = true;
                }
                batch.push_str(text);
                table_rows += 1;
            }
        } else {
            if !blank || !row.starts_with(|c: char| c.is_alphabetic() || c == '#') {
                return Ok(false);
            }
            parse_blocks(row, doc)?;
        }
        blank = false;
    }
    Ok(true)
}

#[cfg(test)]
fn fragments(text: &str, emit: &mut dyn FnMut(Fragment) -> Result<()>) -> Result<()> {
    parse_blocks(
        text,
        &mut Document {
            headings: vec![],
            section: String::new(),
            emit,
            count: 0,
        },
    )
}

fn parse_blocks(text: &str, doc: &mut Document<'_>) -> Result<()> {
    reduce_blocks(text, false, |level, body, raw| {
        if !raw.is_empty() {
            doc.html(raw)?;
        }
        doc.block(level, body)
    })
}

fn reduce_blocks(
    text: &str,
    skip_head: bool,
    mut emit: impl FnMut(u8, &str, &str) -> Result<()>,
) -> Result<()> {
    let (mut body, mut run, mut raw, mut alt) =
        (String::new(), String::new(), String::new(), String::new());
    let (mut depth, mut level, mut image, mut hidden_depth) = (0usize, 0, false, 0usize);
    let mut in_head = false;
    for event in Parser::new_ext(text, Options::ENABLE_TABLES) {
        if skip_head {
            match event {
                Event::Start(Tag::TableHead) => {
                    in_head = true;
                    continue;
                }
                Event::End(pulldown_cmark::TagEnd::TableHead) => {
                    in_head = false;
                    continue;
                }
                _ if in_head => continue,
                _ => (),
            }
        }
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
                            emit(level, if body.is_empty() { &alt } else { &body }, &raw)?;
                            raw.clear();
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
    Ok(())
}

pub fn local_file(root: &Path, source: &str, limit: usize) -> Result<File> {
    let root = root.canonicalize()?;
    let path = root.join(source).canonicalize()?;
    ensure!(
        path.starts_with(&root) && path.is_file(),
        "source unavailable"
    );
    let file = File::open(path)?;
    let length = file.metadata()?.len();
    ensure!(
        length <= limit as u64,
        agent_knowledge::diagnostics::Reason::DocumentLimit
    );
    Ok(file)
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
        assert!(local_file(&root, "../private.md", 8).is_err());
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(outside, root.join("link.md"))?;
            assert!(local_file(&root, "link.md", 8).is_err());
        }
        File::create(root.join("big.md"))?.set_len(9)?;
        assert!(local_file(&root, "big.md", 8).is_err());
        assert_eq!(local_file(&root, "big.md", 9)?.metadata()?.len(), 9);
        Ok(())
    }
}

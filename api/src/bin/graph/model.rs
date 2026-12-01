use super::{Error, input::Fragment};
use anyhow::Result;
use reqwest::{Client, Url};
use serde_json::{Value, json};
use std::{env, time::Duration};
use tiktoken_rs::CoreBPE;

const PROMPT: &str = include_str!("prompt.txt");
const TYPES: &str = "Person,Creature,Organization,Location,Event,Concept,Method,Content,Data,Artifact,NaturalObject,Other";

#[derive(Default)]
pub struct Window {
    pub first: i32,
    pub last: i32,
    section: String,
    text: String,
}
impl Window {
    pub fn add(&mut self, pos: i32, f: Fragment, bpe: &CoreBPE) -> Option<Self> {
        let mut previous = None;
        if !self.text.is_empty() {
            if !f.text.is_empty() && f.section == self.section {
                let cut = self.text.len();
                self.text.push_str("\n\n");
                self.text.push_str(&f.text);
                if bpe.encode_ordinary(&self.text).len() <= 900 {
                    self.last = pos;
                    return None;
                }
                self.text.truncate(cut);
            }
            previous = Some(std::mem::take(self));
        }
        if !f.text.is_empty() {
            *self = Self {
                first: pos,
                last: pos,
                section: f.section,
                text: f.text,
            }
        }
        previous
    }
    pub fn finish(self) -> Option<Self> {
        (!self.text.is_empty()).then_some(self)
    }
}

#[derive(serde::Serialize, serde::Deserialize, PartialEq, Eq, PartialOrd, Ord)]
pub struct Fact {
    pub source: String,
    pub target: Option<String>,
    pub description: String,
    pub first: i32,
    pub last: i32,
}
pub struct Model {
    client: Client,
    url: Url,
    key: String,
    name: String,
    prompt: String,
}
impl Model {
    pub fn configured() -> Result<Self> {
        let url = agent_knowledge::endpoint_url(&format!(
            "{}/chat/completions",
            env::var("AK_LLM_BASE_URL")?.trim_end_matches('/')
        ))?;
        Ok(Self {
            client: Client::builder()
                .timeout(Duration::from_secs(180))
                .redirect(reqwest::redirect::Policy::none())
                .build()?,
            url,
            key: env::var("AK_LLM_API_KEY")?,
            name: env::var("AK_LLM_MODEL")?,
            prompt: PROMPT.replace("{entity_types}", TYPES),
        })
    }
    pub async fn extract(&self, w: Window) -> Result<Vec<Fact>, Error> {
        let passage = if w.section.is_empty() {
            w.text
        } else {
            format!("{}\n\n{}", w.section, w.text)
        };
        let request = json!({"model":self.name,"messages":[{"role":"user","content":self.prompt.replace("{input_text}",&passage)}]});
        for attempt in 0..3 {
            match self
                .client
                .post(self.url.clone())
                .bearer_auth(&self.key)
                .json(&request)
                .send()
                .await
            {
                Ok(r) if r.status().is_success() => {
                    let reply: Value = r.json().await.map_err(|_| Error::Model)?;
                    let choice = &reply["choices"][0];
                    let text = choice["message"]["content"]
                        .as_str()
                        .filter(|v| !v.is_empty())
                        .ok_or(Error::Model)?;
                    if choice["finish_reason"] != "stop" {
                        return Err(Error::Model);
                    }
                    return Ok(parse(text, w.first, w.last));
                }
                Ok(r) if !matches!(r.status().as_u16(), 408 | 409 | 429 | 500..=599) => {
                    return Err(Error::Model);
                }
                _ if attempt == 2 => return Err(Error::Model),
                _ => tokio::time::sleep(Duration::from_secs(1 << attempt)).await,
            }
        }
        unreachable!()
    }
}
fn clean(text: &str) -> String {
    html_escape::decode_html_entities(text.trim())
        .chars()
        .filter(|c| !c.is_control())
        .collect()
}
fn parse(text: &str, first: i32, last: i32) -> Vec<Fact> {
    let mut facts = Vec::new();
    for record in text.split("##") {
        let r = record.trim();
        let r = r.strip_prefix('(').unwrap_or(r);
        let r = r.strip_suffix(')').unwrap_or(r);
        let mut parts = r.split("<|>");
        let (source, target, description) =
            match (parts.next(), parts.next(), parts.next(), parts.next()) {
                (Some("\"entity\""), Some(n), Some(_), Some(d)) => (n, None, d),
                (Some("\"relationship\""), Some(a), Some(b), Some(d)) if parts.next().is_some() => {
                    (a, Some(clean(&b.to_uppercase())), d)
                }
                _ => continue,
            };
        facts.push(Fact {
            source: clean(&source.to_uppercase()),
            target,
            description: clean(description),
            first,
            last,
        })
    }
    facts.sort_unstable();
    facts.dedup();
    facts
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn removes_nonadjacent_facts_after_normalization() {
        let text = concat!(
            r#"("entity"<|>Prism<|>Concept<|>An optical object)##"#,
            r#"("entity"<|>Light<|>Concept<|>Visible radiation)##"#,
            r#"("relationship"<|>Prism<|>Light<|>Separates light<|>1)##"#,
            r#"("entity"<|> prism <|>Concept<|> An optical object )##"#,
            r#"("entity"<|>LIGHT<|>Concept<|>Visible radiation)##"#,
            r#"("relationship"<|> prism <|> light <|> Separates light <|>1)##"#,
            "<|COMPLETE|>"
        );
        let facts = parse(text, 3, 5);
        assert_eq!(facts.len(), 3);
        for (source, target, description) in [
            ("PRISM", None, "An optical object"),
            ("LIGHT", None, "Visible radiation"),
            ("PRISM", Some("LIGHT"), "Separates light"),
        ] {
            assert!(facts.iter().any(|f| {
                f.source == source
                    && f.target.as_deref() == target
                    && f.description == description
                    && f.first == 3
                    && f.last == 5
            }));
        }
    }

    #[test]
    fn preserves_distinct_descriptions_directions_and_entities() {
        for text in [
            r#"("entity"<|>A<|>Concept<|>First description)##("entity"<|>A<|>Concept<|>Second description)"#,
            r#"("entity"<|>A<|>Concept<|>Object)##("entity"<|>A<|>Concept<|>object)"#,
            r#"("entity"<|>A<|>Concept<|>An object)##("entity"<|>A<|>Concept<|>An  object)"#,
            r#"("relationship"<|>A<|>B<|>Related<|>1)##("relationship"<|>B<|>A<|>Related<|>1)"#,
            r#"("entity"<|>A<|>Concept<|>Related)##("relationship"<|>A<|>A<|>Related<|>1)"#,
            "(\"entity\"<|>caf\u{e9}<|>Concept<|>Object)##(\"entity\"<|>cafe\u{301}<|>Concept<|>Object)",
            "(\"entity\"<|>A<|>Concept<|>Object)##(\"entity\"<|>\u{410}<|>Concept<|>Object)",
        ] {
            assert_eq!(parse(text, 0, 0).len(), 2, "{text}");
        }
    }
}

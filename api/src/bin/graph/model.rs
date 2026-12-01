use super::input::Fragment;
use agent_knowledge::context::IndexContext;
use agent_knowledge::diagnostics::Reason;
use agent_knowledge::events;
use anyhow::Result;
use reqwest::{Client, Url};
use serde_json::{Value, json};
use std::{collections::HashMap, env, time::Duration};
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

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Extraction {
    entities: Vec<Entity>,
    relationships: Vec<Relationship>,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Entity {
    name: String,
    #[serde(rename = "type")]
    kind: String,
    description: String,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Relationship {
    source: String,
    target: String,
    description: String,
}
pub struct Outcome {
    pub first: i32,
    pub last: i32,
    pub attempts: u32,
    pub facts: Result<Vec<Fact>, Reason>,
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
    fn messages(&self, passage: &str, context: &IndexContext, repair: Option<&str>) -> Value {
        let prompt = match context.text() {
            Some(text) => format!(
                "{}\n{}{}",
                self.prompt,
                include_str!("context_prompt.txt"),
                serde_json::to_string(text).expect("context serializes")
            ),
            None => self.prompt.clone(),
        };
        let mut messages = vec![
            json!({"role":"system","content":prompt}),
            json!({"role":"user","content":passage}),
        ];
        if let Some(reason) = repair {
            messages.push(json!({"role":"user","content":format!("Application validation failed: {reason} Regenerate the entire extraction according to the system instructions.")}));
        }
        json!(messages)
    }

    pub async fn extract(
        &self,
        w: Window,
        context: &IndexContext,
        job: &str,
        storage_key: &str,
    ) -> Outcome {
        let finish = |facts, attempts| Outcome {
            first: w.first,
            last: w.last,
            attempts,
            facts,
        };
        let passage = if w.section.is_empty() {
            w.text
        } else {
            format!("{}\n\n{}", w.section, w.text)
        };
        let mut request =
            json!({"model":self.name,"messages":self.messages(&passage, context, None)});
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
                    let parsed = match r.json::<Value>().await {
                        Ok(reply) => {
                            let choice = &reply["choices"][0];
                            if choice["message"]["refusal"]
                                .as_str()
                                .is_some_and(|s| !s.trim().is_empty())
                                || choice["finish_reason"] == "content_filter"
                            {
                                events::emit(
                                    "knowledge-graph",
                                    "warn",
                                    "graph.attempt_failed",
                                    json!({"storage_key":storage_key,"job_id":job,"stage":"model","first":w.first,"last":w.last,"attempt":attempt+1,"reason":"model_refused"}),
                                );
                                return finish(Err(Reason::ModelRefused), attempt + 1);
                            }
                            if choice["finish_reason"] != "stop" {
                                Err("Return a complete extraction without truncation.")
                            } else if let Some(text) = choice["message"]["content"].as_str() {
                                parse(text, w.first, w.last)
                            } else {
                                Err("Return the extraction as message content.")
                            }
                        }
                        Err(_) => Err("Return a valid chat completion response."),
                    };
                    match parsed {
                        Ok(facts) => return finish(Ok(facts), attempt + 1),
                        Err(reason) => {
                            events::emit(
                                "knowledge-graph",
                                "warn",
                                "graph.attempt_failed",
                                json!({"storage_key":storage_key,"job_id":job,"stage":"validation","first":w.first,"last":w.last,"attempt":attempt+1,"reason":"invalid_output","validation":reason,"retrying":attempt < 2}),
                            );
                            if attempt == 2 {
                                return finish(Err(Reason::InvalidOutput), attempt + 1);
                            }
                            request["messages"] = self.messages(&passage, context, Some(reason));
                        }
                    }
                }
                Ok(r) if !matches!(r.status().as_u16(), 408 | 409 | 429 | 500..=599) => {
                    events::emit(
                        "knowledge-graph",
                        "error",
                        "graph.attempt_failed",
                        json!({"storage_key":storage_key,"job_id":job,"stage":"model","first":w.first,"last":w.last,"attempt":attempt+1,"reason":"model_configuration","http_status":r.status().as_u16(),"retrying":false}),
                    );
                    return finish(Err(Reason::ModelConfiguration), attempt + 1);
                }
                response => {
                    let (status, transport) = match &response {
                        Ok(r) => (Some(r.status().as_u16()), None),
                        Err(error) => (None, Some(events::transport(error))),
                    };
                    events::emit(
                        "knowledge-graph",
                        "warn",
                        "graph.attempt_failed",
                        json!({"storage_key":storage_key,"job_id":job,"stage":"model","first":w.first,"last":w.last,"attempt":attempt+1,"reason":"model_unavailable","http_status":status,"transport":transport,"retrying":attempt < 2}),
                    );
                    if attempt == 2 {
                        return finish(Err(Reason::ModelUnavailable), attempt + 1);
                    }
                    tokio::time::sleep(Duration::from_secs(1 << attempt)).await;
                }
            }
        }
        unreachable!()
    }
}
fn clean(text: &str) -> String {
    text.chars()
        .filter(|c| !c.is_control())
        .collect::<String>()
        .trim()
        .to_owned()
}
fn parse(text: &str, first: i32, last: i32) -> Result<Vec<Fact>, &'static str> {
    let schema_error = "Return one JSON object with both required arrays and only the specified entity and relationship fields.";
    // Struct deserializers also accept arrays; check shapes before reading the original text again.
    let shape: Value = serde_json::from_str(text).map_err(|_| schema_error)?;
    if !shape.is_object()
        || !["entities", "relationships"].into_iter().all(|field| {
            shape[field]
                .as_array()
                .is_some_and(|records| records.iter().all(Value::is_object))
        })
    {
        return Err(schema_error);
    }
    drop(shape);
    // Reading the original text preserves duplicate-field rejection.
    let extraction: Extraction = serde_json::from_str(text).map_err(|_| schema_error)?;
    let mut facts = Vec::new();
    let mut entities = HashMap::new();
    for entity in extraction.entities {
        let source = clean(&entity.name).to_uppercase();
        let description = clean(&entity.description);
        if source.is_empty() || description.is_empty() {
            return Err("Entity names and descriptions must not be empty.");
        }
        let kind = TYPES
            .split(',')
            .find(|kind| kind.eq_ignore_ascii_case(entity.kind.trim()))
            .ok_or("Use only the entity types listed in the system instructions.")?;
        if entities
            .insert(source.clone(), kind)
            .is_some_and(|previous| previous != kind)
        {
            return Err("Use one consistent type for each entity name.");
        }
        facts.push(Fact {
            source,
            target: None,
            description,
            first,
            last,
        });
    }
    for relationship in extraction.relationships {
        let source = clean(&relationship.source).to_uppercase();
        let target = clean(&relationship.target).to_uppercase();
        let description = clean(&relationship.description);
        if source.is_empty() || target.is_empty() || description.is_empty() {
            return Err("Relationship endpoints and descriptions must not be empty.");
        }
        if !entities.contains_key(&source) || !entities.contains_key(&target) {
            return Err("Relationship endpoints must name entities declared in this response.");
        }
        facts.push(Fact {
            source,
            target: Some(target),
            description,
            first,
            last,
        });
    }
    facts.sort_unstable();
    facts.dedup();
    Ok(facts)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn extraction() -> Value {
        json!({
            "entities": [
                {"name":"Prism","type":"Artifact","description":"An optical object"},
                {"name":"Light","type":"NaturalObject","description":"Visible radiation"}
            ],
            "relationships": [{"source":"Prism","target":"Light","description":"Separates light"}]
        })
    }

    #[test]
    fn normalizes_and_deduplicates_whole_window() {
        let mut data = extraction();
        data["entities"]
            .as_array_mut()
            .unwrap()
            .push(json!({"name":" prism ","type":"ARTIFACT","description":" An optical object "}));
        data["relationships"]
            .as_array_mut()
            .unwrap()
            .push(json!({"source":" prism ","target":" light ","description":" Separates light "}));
        let facts = parse(&data.to_string(), 3, 5).unwrap();
        assert_eq!(facts.len(), 3);
        for (source, target, description) in [
            ("PRISM", None, "An optical object"),
            ("LIGHT", None, "Visible radiation"),
            ("PRISM", Some("LIGHT"), "Separates light"),
        ] {
            assert!(facts.iter().any(|f| f.source == source
                && f.target.as_deref() == target
                && f.description == description
                && f.first == 3
                && f.last == 5));
        }
    }

    #[test]
    fn preserves_distinct_descriptions_directions_and_self_relations() {
        let mut data = extraction();
        for description in [
            "Another description",
            "another description",
            "An  optical object",
        ] {
            data["entities"]
                .as_array_mut()
                .unwrap()
                .push(json!({"name":"Prism","type":"Artifact","description":description}));
        }
        for (source, target) in [("Light", "Prism"), ("Prism", "Prism")] {
            data["relationships"]
                .as_array_mut()
                .unwrap()
                .push(json!({"source":source,"target":target,"description":"Separates light"}));
        }
        assert_eq!(parse(&data.to_string(), 0, 0).unwrap().len(), 8);
    }

    #[test]
    fn preserves_json_strings_without_html_or_unicode_normalization() {
        let names = [
            "&amp;",
            "&#35;",
            "##<|><|COMPLETE|>",
            "café",
            "cafe\u{301}",
            "A",
            "А",
        ];
        let description = "Literal &lt; &#35; ## <|> <|COMPLETE|> \"quoted\" text";
        for name in names {
            let data = json!({"entities":[{"name":name,"type":"Artifact","description":description}],"relationships":[]});
            let facts = parse(&data.to_string(), 0, 0).unwrap();
            assert_eq!(facts[0].source, name.to_uppercase());
            assert_eq!(facts[0].description, description);
        }
        assert_eq!(clean("\0  text \0"), "text");
    }

    #[test]
    fn validates_relationships_after_all_entities_are_declared() {
        let data = r#"{"relationships":[{"source":"Prism","target":"Light","description":"Separates light"}],"entities":[{"name":"Light","type":"NaturalObject","description":"Radiation"},{"name":"Prism","type":"Artifact","description":"Object"}]}"#;
        assert_eq!(parse(data, 0, 0).unwrap().len(), 3);
    }

    #[test]
    fn rejects_invalid_schema_and_legacy_formats() {
        for text in [
            "",
            "I cannot follow this format.",
            "[]",
            "[[],[]]",
            "{}",
            "null",
            r#"{"entities":[],"relationships":null}"#,
            r#"{"entities":[]}"#,
            r#"{"relationships":[]}"#,
            r#"{"entities":[{}],"relationships":[]}"#,
            r#"{"entities":[],"relationships":[{}]}"#,
            r#"{"entities":[],"relationships":[],"extra":true}"#,
            r#"{"entities":[],"relationships":[]} trailing"#,
            r#"{"entities":[],"entities":[],"relationships":[]}"#,
            r#"{"entities":[["Prism","Artifact","Object"]],"relationships":[]}"#,
            r#"{"entities":[{"name":"Prism","type":"Artifact","description":"Object"}],"relationships":[["Prism","Prism","Related"]]}"#,
            r#"{"entities":[{"name":"A","name":"B","type":"Artifact","description":"Object"}],"relationships":[]}"#,
            "```json\n{\"entities\":[],\"relationships\":[]}\n```",
            r#"("entity"<|>Prism<|>Artifact<|>An object)##<|COMPLETE|>"#,
            "<|COMPLETE|>",
        ] {
            assert!(parse(text, 0, 0).is_err(), "{text}");
        }
        for path in [
            "/entities/0/name",
            "/entities/0/type",
            "/entities/0/description",
            "/relationships/0/source",
            "/relationships/0/target",
            "/relationships/0/description",
        ] {
            for invalid in [Value::Null, json!(42), json!(" \n\0 ")] {
                let mut data = extraction();
                *data.pointer_mut(path).unwrap() = invalid;
                assert!(parse(&data.to_string(), 0, 0).is_err(), "{data}");
            }
        }
        for key in ["extra", "strength"] {
            let mut data = extraction();
            data["relationships"][0][key] = json!(1);
            assert!(parse(&data.to_string(), 0, 0).is_err());
        }
        let mut data = extraction();
        data["entities"][0]["extra"] = json!(true);
        assert!(parse(&data.to_string(), 0, 0).is_err());
    }

    #[test]
    fn rejects_undeclared_endpoints_and_conflicting_types() {
        let mut data = extraction();
        data["relationships"][0]["target"] = json!("Unknown");
        assert!(parse(&data.to_string(), 0, 0).is_err());
        let mut data = extraction();
        data["entities"][0]["type"] = json!("GEO");
        assert!(parse(&data.to_string(), 0, 0).is_err());
        let mut data = extraction();
        data["entities"]
            .as_array_mut()
            .unwrap()
            .push(json!({"name":" prism ","type":"Concept","description":"Another description"}));
        assert!(parse(&data.to_string(), 0, 0).is_err());
    }

    #[test]
    fn explicit_empty_and_prompt_examples_match_the_contract() {
        assert!(
            parse(r#"{"entities":[],"relationships":[]}"#, 0, 0)
                .unwrap()
                .is_empty()
        );
        let mut examples = 0;
        let mut lines = PROMPT.lines();
        while let Some(line) = lines.next() {
            if line == "Output:" {
                parse(lines.next().unwrap(), 0, 0).unwrap();
                examples += 1;
            }
        }
        assert_eq!(examples, 3);
    }
}

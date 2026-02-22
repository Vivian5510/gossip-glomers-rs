use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Envelope<T> {
    pub src: String,
    #[serde(rename = "dest")]
    pub dst: String,
    pub body: T,
}
use serde::{Deserialize, Serialize};
use serde_json::Value;
use gossip_glomers_rs::protocol::Envelope;
use gossip_glomers_rs::runtime::{Handler, Runtime};
use anyhow::Result;

#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum EchoRequest {
    Echo { echo: Value },
}

#[derive(Debug, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum EchoResponse {
    EchoOk { echo: Value },
    NotSupport { remark: String },
}

struct EchoHandler;

impl Handler for EchoHandler {
    fn on_message(&mut self, rt: &mut Runtime, req: Envelope<Value>) -> Result<()> {
        let req_body: Result<EchoRequest, _> = serde_json::from_value(req.body.clone());

        match req_body {
            Ok(EchoRequest::Echo { echo }) => {
                rt.response(&req, EchoResponse::EchoOk { echo })?;
            }
            Err(_) => {
                let req_type = req
                    .body
                    .get("type")
                    .and_then(Value::as_str)
                    .unwrap_or("<missing>");

                rt.response(&req, EchoResponse::NotSupport { remark: format!("not support request type {req_type}") })?;
            }
        }

        Ok(())
    }
}

fn main() -> Result<()> {
    Runtime::run(EchoHandler)
}
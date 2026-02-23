use anyhow::Result;
use gossip_glomers_rs::protocol::Envelope;
use gossip_glomers_rs::runtime::{Handler, Runtime};
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Deserialize)]
#[serde[tag = "type", rename_all = "snake_case"]]
enum UniqueIdReq {
    Generate,
}

#[derive(Debug, Serialize)]
#[serde[tag = "type", rename_all = "snake_case"]]
enum UniqueIdResp {
    GenerateOk { id: String },
    NotSupport { remark: String},
}

struct UniqueIdHandler {
    seq: u64,
}

impl Handler for UniqueIdHandler {
    fn on_request(&mut self, rt: &mut Runtime, req: Envelope<Value>) -> Result<()> {
        let req_body: Result<UniqueIdReq, _> = serde_json::from_value(req.body.clone());

        match req_body {
            Ok(UniqueIdReq::Generate) => {
                self.seq += 1;
                let id = format!("{}-{}", req.dst, self.seq);
                rt.response(&req, UniqueIdResp::GenerateOk { id })?;
            }
            Err(_) => {
                let req_type = req
                    .body
                    .get("type")
                    .and_then(Value::as_str)
                    .unwrap_or("<missing>");

                rt.response(&req, UniqueIdResp::NotSupport { remark: format!("not support request type {req_type}")})?;
            }
        }

        Ok(())
    }
}

fn main() -> Result<()> {
    Runtime::run(UniqueIdHandler { seq: 0 })
}
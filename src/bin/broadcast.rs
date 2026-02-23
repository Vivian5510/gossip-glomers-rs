use anyhow::Result;
use gossip_glomers_rs::protocol::Envelope;
use gossip_glomers_rs::runtime::{Handler, Runtime};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashSet;

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum BroadcastReq {
    Topology { topology: std::collections::HashMap<String, Vec<String>> },
    Broadcast { message: u64 },
    Read,
}

#[derive(Debug, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum BroadcastResp {
    TopologyOk,
    BroadcastOk,
    ReadOk { messages: Vec<u64> },
    NotSupport { remark: String }
}

struct BroadcastHandler {
    neighbours: Vec<String>,
    messages: HashSet<u64>
}

impl Handler for BroadcastHandler {
    fn on_request(&mut self, rt: &mut Runtime, req: Envelope<Value>) -> Result<()> {
        let req_body: Result<BroadcastReq, _> = serde_json::from_value(req.body.clone());

        match req_body {
            Ok(BroadcastReq::Topology { topology }) => {
                self.neighbours = topology.get(&req.dst).cloned().unwrap_or_default();
                rt.response(&req, BroadcastResp::TopologyOk)?;
            }
            Ok(BroadcastReq::Broadcast { message }) => {
                let is_new = self.messages.insert(message);
                rt.response(&req, BroadcastResp::BroadcastOk)?;

                if is_new {
                    let src = req.src;
                    let targets: Vec<String> = self
                        .neighbours
                        .iter()
                        .filter(|n| *n != &src)
                        .cloned()
                        .collect();

                    for n in targets {
                        rt.request(&n, BroadcastReq::Broadcast { message })?;
                    }
                }
            }
            Ok(BroadcastReq::Read) => {
                let messages: Vec<u64> = self.messages.iter().copied().collect();
                rt.response(&req, BroadcastResp::ReadOk { messages })?;
            }
            Err(_) => {
                let req_type = req
                    .body
                    .get("type")
                    .and_then(Value::as_str)
                    .unwrap_or("<missing>");

                rt.response(&req, BroadcastResp::NotSupport { remark: format!("not support request type {req_type}") })?;
            }
        }

        Ok(())
    }
}

fn main() -> Result<()> {
    Runtime::run(BroadcastHandler { neighbours: Vec::new(), messages: HashSet::new() })
}
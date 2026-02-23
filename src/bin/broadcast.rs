use anyhow::{anyhow, Result};
use gossip_glomers_rs::protocol::Envelope;
use gossip_glomers_rs::runtime::{Handler, Runtime};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum BroadcastReq {
    Topology { topology: std::collections::HashMap<String, Vec<String>> },
    Broadcast { message: u64 },
    Read,
    Sync { messages: Vec<u64> },
}

#[derive(Debug, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum BroadcastResp {
    TopologyOk,
    BroadcastOk,
    ReadOk { messages: Vec<u64> },
    NotSupport { remark: String }
}

#[derive(Debug, Default)]
struct Inner {
    neighbours: Vec<String>,
    messages: HashSet<u64>
}

struct BroadcastHandler {
    inner: Arc<Mutex<Inner>>,
    sync_started: bool
}

impl Handler for BroadcastHandler {
    fn on_init(&mut self, rt: &Runtime) -> Result<()> {
        if self.sync_started {
            return Ok(())
        }
        self.sync_started = true;

        let rt = rt.clone();
        let inner = self.inner.clone();
        thread::spawn(move || loop {
            thread::sleep(Duration::from_millis(300));

            let (targets, messages) = {
                let guard = inner.lock().unwrap();
                (guard.neighbours.clone(), guard.messages.clone())
            };
            let messages: Vec<u64> = messages.iter().copied().collect();

            for n in targets {
                let _ = rt.request(&n, BroadcastReq::Sync { messages: messages.clone() });
            }
        });

        Ok(())
    }

    fn on_request(&mut self, rt: &Runtime, req: Envelope<Value>) -> Result<()> {
        let req_body: Result<BroadcastReq, _> = serde_json::from_value(req.body.clone());

        match req_body {
            Ok(BroadcastReq::Topology { topology }) => {
                {
                    let mut guard = self
                        .inner
                        .lock()
                        .map_err(|e| anyhow::anyhow!("inner mutex poisoned: {e}"))?;
                    guard.neighbours = topology.get(&req.dst).cloned().unwrap_or_default();
                }
                rt.response(&req, BroadcastResp::TopologyOk)?;
            }
            Ok(BroadcastReq::Broadcast { message }) => {
                let is_new = {
                    let mut  guard = self
                        .inner
                        .lock()
                        .map_err(|e| { anyhow!("inner mutex poisoned: {e}") })?;
                    guard.messages.insert(message)
                };
                rt.response(&req, BroadcastResp::BroadcastOk)?;

                if is_new {
                    let src = req.src;
                    let targets: Vec<String> = {
                        self
                            .inner
                            .lock()
                            .map_err(|e| { anyhow!("inner mutex poisoned: {e}") })?
                            .neighbours
                            .iter()
                            .filter(|n| *n != &src)
                            .cloned()
                            .collect()
                    };

                    for n in targets {
                        rt.request(&n, BroadcastReq::Broadcast { message })?;
                    }
                }
            }
            Ok(BroadcastReq::Read) => {
                let messages: Vec<u64> = {
                    let guard = self
                        .inner
                        .lock()
                        .map_err(|e| { anyhow!("inner mutex poisoned: {e}") })?;
                    guard.messages.iter().copied().collect()
                };
                rt.response(&req, BroadcastResp::ReadOk { messages })?;
            }
            Ok(BroadcastReq::Sync { messages }) => {
                let mut guard = self
                    .inner
                    .lock()
                    .map_err(|e| { anyhow!("inner mutex poisoned: {e}") })?;
                for m in messages {
                    guard.messages.insert(m);
                }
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
    Runtime::run(BroadcastHandler { inner: Arc::new(Mutex::new(Inner::default())), sync_started: false })
}